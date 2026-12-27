package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alinadelanoval/bitacora/internal/record"
)

// Options configura un PartitionLog.
type Options struct {
	// Dir es la carpeta de la réplica; se crea si no existe.
	Dir string
	// QueueSize es la capacidad de la cola de escrituras. Llena, una escritura
	// espera hasta que su contexto vence: es el primer freno ante la sobrecarga.
	// Por defecto, 1024.
	QueueSize int
	// SyncEachAppend hace fsync tras cada lote antes de responder. Sin él, lo
	// escrito sobrevive a la muerte del proceso pero no a la de la máquina.
	SyncEachAppend bool
	// IndexIntervalBytes es cada cuántos bytes de lotes, como mínimo, se añade
	// una entrada al índice disperso. Por defecto, 4096: encontrar un offset
	// cuesta una búsqueda binaria y leer como mucho ~4 KB de cabeceras.
	IndexIntervalBytes int64
	// SegmentBytes es el tamaño a partir del cual se empieza un segmento
	// nuevo (log.segment.bytes): un lote que no cabe en el activo va al
	// siguiente. Por defecto, 64 MB; como máximo, 2 GB, porque el índice
	// guarda las posiciones en 32 bits.
	SegmentBytes int64
	// SegmentAge es la edad a partir de la cual se empieza un segmento nuevo
	// con la siguiente escritura (log.segment.ms). Por defecto, 24 h.
	SegmentAge time.Duration
	// HWCheckpointInterval es cada cuánto se guarda el high watermark, si ha
	// cambiado (replica.high.watermark.checkpoint.interval.ms). Por defecto,
	// 5 s.
	HWCheckpointInterval time.Duration

	now func() time.Time // reloj; lo sustituyen las pruebas
}

const maxSegmentBytes = 1 << 31

// hwCheckpointFile guarda el high watermark cada HWCheckpointInterval y al
// cerrar, para recuperarlo al abrir. Tras una caída vale el último guardado,
// que nunca supera el real: los consumidores pueden tardar un poco más en ver
// lo confirmado, pero nunca ven algo sin confirmar.
const hwCheckpointFile = "hw-checkpoint"

// PartitionLog implementa Log sobre un segmento en disco.
//
// Concurrencia: un único escritor, una goroutine que atiende la cola de
// escrituras en orden. Asigna los offsets, escribe y publica el LEO con
// atomic.Int64 después de escribir. Los lectores no toman cerrojos: leen el
// LEO o el HW publicados y, como el segmento solo crece, nunca ven un lote a
// medio escribir.
//
// Búsqueda: la lista de segmentos, ordenada por offset base, se publica con
// atomic.Pointer; encontrar un offset es una búsqueda binaria en ella y otra
// en el índice disperso del segmento.
//
// Recuperación: Open reabre una carpeta con datos. Comprueba el segmento
// activo lote a lote y trunca en el primero inválido o incompleto, de modo
// que lo que quedó a medio escribir en una caída nunca se entrega como válido.
//
// Rotación: cuando un lote no cabe en el segmento activo, o el activo tiene
// más de SegmentAge, el escritor cierra el activo (fsync) y empieza otro con
// base en el LEO. La lista de segmentos se sustituye por una copia ampliada:
// un lector que tenga la anterior sigue leyendo sin problemas.
type PartitionLog struct {
	opts     Options
	segments atomic.Pointer[[]*Segment] // ordenados por base; el último es el activo
	start    atomic.Int64
	leo      atomic.Int64
	hw       atomic.Int64
	epochs   *epochCache
	// producers es el estado de los productores con identidad; lo usa
	// AppendAsLeader para descartar reintentos (ver producerTable).
	producers *producerTable
	// batches y duplicates son los contadores de Stats.
	batches, duplicates atomic.Int64
	queue               chan writeReq
	done                chan struct{} // se cierra cuando el escritor termina
	saved               chan struct{} // se cierra cuando checkpointer termina
	closing             chan struct{} // se cierra al empezar Close
	once                sync.Once
	scanned             atomic.Int64 // cabeceras leídas al buscar; lo usan las pruebas
	opened              recovered    // lo que encontró Open en el segmento activo; lo usan las pruebas
	retired             []*Segment   // segmentos borrados por un truncado; se cierran en Close
	// hwSignal es el canal que se cerrará en el próximo avance del HW. Tras
	// Close, es un canal ya cerrado que no se sustituye.
	hwSignal atomic.Pointer[chan struct{}]
}

var _ Log = (*PartitionLog)(nil)

// Open abre el log de una réplica: lo crea si la carpeta no tiene segmentos
// y, si los tiene, lo recupera.
func Open(opts Options) (*PartitionLog, error) {
	if opts.QueueSize <= 0 {
		opts.QueueSize = 1024
	}
	if opts.IndexIntervalBytes <= 0 {
		opts.IndexIntervalBytes = 4096
	}
	if opts.SegmentBytes <= 0 {
		opts.SegmentBytes = 64 << 20
	}
	if opts.SegmentBytes > maxSegmentBytes {
		return nil, fmt.Errorf("SegmentBytes %d supera el máximo de %d", opts.SegmentBytes, int64(maxSegmentBytes))
	}
	if opts.SegmentAge <= 0 {
		opts.SegmentAge = 24 * time.Hour
	}
	if opts.HWCheckpointInterval <= 0 {
		opts.HWCheckpointInterval = 5 * time.Second
	}
	if opts.now == nil {
		opts.now = time.Now
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	l := &PartitionLog{opts: opts, queue: make(chan writeReq, opts.QueueSize),
		done: make(chan struct{}), saved: make(chan struct{}), closing: make(chan struct{})}
	segs, err := l.recover()
	if err != nil {
		return nil, err
	}
	l.segments.Store(&segs)
	signal := make(chan struct{})
	l.hwSignal.Store(&signal)
	go l.writer()
	// El valor guardado se lee aquí, antes de que nadie pueda mover el HW: la
	// goroutine puede tardar en arrancar y tomaría por guardado uno que no lo está.
	go l.checkpointer(l.hw.Load())
	return l, nil
}

// recover abre los segmentos de la carpeta, o crea el primero si no hay.
func (l *PartitionLog) recover() ([]*Segment, error) {
	l.epochs = newEpochCache(nil)
	l.producers = newProducerTable()
	entries, err := os.ReadDir(l.opts.Dir)
	if err != nil {
		return nil, err
	}
	var bases []int64
	for _, e := range entries {
		if base, ok := parseSegmentFileName(e.Name()); ok && e.Type().IsRegular() {
			bases = append(bases, base)
		}
	}
	if len(bases) == 0 {
		seg, err := createSegment(l.opts.Dir, 0, l.opts.IndexIntervalBytes)
		if err != nil {
			return nil, err
		}
		seg.created = l.opts.now()
		return []*Segment{seg}, nil
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })

	var segs []*Segment
	fail := func(err error) ([]*Segment, error) {
		for _, s := range segs {
			s.close()
		}
		return nil, err
	}
	for i, base := range bases {
		active := i == len(bases)-1
		if i > 0 && base != l.leo.Load() {
			return fail(fmt.Errorf("%w: el segmento %d no empieza donde termina el anterior (%d)",
				record.ErrCorrupt, base, l.leo.Load()))
		}
		seg, rec, err := openSegment(l.opts.Dir, base, l.opts.IndexIntervalBytes, active, l.producers)
		if err != nil {
			return fail(err)
		}
		segs = append(segs, seg)
		for _, e := range rec.epochs {
			l.epochs.assign(e.Epoch, e.StartOffset)
		}
		l.leo.Store(rec.next)
		if active {
			// La edad de un segmento recuperado se cuenta desde que se reabre.
			seg.created = l.opts.now()
			l.opened = rec
		}
	}
	l.start.Store(bases[0])
	hw, err := readHighWatermark(l.opts.Dir)
	if err != nil {
		return fail(err)
	}
	l.hw.Store(min(max(hw, l.start.Load()), l.leo.Load()))
	return segs, nil
}

func readHighWatermark(dir string) (int64, error) {
	data, err := os.ReadFile(filepath.Join(dir, hwCheckpointFile))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	hw, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", hwCheckpointFile, err)
	}
	return hw, nil
}

// writeHighWatermark guarda el HW de forma atómica: archivo temporal,
// fsync y rename. Una caída a mitad deja el valor anterior, nunca uno roto.
func writeHighWatermark(dir string, hw int64) error {
	tmp := filepath.Join(dir, hwCheckpointFile+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(f, "%d\n", hw)
	err = errors.Join(err, f.Sync(), f.Close())
	if err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, hwCheckpointFile))
}

// checkpointer guarda el HW cada HWCheckpointInterval si ha cambiado, hasta
// Close. last es el valor que ya está en el archivo. Un fallo al guardar no detiene el log: queda el valor anterior, que es
// menor y por tanto seguro, y se reintenta en la siguiente vuelta.
func (l *PartitionLog) checkpointer(last int64) {
	defer close(l.saved)
	t := time.NewTicker(l.opts.HWCheckpointInterval)
	defer t.Stop()
	for {
		select {
		case <-l.closing:
			return
		case <-t.C:
			if hw := l.hw.Load(); hw != last && writeHighWatermark(l.opts.Dir, hw) == nil {
				last = hw
			}
		}
	}
}

// active es el segmento que recibe las escrituras.
func (l *PartitionLog) active() *Segment {
	segs := *l.segments.Load()
	return segs[len(segs)-1]
}

// segmentFor devuelve el índice, en segs, del segmento que contiene offset:
// el último cuyo offset base es menor o igual. Búsqueda binaria.
func segmentFor(segs []*Segment, offset int64) int {
	i := sort.Search(len(segs), func(i int) bool { return segs[i].base > offset })
	return max(i-1, 0)
}

// header lee una cabecera para buscar un offset y la cuenta.
func (l *PartitionLog) header(seg *Segment, pos int64) (record.Header, error) {
	l.scanned.Add(1)
	return seg.header(pos)
}

func (l *PartitionLog) LogStartOffset() int64 { return l.start.Load() }
func (l *PartitionLog) LogEndOffset() int64   { return l.leo.Load() }
func (l *PartitionLog) HighWatermark() int64  { return l.hw.Load() }
func (l *PartitionLog) LatestEpoch() int32    { return l.epochs.latest() }

// EndOffsetForEpoch combina la caché con el LEO sin parar al escritor. El
// escritor anota una época nueva antes de mover el LEO y lo baja antes de
// quitar épocas al truncar, así que un LEO leído entre dos lecturas de la
// caché que dan la misma lista es coherente con ella: ni atribuye a la última
// época lotes de una que aún no ve, ni queda por detrás de donde empieza.
func (l *PartitionLog) EndOffsetForEpoch(epoch int32) (int32, int64) {
	for {
		entries := l.epochs.entries.Load()
		leo := l.leo.Load()
		if l.epochs.entries.Load() == entries {
			return endOffsetFor(*entries, epoch, leo)
		}
	}
}

// --- Escrituras: todas pasan por el escritor único ---------------------------------

type writeKind int

const (
	kindLeader writeKind = iota
	kindFollower
	kindTruncate
)

type writeReq struct {
	kind    writeKind
	batches [][]byte // líder: uno; seguidora: los recibidos, ya validados
	epoch   int32
	offset  int64 // truncado
	reply   chan writeRes
}

type writeRes struct {
	base int64
	err  error
}

// submit entrega una petición al escritor y espera su resultado. Si el
// contexto vence después de entregarla, la escritura puede ocurrir igualmente:
// el resultado es indeterminado, como dice el contrato de un timeout.
func (l *PartitionLog) submit(ctx context.Context, req writeReq) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	select {
	case <-l.closing:
		return 0, ErrClosed
	default:
	}
	req.reply = make(chan writeRes, 1)
	select {
	case l.queue <- req:
	case <-l.closing:
		return 0, ErrClosed
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	select {
	case r := <-req.reply:
		return r.base, r.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-l.done:
		// El escritor terminó: o atendió la petición antes de salir (la
		// respuesta está en el canal, que tiene hueco) o no llegó a verla.
		select {
		case r := <-req.reply:
			return r.base, r.err
		default:
			return 0, ErrClosed
		}
	}
}

func (l *PartitionLog) AppendAsLeader(ctx context.Context, batch []byte, leaderEpoch int32) (int64, error) {
	if _, err := record.Validate(batch); err != nil {
		return 0, err
	}
	// Copia: el escritor cambia el offset base y la época, y el búfer del
	// productor no debe cambiar bajo sus pies.
	own := append([]byte(nil), batch...)
	return l.submit(ctx, writeReq{kind: kindLeader, batches: [][]byte{own}, epoch: leaderEpoch})
}

func (l *PartitionLog) AppendAsFollower(ctx context.Context, batches []byte) error {
	parts, err := record.Split(batches)
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		return nil
	}
	own := make([][]byte, len(parts))
	for i, p := range parts {
		if _, err := record.Validate(p); err != nil {
			return err
		}
		own[i] = append([]byte(nil), p...)
	}
	_, err = l.submit(ctx, writeReq{kind: kindFollower, batches: own})
	return err
}

func (l *PartitionLog) TruncateTo(ctx context.Context, offset int64) error {
	_, err := l.submit(ctx, writeReq{kind: kindTruncate, offset: offset})
	return err
}

// writer es la goroutine que posee el segmento y el LEO. La cola no se
// cierra nunca (cerrar un canal en el que otros envían provoca un pánico): al
// empezar Close, el escritor atiende lo que ya estaba en cola y termina.
func (l *PartitionLog) writer() {
	defer close(l.done)
	for {
		select {
		case req := <-l.queue:
			l.handle(req)
		case <-l.closing:
			for {
				select {
				case req := <-l.queue:
					l.handle(req)
				default:
					return
				}
			}
		}
	}
}

func (l *PartitionLog) handle(req writeReq) {
	var res writeRes
	switch req.kind {
	case kindLeader:
		res = l.appendLeader(req.batches[0], req.epoch)
	case kindFollower:
		res.err = l.appendFollower(req.batches)
	case kindTruncate:
		res.err = l.truncate(req.offset)
	}
	req.reply <- res
}

func (l *PartitionLog) appendLeader(b []byte, epoch int32) writeRes {
	base := l.leo.Load()
	record.SetBaseOffset(b, base)
	record.SetLeaderEpoch(b, epoch)
	h, _ := record.ParseHeader(b) // ya validado
	// La comprobación de la secuencia y la escritura van juntas en el
	// escritor único: ningún otro lote del productor puede colarse entre las
	// dos, y el resultado no depende de si quien llama sigue esperando.
	if hasIdentity(h) {
		if dup, err := l.producers.check(h); errors.Is(err, ErrDuplicateSequence) {
			l.duplicates.Add(1)
			return writeRes{base: dup.BaseOffset, err: err}
		} else if err != nil {
			return writeRes{err: err}
		}
	}
	if err := l.write(b); err != nil {
		return writeRes{err: err}
	}
	l.epochs.assign(epoch, base) // antes que el LEO: ver EndOffsetForEpoch
	l.producers.record(h)
	l.leo.Store(h.NextOffset())
	return writeRes{base: base}
}

func (l *PartitionLog) appendFollower(batches [][]byte) error {
	next := l.leo.Load()
	for _, b := range batches { // contiguos entre sí y con el log, antes de escribir nada
		h, _ := record.ParseHeader(b)
		if h.BaseOffset != next {
			return fmt.Errorf("%w: el lote empieza en %d y el log sigue en %d", ErrNonContiguous, h.BaseOffset, next)
		}
		next = h.NextOffset()
	}
	for _, b := range batches {
		h, _ := record.ParseHeader(b)
		if err := l.write(b); err != nil {
			return err
		}
		l.epochs.assign(h.PartitionLeaderEpoch, h.BaseOffset)
		l.producers.record(h)
		l.leo.Store(h.NextOffset())
	}
	return nil
}

func (l *PartitionLog) write(b []byte) error {
	seg := l.active()
	if l.mustRoll(seg, len(b)) {
		var err error
		if seg, err = l.roll(); err != nil {
			return err
		}
	}
	pos, err := seg.append(b)
	if err != nil {
		return err
	}
	h, _ := record.ParseHeader(b) // ya validado
	seg.index.maybeAdd(h.BaseOffset, pos)
	l.batches.Add(1)
	if l.opts.SyncEachAppend {
		return seg.sync()
	}
	return nil
}

// mustRoll dice si un lote de n bytes debe ir a un segmento nuevo: el activo
// ya tiene lotes y, o el lote no cabe, o el activo ha cumplido SegmentAge. Un
// lote mayor que SegmentBytes ocupa él solo un segmento.
func (l *PartitionLog) mustRoll(seg *Segment, n int) bool {
	size := seg.size.Load()
	return size > 0 && (size+int64(n) > l.opts.SegmentBytes || l.opts.now().Sub(seg.created) >= l.opts.SegmentAge)
}

// roll cierra el segmento activo y empieza otro con base en el LEO. El fsync
// va antes de publicar el nuevo: la recuperación confía en que un segmento
// inactivo está completo en disco y solo comprueba sus cabeceras.
func (l *PartitionLog) roll() (*Segment, error) {
	old := l.active()
	if err := old.sync(); err != nil {
		return nil, err
	}
	seg, err := createSegment(l.opts.Dir, l.leo.Load(), l.opts.IndexIntervalBytes)
	if err != nil {
		return nil, err
	}
	seg.created = l.opts.now()
	segs := *l.segments.Load()
	next := append(segs[:len(segs):len(segs)], seg) // copia: la lista publicada no cambia
	l.segments.Store(&next)
	return seg, nil
}

// truncate descarta desde offset. Si offset cae dentro de un lote, se
// descarta el lote entero: el log solo se corta entre lotes. Si cae en un
// segmento anterior al activo, los posteriores se borran enteros, del último
// hacia atrás, de modo que una caída a mitad deja siempre un prefijo
// coherente. Sus archivos siguen abiertos hasta Close, por si un lector los
// está usando.
func (l *PartitionLog) truncate(offset int64) error {
	if offset < l.hw.Load() {
		return fmt.Errorf("%w: %d con el HW en %d", ErrBelowHighWatermark, offset, l.hw.Load())
	}
	if offset >= l.leo.Load() {
		return nil
	}
	segs := *l.segments.Load()
	i := segmentFor(segs, offset)
	seg := segs[i]
	pos, size := seg.index.lookup(offset), seg.size.Load()
	for pos < size {
		h, err := l.header(seg, pos)
		if err != nil {
			return err
		}
		if h.NextOffset() > offset {
			if h.BaseOffset < l.hw.Load() {
				return fmt.Errorf("%w: el lote %d contiene registros confirmados", ErrBelowHighWatermark, h.BaseOffset)
			}
			break
		}
		pos = batchEnd(pos, h)
	}
	for j := len(segs) - 1; j > i; j-- {
		if err := segs[j].remove(); err != nil {
			return err
		}
		l.retired = append(l.retired, segs[j])
		kept := segs[:j:j]
		l.segments.Store(&kept)
	}
	if pos < seg.size.Load() {
		h, err := seg.header(pos)
		if err != nil {
			return err
		}
		if err := seg.truncate(pos); err != nil {
			return err
		}
		l.leo.Store(h.BaseOffset)
		l.epochs.truncateFrom(h.BaseOffset)
		l.producers.truncateFrom(h.BaseOffset)
		return nil
	}
	l.leo.Store(nextOffsetOf(seg))
	l.epochs.truncateFrom(l.leo.Load())
	l.producers.truncateFrom(l.leo.Load())
	return nil
}

// nextOffsetOf es el offset siguiente al último lote de un segmento, o su
// base si está vacío. Solo lo usa truncate, cuando el corte cae justo al
// final de un segmento anterior.
func nextOffsetOf(seg *Segment) int64 {
	next := seg.base
	for pos, size := seg.index.lookup(math.MaxInt64), seg.size.Load(); pos < size; {
		h, err := seg.header(pos)
		if err != nil {
			return next
		}
		next = h.NextOffset()
		pos = batchEnd(pos, h)
	}
	return next
}

// --- Lecturas: sin cerrojos ----------------------------------------------------------

func (l *PartitionLog) SetHighWatermark(hw int64) error {
	for {
		cur := l.hw.Load()
		if hw <= cur {
			return nil
		}
		if hw > l.leo.Load() {
			return fmt.Errorf("%w: HW %d con el LEO en %d", ErrOffsetOutOfRange, hw, l.leo.Load())
		}
		if l.hw.CompareAndSwap(cur, hw) {
			l.signalHighWatermark(false)
			return nil
		}
	}
}

func (l *PartitionLog) HighWatermarkAdvanced() <-chan struct{} { return *l.hwSignal.Load() }

// signalHighWatermark despierta a quienes esperan un avance del HW: cierra el
// canal vigente y publica uno nuevo, o uno ya cerrado si final (al cerrar el
// log). Cada canal lo cierra solo quien lo retira con CompareAndSwap, así que
// dos avances simultáneos nunca cierran el mismo dos veces.
func (l *PartitionLog) signalHighWatermark(final bool) {
	next := make(chan struct{})
	if final {
		close(next)
	}
	for {
		cur := l.hwSignal.Load()
		select {
		case <-*cur:
			return // el log ya se cerró: el canal vigente es el final
		default:
		}
		if l.hwSignal.CompareAndSwap(cur, &next) {
			close(*cur)
			return
		}
	}
}

func (l *PartitionLog) Read(ctx context.Context, offset int64, maxBytes int, iso Isolation) (FetchResult, error) {
	select {
	case <-l.closing:
		return FetchResult{}, ErrClosed
	default:
	}
	// Primero las posiciones, después el tamaño: el escritor publica el tamaño
	// antes que el LEO, así que todo lo que está por debajo del límite leído
	// está ya dentro del tamaño.
	res := FetchResult{LogStartOffset: l.start.Load(), HighWatermark: l.hw.Load(), LogEndOffset: l.leo.Load()}
	if offset < res.LogStartOffset || offset > res.LogEndOffset {
		return res, fmt.Errorf("%w: %d fuera de [%d, %d]", ErrOffsetOutOfRange, offset, res.LogStartOffset, res.LogEndOffset)
	}
	limit := res.HighWatermark
	if iso == ReadUncommitted {
		limit = res.LogEndOffset
	}
	segs := *l.segments.Load()

	// Búsqueda binaria del segmento y, dentro, del índice; desde la entrada
	// encontrada, como mucho IndexIntervalBytes de cabeceras hasta el lote.
	first := segmentFor(segs, offset)
	for i, seg := range segs[first:] {
		pos, size := int64(0), seg.size.Load()
		if i == 0 {
			pos = seg.index.lookup(offset)
		}
		for pos < size {
			if err := ctx.Err(); err != nil {
				return res, err
			}
			h, err := l.header(seg, pos)
			if err != nil {
				return res, err
			}
			if h.BaseOffset >= limit {
				return res, nil
			}
			if h.NextOffset() > offset {
				b, err := seg.batch(pos, h)
				if err != nil {
					return res, err
				}
				if len(res.Batches) > 0 && len(res.Batches)+len(b) > maxBytes {
					return res, nil
				}
				res.Batches = append(res.Batches, b...)
			}
			pos = batchEnd(pos, h)
		}
	}
	return res, nil
}

// Close deja de aceptar escrituras, espera a que el escritor termine las que
// ya tiene, guarda el HW y cierra los segmentos. Es idempotente.
// Stats devuelve los contadores del log desde que se abrió.
func (l *PartitionLog) Stats() Stats {
	return Stats{BatchesWritten: l.batches.Load(), DuplicatesDropped: l.duplicates.Load()}
}

func (l *PartitionLog) Close() error {
	var err error
	l.once.Do(func() {
		close(l.closing)
		l.signalHighWatermark(true) // quien espera datos nuevos se entera del cierre
		<-l.done
		<-l.saved // nadie más escribe el archivo del HW
		err = writeHighWatermark(l.opts.Dir, l.hw.Load())
		for _, seg := range append(*l.segments.Load(), l.retired...) {
			err = errors.Join(err, seg.close())
		}
	})
	return err
}
