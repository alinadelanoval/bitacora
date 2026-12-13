package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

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
}

// hwCheckpointFile guarda el high watermark al cerrar, para recuperarlo al
// abrir. Tras una caída vale el último guardado, que nunca supera el real:
// los consumidores pueden tardar un poco más en ver lo confirmado, pero nunca
// ven algo sin confirmar.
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
// Alcance actual: un solo segmento activo; la rotación llega después sin
// cambiar la interfaz.
type PartitionLog struct {
	opts     Options
	segments atomic.Pointer[[]*Segment] // ordenados por base; el último es el activo
	start    atomic.Int64
	leo      atomic.Int64
	hw       atomic.Int64
	queue    chan writeReq
	done     chan struct{} // se cierra cuando el escritor termina
	closing  chan struct{} // se cierra al empezar Close
	once     sync.Once
	scanned  atomic.Int64 // cabeceras leídas al buscar; lo usan las pruebas
	opened   recovered    // lo que encontró Open en el segmento activo; lo usan las pruebas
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
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	l := &PartitionLog{opts: opts, queue: make(chan writeReq, opts.QueueSize),
		done: make(chan struct{}), closing: make(chan struct{})}
	segs, err := l.recover()
	if err != nil {
		return nil, err
	}
	l.segments.Store(&segs)
	go l.writer()
	return l, nil
}

// recover abre los segmentos de la carpeta, o crea el primero si no hay.
func (l *PartitionLog) recover() ([]*Segment, error) {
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
		seg, rec, err := openSegment(l.opts.Dir, base, l.opts.IndexIntervalBytes, active)
		if err != nil {
			return fail(err)
		}
		segs = append(segs, seg)
		l.leo.Store(rec.next)
		if active {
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
	if err := l.write(b); err != nil {
		return writeRes{err: err}
	}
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
		l.leo.Store(h.NextOffset())
	}
	return nil
}

func (l *PartitionLog) write(b []byte) error {
	seg := l.active()
	pos, err := seg.append(b)
	if err != nil {
		return err
	}
	h, _ := record.ParseHeader(b) // ya validado
	seg.index.maybeAdd(h.BaseOffset, pos)
	if l.opts.SyncEachAppend {
		return seg.sync()
	}
	return nil
}

// truncate descarta desde offset. Si offset cae dentro de un lote, se
// descarta el lote entero: el log solo se corta entre lotes.
func (l *PartitionLog) truncate(offset int64) error {
	if offset < l.hw.Load() {
		return fmt.Errorf("%w: %d con el HW en %d", ErrBelowHighWatermark, offset, l.hw.Load())
	}
	if offset >= l.leo.Load() {
		return nil
	}
	segs := *l.segments.Load()
	seg := segs[segmentFor(segs, offset)]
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
			if err := seg.truncate(pos); err != nil {
				return err
			}
			l.leo.Store(h.BaseOffset)
			return nil
		}
		pos = batchEnd(pos, h)
	}
	return nil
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
			return nil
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
func (l *PartitionLog) Close() error {
	var err error
	l.once.Do(func() {
		close(l.closing)
		<-l.done
		err = writeHighWatermark(l.opts.Dir, l.hw.Load())
		for _, seg := range *l.segments.Load() {
			err = errors.Join(err, seg.close())
		}
	})
	return err
}
