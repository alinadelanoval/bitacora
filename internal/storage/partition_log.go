package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
}

// ErrRecoveryNotImplemented: la carpeta ya tiene segmentos. Reabrirlos exige
// validar y truncar lo que quedó a medias, que llega con la recuperación.
var ErrRecoveryNotImplemented = errors.New("la carpeta ya tiene segmentos y la recuperación aún no existe")

// PartitionLog implementa Log sobre un segmento en disco.
//
// Concurrencia: un único escritor, una goroutine que atiende la cola de
// escrituras en orden. Asigna los offsets, escribe y publica el LEO con
// atomic.Int64 después de escribir. Los lectores no toman cerrojos: leen el
// LEO o el HW publicados y, como el segmento solo crece, nunca ven un lote a
// medio escribir.
//
// Alcance actual: un solo segmento, búsqueda lineal en Read y sin
// recuperación al reabrir. El índice disperso, la recuperación y la rotación
// de segmentos llegan después sin cambiar la interfaz.
type PartitionLog struct {
	opts    Options
	seg     *Segment
	start   atomic.Int64
	leo     atomic.Int64
	hw      atomic.Int64
	queue   chan writeReq
	done    chan struct{} // se cierra cuando el escritor termina
	closing chan struct{} // se cierra al empezar Close
	once    sync.Once
}

var _ Log = (*PartitionLog)(nil)

// Open crea el log de una réplica en una carpeta sin segmentos.
func Open(opts Options) (*PartitionLog, error) {
	if opts.QueueSize <= 0 {
		opts.QueueSize = 1024
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	existing, err := filepath.Glob(filepath.Join(opts.Dir, "*.log"))
	if err != nil {
		return nil, err
	}
	if len(existing) > 0 {
		return nil, fmt.Errorf("%w: %s", ErrRecoveryNotImplemented, opts.Dir)
	}
	seg, err := createSegment(opts.Dir, 0)
	if err != nil {
		return nil, err
	}
	l := &PartitionLog{opts: opts, seg: seg, queue: make(chan writeReq, opts.QueueSize),
		done: make(chan struct{}), closing: make(chan struct{})}
	go l.writer()
	return l, nil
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
	if _, err := l.seg.append(b); err != nil {
		return err
	}
	if l.opts.SyncEachAppend {
		return l.seg.sync()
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
	pos, size := int64(0), l.seg.size.Load()
	for pos < size {
		h, err := l.seg.header(pos)
		if err != nil {
			return err
		}
		if h.NextOffset() > offset {
			if h.BaseOffset < l.hw.Load() {
				return fmt.Errorf("%w: el lote %d contiene registros confirmados", ErrBelowHighWatermark, h.BaseOffset)
			}
			if err := l.seg.truncate(pos); err != nil {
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
	size := l.seg.size.Load()

	// Búsqueda lineal del lote que contiene offset (el índice la hará logarítmica).
	for pos := int64(0); pos < size; {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		h, err := l.seg.header(pos)
		if err != nil {
			return res, err
		}
		if h.BaseOffset >= limit {
			break
		}
		if h.NextOffset() > offset {
			b, err := l.seg.batch(pos, h)
			if err != nil {
				return res, err
			}
			if len(res.Batches) > 0 && len(res.Batches)+len(b) > maxBytes {
				break
			}
			res.Batches = append(res.Batches, b...)
		}
		pos = batchEnd(pos, h)
	}
	return res, nil
}

// Close deja de aceptar escrituras, espera a que el escritor termine las que
// ya tiene y cierra el segmento. Es idempotente.
func (l *PartitionLog) Close() error {
	var err error
	l.once.Do(func() {
		close(l.closing)
		<-l.done
		err = l.seg.close()
	})
	return err
}
