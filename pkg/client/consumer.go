package client

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// TopicPartition identifica una partición de un tema.
type TopicPartition struct {
	Topic     string
	Partition int32
}

func (tp TopicPartition) String() string { return fmt.Sprintf("%s-%d", tp.Topic, tp.Partition) }

// ConsumerConfig configura un Consumer. Los campos a cero toman el valor por
// defecto que dice cada uno.
type ConsumerConfig struct {
	// Seeds son direcciones de nodos (o del gateway del prototipo) a las que
	// preguntar los metadatos.
	Seeds []string
	// MaxWait es lo que espera un Fetch, y Poll, cuando no hay registros
	// nuevos; por defecto, 500 ms.
	MaxWait time.Duration
	// MaxBytes es el max_bytes de cada Fetch; por defecto, 1 MiB.
	MaxBytes int32
	// RetryBackoff es lo que espera una partición antes de volver a leerse
	// tras un error; por defecto, 100 ms.
	RetryBackoff time.Duration
	// MetadataMaxAge es lo que vale un metadato en la caché; por defecto, 5 min.
	MetadataMaxAge time.Duration
	// DialOptions se añaden a cada conexión; con autenticación,
	// WithToken(token).
	DialOptions []grpc.DialOption
}

func (c *ConsumerConfig) defaults() {
	if c.MaxWait <= 0 {
		c.MaxWait = 500 * time.Millisecond
	}
	if c.MaxBytes <= 0 {
		c.MaxBytes = 1 << 20
	}
	if c.RetryBackoff <= 0 {
		c.RetryBackoff = 100 * time.Millisecond
	}
	if c.MetadataMaxAge <= 0 {
		c.MetadataMaxAge = 5 * time.Minute
	}
}

// ConsumerRecord es un registro leído de una partición.
type ConsumerRecord struct {
	Topic       string
	Partition   int32
	Offset      int64
	TimestampMs int64
	Key         []byte
	Value       []byte
}

// PartitionError es un error de lectura de una partición concreta.
type PartitionError struct {
	TopicPartition
	Err error
}

func (e *PartitionError) Error() string { return e.TopicPartition.String() + ": " + e.Err.Error() }
func (e *PartitionError) Unwrap() error { return e.Err }

// ErrNotAssigned: Seek de una partición que el consumidor no tiene asignada.
var ErrNotAssigned = errors.New("partición no asignada al consumidor")

// partState es lo que el consumidor sabe de una partición asignada.
type partState struct {
	position  int64
	gen       uint64    // sube con cada Seek: una lectura de antes se descarta
	inflight  bool      // hay un Fetch en vuelo
	notBefore time.Time // tras un error, no se lee antes
	stopped   error     // OFFSET_OUT_OF_RANGE: no se lee hasta el siguiente Seek
}

type fetchResult struct {
	tp     TopicPartition
	offset int64
	gen    uint64
	recs   []ConsumerRecord
	err    error
}

// Consumer lee las particiones que se le asignan, cada una desde su posición,
// y devuelve sus registros en orden de offset. La posición de cada partición
// vive en el consumidor, en memoria: avanza con lo que devuelve Poll y cambia
// con Seek; no se guarda en ningún sitio hasta que un grupo la confirme.
//
// Poll lee con la espera de Fetch (long polling): pide a cada líder las
// particiones que tiene asignadas y que no tienen datos pendientes, agrupadas
// por líder sobre una conexión por nodo, y vuelve en cuanto alguna trae
// registros. Las lecturas que siguen en vuelo al volver dejan su resultado
// para el siguiente Poll. Es seguro usarlo desde varias goroutines, pero los
// registros de una partición solo salen en orden si una sola goroutine llama a
// Poll.
type Consumer struct {
	cfg   ConsumerConfig
	conns *conns
	meta  *metadataCache

	ctx    context.Context // lo cancela Close: termina las lecturas en vuelo
	cancel context.CancelFunc

	pollMu  sync.Mutex // un Poll cada vez
	mu      sync.Mutex
	parts   map[TopicPartition]*partState
	order   []TopicPartition // orden de Assign
	results chan fetchResult
	fetches atomic.Int64 // llamadas a Fetch; lo usan las pruebas
}

// NewConsumer crea un consumidor sin particiones asignadas.
func NewConsumer(cfg ConsumerConfig) (*Consumer, error) {
	if len(cfg.Seeds) == 0 {
		return nil, errors.New("client: el consumidor necesita al menos una semilla")
	}
	cfg.defaults()
	c := newConns(cfg.DialOptions)
	ctx, cancel := context.WithCancel(context.Background())
	return &Consumer{cfg: cfg, conns: c, meta: newMetadataCache(cfg.Seeds, c, cfg.MetadataMaxAge),
		ctx: ctx, cancel: cancel, parts: map[TopicPartition]*partState{}, results: make(chan fetchResult, 256)}, nil
}

// Assign fija las particiones que lee el consumidor. Una partición nueva
// empieza en el offset 0, el principio del log; una que ya estaba conserva su
// posición. Las que dejan de estar se olvidan, y lo que se estuviera leyendo
// de ellas se descarta.
func (c *Consumer) Assign(tps ...TopicPartition) {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := make(map[TopicPartition]*partState, len(tps))
	c.order = c.order[:0]
	for _, tp := range tps {
		if _, dup := next[tp]; dup {
			continue
		}
		st, ok := c.parts[tp]
		if !ok {
			st = &partState{}
		}
		next[tp] = st
		c.order = append(c.order, tp)
	}
	c.parts = next
}

// Assignment devuelve las particiones asignadas, en el orden de Assign.
func (c *Consumer) Assignment() []TopicPartition {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.order)
}

// Seek mueve la posición de una partición asignada: el siguiente Poll la lee
// desde offset. Una lectura en vuelo desde la posición anterior se descarta
// al llegar.
func (c *Consumer) Seek(tp TopicPartition, offset int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.parts[tp]
	if !ok {
		return &PartitionError{tp, ErrNotAssigned}
	}
	st.position = offset
	st.gen++
	st.stopped = nil
	st.notBefore = time.Time{}
	return nil
}

// Position devuelve el offset del siguiente registro que Poll devolverá de la
// partición, y false si no está asignada.
func (c *Consumer) Position(tp TopicPartition) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.parts[tp]
	if !ok {
		return 0, false
	}
	return st.position, true
}

// Poll devuelve los registros disponibles de las particiones asignadas, en
// orden de offset dentro de cada partición, y avanza sus posiciones. Si no
// hay ninguno, espera hasta MaxWait y vuelve vacío.
//
// Los errores de cambio de líder o de una partición todavía no abierta se
// resuelven solos (refresca los metadatos y vuelve a leer). Los demás vuelven
// como *PartitionError, unidos con errors.Join, junto con los registros que sí
// llegaron. Una posición fuera de rango (OFFSET_OUT_OF_RANGE) detiene esa
// partición hasta un Seek: el consumidor no la sustituye por otra.
func (c *Consumer) Poll(ctx context.Context) ([]ConsumerRecord, error) {
	c.pollMu.Lock()
	defer c.pollMu.Unlock()
	timer := time.NewTimer(c.cfg.MaxWait)
	defer timer.Stop()
	var out []ConsumerRecord
	var errs []error
	for {
		retryAt := c.startFetches(ctx, &errs)
		var retryC <-chan time.Time
		var retry *time.Timer
		if !retryAt.IsZero() {
			retry = time.NewTimer(time.Until(retryAt))
			retryC = retry.C
		}
		stopRetry := func() {
			if retry != nil {
				retry.Stop()
			}
		}
		select {
		case r := <-c.results:
			c.handle(r, &out, &errs)
		drain:
			for {
				select {
				case r := <-c.results:
					c.handle(r, &out, &errs)
				default:
					break drain
				}
			}
			if len(out) > 0 || len(errs) > 0 {
				stopRetry()
				return out, errors.Join(errs...)
			}
		case <-retryC:
		case <-timer.C:
			stopRetry()
			return out, errors.Join(errs...)
		case <-ctx.Done():
			stopRetry()
			return out, ctx.Err()
		}
		stopRetry()
	}
}

// startFetches lanza un Fetch por cada partición que puede leerse ahora,
// agrupadas por su líder, y devuelve cuándo podrá leerse la primera que está
// esperando tras un error (cero si ninguna).
func (c *Consumer) startFetches(ctx context.Context, errs *[]error) time.Time {
	type job struct {
		tp     TopicPartition
		offset int64
		gen    uint64
		epoch  int32 // del líder, según los metadatos
	}
	c.mu.Lock()
	now := time.Now()
	var ready []job
	var retryAt time.Time
	for _, tp := range c.order {
		st := c.parts[tp]
		switch {
		case st.inflight || st.stopped != nil:
		case st.notBefore.After(now):
			if retryAt.IsZero() || st.notBefore.Before(retryAt) {
				retryAt = st.notBefore
			}
		default:
			st.inflight = true
			ready = append(ready, job{tp: tp, offset: st.position, gen: st.gen})
		}
	}
	c.mu.Unlock()

	byLeader := map[string][]job{}
	for _, j := range ready {
		addr, epoch, err := c.meta.leader(ctx, j.tp.Topic, j.tp.Partition)
		if err != nil {
			c.failed(j.tp, j.gen, err, errs)
			continue
		}
		j.epoch = epoch
		byLeader[addr] = append(byLeader[addr], j)
	}
	for addr, jobs := range byLeader {
		conn, err := c.conns.get(addr)
		if err != nil {
			for _, j := range jobs {
				c.failed(j.tp, j.gen, err, errs)
			}
			continue
		}
		lc := pb.NewLogClient(conn)
		for _, j := range jobs {
			go func() {
				c.fetches.Add(1)
				fctx, cancel := context.WithTimeout(c.ctx, c.cfg.MaxWait+10*time.Second)
				defer cancel()
				recs, _, err := fetchRecords(fctx, lc, j.tp.Topic, j.tp.Partition, j.epoch, j.offset, c.cfg.MaxBytes,
					int32(c.cfg.MaxWait.Milliseconds()))
				r := fetchResult{tp: j.tp, offset: j.offset, gen: j.gen, err: err}
				for _, rec := range recs {
					r.recs = append(r.recs, ConsumerRecord{Topic: j.tp.Topic, Partition: j.tp.Partition,
						Offset: rec.Offset, TimestampMs: rec.TimestampMs, Key: rec.Key, Value: rec.Value})
				}
				select {
				case c.results <- r:
				case <-c.ctx.Done():
				}
			}()
		}
	}
	return retryAt
}

// failed anota que no se pudo lanzar la lectura de tp: se reintenta tras
// RetryBackoff. Una partición o un tema desconocidos se devuelven además como
// error, por si no existen.
func (c *Consumer) failed(tp TopicPartition, gen uint64, err error, errs *[]error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.parts[tp]
	if !ok || st.gen != gen {
		return
	}
	st.inflight = false
	st.notBefore = time.Now().Add(c.cfg.RetryBackoff)
	if Code(err) == pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION {
		*errs = append(*errs, &PartitionError{tp, err})
	}
}

// handle aplica el resultado de una lectura: avanza la posición y añade los
// registros a out, o anota el error.
func (c *Consumer) handle(r fetchResult, out *[]ConsumerRecord, errs *[]error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.parts[r.tp]
	if !ok {
		return // ya no está asignada
	}
	if st.gen != r.gen || st.position != r.offset {
		st.inflight = false
		return // un Seek posterior la dejó obsoleta
	}
	st.inflight = false
	if r.err != nil {
		switch Code(r.err) {
		case pb.ErrorCode_ERROR_CODE_OFFSET_OUT_OF_RANGE:
			st.stopped = r.err
			*errs = append(*errs, &PartitionError{r.tp, r.err})
		case pb.ErrorCode_ERROR_CODE_NOT_LEADER, pb.ErrorCode_ERROR_CODE_FENCED_LEADER_EPOCH,
			pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION:
			// Cambio de líder (este cliente o esa líder van atrasados), o
			// partición aún sin abrir (ADR-011).
			c.meta.invalidate(r.tp.Topic)
			st.notBefore = time.Now().Add(c.cfg.RetryBackoff)
		case pb.ErrorCode_ERROR_CODE_NONE:
			// Fallo del canal: el nodo pudo caer; otro puede ser el líder.
			c.meta.invalidate(r.tp.Topic)
			st.notBefore = time.Now().Add(c.cfg.RetryBackoff)
		default:
			st.notBefore = time.Now().Add(c.cfg.RetryBackoff)
			*errs = append(*errs, &PartitionError{r.tp, r.err})
		}
		return
	}
	if len(r.recs) > 0 {
		st.position = r.recs[len(r.recs)-1].Offset + 1
		*out = append(*out, r.recs...)
	}
}

// Records recorre los registros de las particiones asignadas llamando a Poll
// sin fin, hasta que ctx se cancela o quien recorre se detiene. Un error de
// Poll se entrega como un par (registro vacío, error) y la lectura sigue.
func (c *Consumer) Records(ctx context.Context) iter.Seq2[ConsumerRecord, error] {
	return func(yield func(ConsumerRecord, error) bool) {
		for {
			recs, err := c.Poll(ctx)
			for _, r := range recs {
				if !yield(r, nil) {
					return
				}
			}
			if ctx.Err() != nil {
				return
			}
			if err != nil && !yield(ConsumerRecord{}, err) {
				return
			}
		}
	}
}

// Close termina las lecturas en vuelo y cierra las conexiones.
func (c *Consumer) Close() error {
	c.cancel()
	return c.conns.close()
}
