package client

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// ProducerConfig configura un Producer. Los campos a cero toman el valor por
// defecto que dice cada uno.
type ProducerConfig struct {
	// Seeds son direcciones de nodos (o del gateway del prototipo) a las que
	// preguntar los metadatos. Basta una; con varias, el productor sigue
	// funcionando si alguna no responde.
	Seeds []string
	// Acks es el nivel de confirmación de cada lote; por defecto, ACKS_ALL.
	Acks pb.Acks
	// Linger es lo que un lote espera a más mensajes antes de enviarse; por
	// defecto, 5 ms.
	Linger time.Duration
	// BatchSize es el tamaño aproximado, en bytes, a partir del cual un lote se
	// envía sin esperar más; por defecto, 16 KiB.
	BatchSize int
	// RequestTimeout es el timeout_ms de cada Produce; por defecto, 10 s.
	RequestTimeout time.Duration
	// DeliveryTimeout es el plazo total de un lote desde que se abre,
	// reintentos incluidos; por defecto, 30 s.
	DeliveryTimeout time.Duration
	// RetryBackoff y MaxRetryBackoff acotan la espera antes de cada
	// reintento, que se duplica a cada intento; por defecto, 100 ms y 1 s.
	RetryBackoff, MaxRetryBackoff time.Duration
	// RetryBudget es la proporción de reintentos sobre lotes nuevos que se
	// permite a la larga (client.retry.budget, F17); por defecto, 0,1.
	RetryBudget float64
	// MetadataMaxAge es lo que vale un metadato en la caché; por defecto, 5 min.
	MetadataMaxAge time.Duration
	// DialOptions se añaden a cada conexión; con autenticación,
	// WithToken(token).
	DialOptions []grpc.DialOption
	// Idempotent da al productor una identidad (InitProducerId, perfil
	// completo) y numera sus lotes por partición. La líder descarta un lote
	// repetido, así que un lote cuyo resultado se desconoce (REQUEST_TIMED_OUT
	// o un fallo del canal tras enviarlo) se reintenta con la misma secuencia
	// hasta DeliveryTimeout sin riesgo de duplicarlo. Sin él, ese lote termina
	// con ErrIndeterminate y no se reintenta.
	Idempotent bool
}

func (c *ProducerConfig) defaults() {
	if c.Acks == pb.Acks_ACKS_UNSPECIFIED {
		c.Acks = pb.Acks_ACKS_ALL
	}
	set := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	set(&c.Linger, 5*time.Millisecond)
	set(&c.RequestTimeout, 10*time.Second)
	set(&c.DeliveryTimeout, 30*time.Second)
	set(&c.RetryBackoff, 100*time.Millisecond)
	set(&c.MaxRetryBackoff, time.Second)
	set(&c.MetadataMaxAge, 5*time.Minute)
	if c.BatchSize <= 0 {
		c.BatchSize = 16 << 10
	}
	if c.RetryBudget <= 0 {
		c.RetryBudget = 0.1
	}
}

// Message es un registro que publicar.
type Message struct {
	Topic string
	// Partition, si no es nil, fija la partición. Si es nil, la clave decide:
	// murmur2(Key) mod N, y sin clave, reparto sticky.
	Partition *int32
	Key       []byte
	Value     []byte
	// TimestampMs es la marca de tiempo del registro; si es 0, la hora de Send.
	TimestampMs int64
}

// DeliveryResult es el resultado de publicar un mensaje: la partición y el
// offset que recibió, o el error.
type DeliveryResult struct {
	Topic     string
	Partition int32 // -1 si no se llegó a elegir
	Offset    int64 // -1 con ACKS_NONE o si hubo error
	Err       error
}

var (
	// ErrProducerClosed: Send después de Close.
	ErrProducerClosed = errors.New("productor cerrado")
	// ErrIndeterminate: el lote se envió y no se sabe si se escribió
	// (REQUEST_TIMED_OUT, o el canal falló después de enviarlo). Sin
	// identidad de productor no se reintenta, porque reintentarlo podría
	// duplicarlo; con Idempotent se reintenta, y solo acompaña al error final
	// si ningún intento posterior llegó a saber cómo terminó.
	ErrIndeterminate = errors.New("resultado indeterminado: el lote pudo escribirse")
	// ErrRetryBudgetExhausted: un reintento necesario superaba el presupuesto.
	ErrRetryBudgetExhausted = errors.New("presupuesto de reintentos agotado")
	// ErrDeliveryTimeout: venció DeliveryTimeout mientras se reintentaba.
	ErrDeliveryTimeout = errors.New("plazo de entrega vencido")
	// ErrOverloaded: el nodo rechazó el lote por sobrecarga (estado gRPC
	// RESOURCE_EXHAUSTED) sin escribirlo. Se reintenta con retroceso, dentro
	// del presupuesto, sin refrescar los metadatos: la líder no ha cambiado.
	ErrOverloaded = errors.New("nodo sobrecargado: el lote no se escribió")
	// ErrBatchTooLarge: el lote codificado no cabe en un mensaje. No se envía
	// ni se reintenta: ocuparía lo mismo en cada intento.
	ErrBatchTooLarge = errors.New("lote demasiado grande: no se envió")
)

// Delivery es la entrega pendiente de un mensaje.
type Delivery struct {
	done chan struct{}
	res  DeliveryResult
}

func newDelivery() *Delivery { return &Delivery{done: make(chan struct{})} }

func (d *Delivery) finish(r DeliveryResult) {
	d.res = r
	close(d.done)
}

// Done se cierra cuando el resultado está listo.
func (d *Delivery) Done() <-chan struct{} { return d.done }

// Result devuelve el resultado; solo es válido después de Done.
func (d *Delivery) Result() DeliveryResult { return d.res }

// Wait espera el resultado. Si ctx vence antes, devuelve su error, pero la
// entrega sigue su curso.
func (d *Delivery) Wait(ctx context.Context) DeliveryResult {
	select {
	case <-d.done:
		return d.res
	case <-ctx.Done():
		return DeliveryResult{Partition: -1, Offset: -1, Err: ctx.Err()}
	}
}

type topicPartition struct {
	topic     string
	partition int32
}

type pending struct {
	tp         topicPartition
	partitions int // del tema, para el reparto sticky
	rec        record.Record
	d          *Delivery
}

// batch es un lote en construcción o en espera de envío.
type batch struct {
	tp         topicPartition
	partitions int
	recs       []record.Record
	ds         []*Delivery
	bytes      int
	created    time.Time
}

type batchResult struct {
	b    *batch
	base int64
	err  error
}

// Producer publica mensajes en las particiones de sus temas. Descubre el
// líder de cada partición con GetMetadata y lo guarda en caché, agrupa los
// mensajes en un lote por partición y lo envía al líder con la época que
// leyó; ante NOT_LEADER, FENCED_LEADER_EPOCH o una partición todavía
// desconocida, refresca los metadatos y reintenta con
// retroceso exponencial, jitter y un presupuesto de reintentos.
//
// Orden: hay como mucho un lote en vuelo por partición. Si un lote se
// reintenta, el siguiente de esa partición espera, así que los mensajes de
// una partición se escriben en el orden de Send aunque haya reintentos, sin
// necesitar identidad de productor. Las particiones distintas se envían en
// paralelo. Es seguro usarlo desde varias goroutines.
type Producer struct {
	cfg    ProducerConfig
	conns  *conns
	meta   *metadataCache
	sticky *sticky
	budget *retryBudget
	ids    *identities    // nil sin Idempotent
	jitter func() float64 // rand.Float64; las pruebas lo fijan

	in      chan pending
	results chan batchResult
	flushes chan chan struct{}
	stop    chan struct{}
	done    chan struct{}

	closed    atomic.Bool
	closeOnce sync.Once
	attempts  atomic.Int64 // llamadas a Produce enviadas, reintentos incluidos
	batches   atomic.Int64 // lotes distintos que empezaron a enviarse
}

// NewProducer crea un productor. No abre conexiones hasta el primer mensaje.
func NewProducer(cfg ProducerConfig) (*Producer, error) {
	if len(cfg.Seeds) == 0 {
		return nil, errors.New("client: el productor necesita al menos una semilla")
	}
	cfg.defaults()
	c := newConns(cfg.DialOptions)
	p := &Producer{
		cfg: cfg, conns: c, meta: newMetadataCache(cfg.Seeds, c, cfg.MetadataMaxAge),
		sticky: newSticky(), budget: newRetryBudget(cfg.RetryBudget), jitter: rand.Float64,
		in: make(chan pending, 1024), results: make(chan batchResult, 64), flushes: make(chan chan struct{}),
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	if cfg.Idempotent {
		p.ids = newIdentities(p.meta)
	}
	go p.run()
	return p, nil
}

// Attempts es el número de llamadas a Produce enviadas, reintentos incluidos.
// Attempts / Batches es la amplificación por reintentos (F17).
func (p *Producer) Attempts() int64 { return p.attempts.Load() }

// Batches es el número de lotes distintos que el productor empezó a enviar,
// sin contar sus reintentos.
func (p *Producer) Batches() int64 { return p.batches.Load() }

// Produce publica msg y espera su resultado.
func (p *Producer) Produce(ctx context.Context, msg Message) DeliveryResult {
	return p.Send(ctx, msg).Wait(ctx)
}

// Send entrega msg al productor y devuelve su entrega pendiente. Solo espera
// para conocer las particiones del tema, si no están en caché, y si la cola
// del productor está llena; ctx acota esas esperas.
// stickyPending es la partición de un mensaje sin clave ni partición
// explícita mientras va de Send al bucle del productor, que es quien la elige.
const stickyPending int32 = -1

func (p *Producer) Send(ctx context.Context, msg Message) *Delivery {
	d := newDelivery()
	fail := func(part int32, err error) *Delivery {
		d.finish(DeliveryResult{Topic: msg.Topic, Partition: part, Offset: -1, Err: err})
		return d
	}
	if p.closed.Load() {
		return fail(-1, ErrProducerClosed)
	}
	n, err := p.partitionsOf(ctx, msg.Topic)
	if err != nil {
		return fail(-1, err)
	}
	var part int32
	switch {
	case msg.Partition != nil:
		part = *msg.Partition
		if part < 0 || int(part) >= n {
			return fail(part, &Error{Op: "Produce", Code: pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION})
		}
	case msg.Key != nil:
		part = keyPartition(msg.Key, n)
	default:
		// La elige el bucle al añadirlo a un lote (ver add).
		part = stickyPending
	}
	ts := msg.TimestampMs
	if ts == 0 {
		ts = time.Now().UnixMilli()
	}
	pm := pending{tp: topicPartition{msg.Topic, part}, partitions: n,
		rec: record.Record{TimestampMs: ts, Key: msg.Key, Value: msg.Value}, d: d}
	select {
	case p.in <- pm:
		return d
	case <-p.done:
		return fail(part, ErrProducerClosed)
	case <-ctx.Done():
		return fail(part, ctx.Err())
	}
}

// partitionsOf devuelve el número de particiones del tema. Justo después de
// crear un tema, el nodo que responde puede no conocerlo todavía (ADR-011):
// lo intenta tres veces con retroceso antes de dar el tema por inexistente.
func (p *Producer) partitionsOf(ctx context.Context, topic string) (int, error) {
	var err error
	for attempt := 1; ; attempt++ {
		var n int
		if n, err = p.meta.partitions(ctx, topic); err == nil {
			return n, nil
		}
		if Code(err) != pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION || attempt == 3 {
			return 0, err
		}
		select {
		case <-time.After(p.backoff(attempt)):
		case <-ctx.Done():
			return 0, err
		}
	}
}

// Flush envía los lotes abiertos sin esperar a Linger y espera a que todos
// los mensajes entregados hasta ahora tengan resultado.
func (p *Producer) Flush(ctx context.Context) error {
	w := make(chan struct{})
	select {
	case p.flushes <- w:
	case <-p.done:
		return ErrProducerClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-w:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close deja de aceptar mensajes, envía los pendientes (con DeliveryTimeout
// como plazo) y cierra las conexiones. Devuelve el error de Flush si no
// terminaron a tiempo; esas entregas reciben ErrProducerClosed.
func (p *Producer) Close() error {
	var err error
	p.closeOnce.Do(func() {
		p.closed.Store(true)
		ctx, cancel := context.WithTimeout(context.Background(), p.cfg.DeliveryTimeout+p.cfg.RequestTimeout)
		err = p.Flush(ctx)
		cancel()
		close(p.stop)
		<-p.done
		err = errors.Join(err, p.conns.close())
	})
	return err
}

// run es el bucle del productor: el único dueño de los lotes, de la cola de
// cada partición y de qué partición tiene un lote en vuelo.
func (p *Producer) run() {
	defer close(p.done)
	open := map[topicPartition]*batch{}
	queued := map[topicPartition][]*batch{}
	inflight := map[topicPartition]bool{}
	outstanding := 0
	var waiters []chan struct{}

	dispatch := func(tp topicPartition) {
		if inflight[tp] || len(queued[tp]) == 0 {
			return
		}
		b := queued[tp][0]
		queued[tp] = queued[tp][1:]
		inflight[tp] = true
		p.budget.deposit()
		go p.deliver(b)
	}
	seal := func(tp topicPartition) {
		b := open[tp]
		delete(open, tp)
		queued[tp] = append(queued[tp], b)
		p.sticky.batchClosed(tp.topic, tp.partition, b.partitions)
		dispatch(tp)
	}
	add := func(pm pending) {
		// Un mensaje sin clave elige partición aquí, en la goroutine que
		// cierra los lotes: así ve siempre el cierre del lote anterior. Si la
		// eligiera Send, una ráfaga más rápida que este bucle elegiría la
		// misma partición entera antes de que se cerrara el primer lote.
		if pm.tp.partition == stickyPending {
			pm.tp.partition = p.sticky.partition(pm.tp.topic, pm.partitions)
		}
		outstanding++
		b := open[pm.tp]
		if b == nil {
			b = &batch{tp: pm.tp, partitions: pm.partitions, created: time.Now(), bytes: record.HeaderSize}
			open[pm.tp] = b
		}
		b.recs = append(b.recs, pm.rec)
		b.ds = append(b.ds, pm.d)
		b.bytes += len(pm.rec.Key) + len(pm.rec.Value) + 21 // cabecera de registro, aproximada
		if b.bytes >= p.cfg.BatchSize {
			seal(pm.tp)
		}
	}
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()

	for {
		// El temporizador vence con el lote abierto más antiguo.
		var next time.Time
		for _, b := range open {
			if at := b.created.Add(p.cfg.Linger); next.IsZero() || at.Before(next) {
				next = at
			}
		}
		var timerC <-chan time.Time
		if !next.IsZero() {
			timer.Reset(time.Until(next))
			timerC = timer.C
		}

		select {
		case pm := <-p.in:
			add(pm)
		case r := <-p.results:
			inflight[r.b.tp] = false
			outstanding -= len(r.b.ds)
			finishBatch(r.b, r.base, r.err)
			dispatch(r.b.tp)
		case <-timerC:
			now := time.Now()
			for tp, b := range open {
				if !b.created.Add(p.cfg.Linger).After(now) {
					seal(tp)
				}
			}
		case w := <-p.flushes:
			// Primero lo que ya está en la cola de entrada: un Send que volvió
			// antes de Flush entra en este Flush.
		drain:
			for {
				select {
				case pm := <-p.in:
					add(pm)
				default:
					break drain
				}
			}
			for tp := range open {
				seal(tp)
			}
			waiters = append(waiters, w)
		case <-p.stop:
			// Lo que quede (Flush no terminó a tiempo) se da por perdido.
			for _, bs := range queued {
				for _, b := range bs {
					for _, d := range b.ds {
						d.finish(DeliveryResult{Topic: b.tp.topic, Partition: b.tp.partition, Offset: -1, Err: ErrProducerClosed})
					}
				}
			}
			for _, b := range open {
				for _, d := range b.ds {
					d.finish(DeliveryResult{Topic: b.tp.topic, Partition: b.tp.partition, Offset: -1, Err: ErrProducerClosed})
				}
			}
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		if outstanding == 0 {
			for _, w := range waiters {
				close(w)
			}
			waiters = nil
		}
	}
}

// finishBatch da a cada mensaje del lote su resultado: el offset base más su
// posición, o el error.
func finishBatch(b *batch, base int64, err error) {
	for i, d := range b.ds {
		res := DeliveryResult{Topic: b.tp.topic, Partition: b.tp.partition, Offset: -1, Err: err}
		if err == nil && base >= 0 {
			res.Offset = base + int64(i)
		}
		d.finish(res)
	}
}

// deliver envía un lote a su líder hasta que se escribe, falla sin remedio,
// se agota el presupuesto de reintentos o vence DeliveryTimeout.
func (p *Producer) deliver(b *batch) {
	p.batches.Add(1)
	report := func(base int64, err error) {
		select {
		case p.results <- batchResult{b: b, base: base, err: err}:
		case <-p.stop:
			// El bucle ya terminó: el lote estaba en vuelo al cerrar. Sus
			// entregas reciben su resultado aquí.
			finishBatch(b, base, err)
		}
	}
	ctx, cancel := context.WithDeadline(context.Background(), b.created.Add(p.cfg.DeliveryTimeout))
	defer cancel()
	producer := record.NoProducer
	if p.ids != nil {
		var err error
		if producer, err = p.ids.reserve(ctx, b.tp, len(b.recs)); err != nil {
			report(-1, err)
			return
		}
	}
	// maybeWritten: algún intento terminó sin saberse si escribió el lote.
	maybeWritten := false
	end := func(base int64, err error) {
		if p.ids != nil {
			outcome := outcomeWritten
			switch {
			case err == nil:
			case maybeWritten, Code(err) == pb.ErrorCode_ERROR_CODE_OUT_OF_ORDER_SEQUENCE:
				outcome = outcomeUnknown
			default:
				outcome = outcomeNotWritten
			}
			p.ids.finish(b.tp, producer, outcome)
		}
		if err != nil && maybeWritten && !errors.Is(err, ErrIndeterminate) {
			err = fmt.Errorf("%w: %w", ErrIndeterminate, err)
		}
		report(base, err)
	}
	data, err := record.Encode(b.recs, producer)
	if err != nil {
		end(-1, err)
		return
	}
	for attempt := 1; ; attempt++ {
		base, err, retriable := p.send(ctx, b.tp, data)
		if err == nil {
			end(base, nil)
			return
		}
		maybeWritten = maybeWritten || errors.Is(err, ErrIndeterminate)
		if !retriable {
			end(-1, err)
			return
		}
		if !errors.Is(err, ErrOverloaded) {
			p.meta.invalidate(b.tp.topic)
		}
		if !p.budget.withdraw() {
			end(-1, fmt.Errorf("%w: %w", ErrRetryBudgetExhausted, err))
			return
		}
		select {
		case <-time.After(p.backoff(attempt)):
		case <-ctx.Done():
			end(-1, fmt.Errorf("%w: %w", ErrDeliveryTimeout, err))
			return
		}
	}
}

// maxBatchSize es el lote codificado más grande que se envía. Un nodo admite
// mensajes de hasta 4 MiB, el valor por defecto de gRPC, y los rechaza con el
// mismo estado que una sobrecarga, RESOURCE_EXHAUSTED; el margen es para los
// demás campos de ProduceRequest.
const maxBatchSize = 4<<20 - 1<<10

// send hace un intento: busca al líder y le envía el lote. retriable dice si
// se puede volver a enviar: el lote seguro que no se escribió o, con
// Idempotent, no se sabe, y la líder descartará el reintento si ya lo tiene.
func (p *Producer) send(ctx context.Context, tp topicPartition, data []byte) (base int64, err error, retriable bool) {
	if len(data) > maxBatchSize {
		return 0, fmt.Errorf("%w: %d bytes, con un máximo de %d", ErrBatchTooLarge, len(data), maxBatchSize), false
	}
	addr, epoch, err := p.meta.leader(ctx, tp.topic, tp.partition)
	if err != nil {
		// Sin metadatos o sin líder con dirección: todavía no se envió nada.
		return 0, err, ctx.Err() == nil
	}
	conn, err := p.conns.get(addr)
	if err != nil {
		return 0, err, true
	}
	rctx, cancel := context.WithTimeout(ctx, p.cfg.RequestTimeout)
	defer cancel()
	p.attempts.Add(1)
	part := tp.partition
	resp, err := pb.NewLogClient(conn).Produce(rctx, &pb.ProduceRequest{Topic: tp.topic, Partition: &part,
		LeaderEpoch: epoch, Acks: p.cfg.Acks, TimeoutMs: int32(p.cfg.RequestTimeout.Milliseconds()), RecordBatch: data})
	if err != nil {
		switch status.Code(err) {
		case codes.PermissionDenied:
			return 0, err, false
		case codes.ResourceExhausted:
			return 0, fmt.Errorf("%w: %w", ErrOverloaded, err), true
		}
		// El lote pudo llegar al líder antes del fallo.
		p.meta.invalidate(tp.topic)
		return 0, fmt.Errorf("%w: %w", ErrIndeterminate, err), p.ids != nil
	}
	switch code := resp.GetError(); code {
	case pb.ErrorCode_ERROR_CODE_NONE:
		return resp.GetBaseOffset(), nil, false
	case pb.ErrorCode_ERROR_CODE_DUPLICATE_SEQUENCE:
		// Un intento anterior ya lo escribió: es su offset.
		return resp.GetBaseOffset(), nil, false
	case pb.ErrorCode_ERROR_CODE_NOT_LEADER, pb.ErrorCode_ERROR_CODE_FENCED_LEADER_EPOCH,
		pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION, pb.ErrorCode_ERROR_CODE_NOT_ENOUGH_REPLICAS:
		// El líder rechazó el lote sin escribirlo.
		return 0, &Error{Op: "Produce", Code: code}, true
	case pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT:
		return 0, fmt.Errorf("%w: %w", ErrIndeterminate, &Error{Op: "Produce", Code: code}), p.ids != nil
	default:
		return 0, &Error{Op: "Produce", Code: code}, false
	}
}

// backoff es la espera antes del reintento attempt (1, 2, …): RetryBackoff
// duplicado a cada intento, sin pasar de MaxRetryBackoff, con jitter entre la
// mitad y el total para que los productores no reintenten a la vez.
func (p *Producer) backoff(attempt int) time.Duration {
	d := p.cfg.RetryBackoff << min(attempt-1, 30)
	if d <= 0 || d > p.cfg.MaxRetryBackoff {
		d = p.cfg.MaxRetryBackoff
	}
	return d/2 + time.Duration(p.jitter()*float64(d/2))
}

// retryBudget limita los reintentos a una proporción de los lotes nuevos: cada
// lote nuevo deposita ratio y cada reintento retira uno. Empieza lleno para que
// los primeros fallos (un cambio de líder al arrancar) se puedan reintentar,
// pero una racha de fallos no puede multiplicar la carga sobre el clúster.
type retryBudget struct {
	mu     sync.Mutex
	tokens float64
	ratio  float64
	max    float64
}

const retryBudgetMax = 10

func newRetryBudget(ratio float64) *retryBudget {
	return &retryBudget{tokens: retryBudgetMax, ratio: ratio, max: retryBudgetMax}
}

func (r *retryBudget) deposit() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokens = min(r.max, r.tokens+r.ratio)
}

func (r *retryBudget) withdraw() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tokens < 1 {
		return false
	}
	r.tokens--
	return true
}
