package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/pkg/client"
	"github.com/alinadelanoval/bitacora/tools/history"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	probeReader = "probe"
	// consumerDrain es lo que siguen leyendo los consumidores al terminar los
	// escritores.
	consumerDrain = time.Second
	fetchBytes    = 1 << 20
	// errorPause tras un error, para no repetir en bucle contra una líder caída.
	errorPause = 50 * time.Millisecond
	// discoverTimeout es lo que se espera a los nodos al buscar a una líder.
	discoverTimeout = time.Second
)

// Options son los parámetros de una ejecución que no forman parte de la carga.
type Options struct {
	CreateTopic  bool          // crear el tema antes de escribir
	FinalDelay   time.Duration // espera entre el fin de la carga y la lectura final
	FinalTimeout time.Duration // plazo para completar la lectura final
}

// Summary es el resumen de una ejecución: configuración, resultados y cifras.
type Summary struct {
	Workload    Workload       `json:"workload"`
	Endpoint    string         `json:"endpoint"`
	Commit      string         `json:"commit,omitempty"`
	Started     string         `json:"started"`
	DurationS   float64        `json:"duration_s"`
	Writes      map[string]int `json:"writes"` // por resultado: ok, fail, indeterminate
	Errors      map[string]int `json:"errors"` // por código o tipo de error
	ThroughputS float64        `json:"throughput_ok_per_s"`
	LatencyOK   Latency        `json:"latency_ok"`
	ProbePasses int            `json:"probe_passes"`
	ProbeErrors int            `json:"probe_errors"`
	// ConsumerReads son los registros que leyeron los miembros del grupo, y
	// ConsumerCrashes, las caídas provocadas con consumer_crash_every_s.
	ConsumerReads   int `json:"consumer_reads,omitempty"`
	ConsumerCrashes int `json:"consumer_crashes,omitempty"`
	// ProducerAttempts son las llamadas a Produce del productor idempotente,
	// reintentos incluidos: con las escrituras ok, mide la amplificación (F17).
	ProducerAttempts int64 `json:"producer_attempts,omitempty"`
	// ProducerBatches son los lotes distintos que envió: la amplificación
	// por reintentos es ProducerAttempts / ProducerBatches.
	ProducerBatches int64       `json:"producer_batches,omitempty"`
	FinalRead       []FinalRead `json:"final_read"`
}

// FinalRead es el resultado de la lectura final de una partición.
type FinalRead struct {
	Partition     int32  `json:"partition"`
	Complete      bool   `json:"complete"`
	StartOffset   int64  `json:"start_offset"`
	HighWatermark int64  `json:"high_watermark"`
	Records       int    `json:"records"`
	Error         string `json:"error,omitempty"`
}

// Complete indica si todas las particiones tienen lectura final completa.
func (s *Summary) Complete() bool {
	for _, f := range s.FinalRead {
		if !f.Complete {
			return false
		}
	}
	return len(s.FinalRead) > 0
}

func now() string { return time.Now().UTC().Format(time.RFC3339Nano) }

// classify decide el resultado de una escritura según el contrato
// («Resultado indeterminado»): REQUEST_TIMED_OUT o un fallo del canal no dicen
// si el lote se escribió; otro ErrorCode, o no haber llegado a enviarla por no
// conocer a la líder, sí dice que no tuvo efecto.
func classify(err error) (result, reason string) {
	if err == nil {
		return history.ResultOK, ""
	}
	code := client.Code(err)
	switch {
	case errors.Is(err, errNoLeader):
		return history.ResultFail, "NO_LEADER"
	case code == pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT:
		return history.ResultIndeterminate, code.String()
	case code != pb.ErrorCode_ERROR_CODE_NONE:
		return history.ResultFail, code.String()
	case errors.Is(err, context.DeadlineExceeded):
		return history.ResultIndeterminate, "DEADLINE_EXCEEDED"
	case !errors.Is(err, client.ErrIndeterminate) &&
		(errors.Is(err, client.ErrOverloaded) || status.Code(err) == codes.ResourceExhausted):
		// El nodo está sobrecargado y rechazó la escritura sin hacerla
		// (contrato, «Errores»): no tuvo efecto. Llega como estado gRPC en
		// los escritores sin productor y envuelto en ErrOverloaded en el
		// productor idempotente cuando se agota el presupuesto.
		return history.ResultFail, "RESOURCE_EXHAUSTED"
	default:
		return history.ResultIndeterminate, "CHANNEL: " + err.Error()
	}
}

// errorKey agrupa los errores para el resumen sin el texto variable del canal.
func errorKey(reason string) string {
	if len(reason) > 7 && reason[:7] == "CHANNEL" {
		return "CHANNEL"
	}
	return reason
}

// Run ejecuta la carga: escritores concurrentes que nunca reintentan un id,
// un lector probe que relee la cola del log y, al terminar, la lectura final.
func Run(ctx context.Context, r *router, endpoint string, w Workload, opt Options, out *history.Writer,
) (*Summary, error) {
	acks, err := acksProto(w.Acks)
	if err != nil {
		return nil, err
	}
	r.value = w.readValue
	if opt.CreateTopic {
		err := r.createTopic(ctx, "loadgen-"+w.Topic, w.Partitions, w.ReplicationFactor)
		if err != nil {
			return nil, fmt.Errorf("CreateTopic %s: %w", w.Topic, err)
		}
	}

	sum := &Summary{Workload: w, Endpoint: endpoint, Started: now(), Writes: map[string]int{}, Errors: map[string]int{}}
	var (
		mu       sync.Mutex
		okLat    []time.Duration
		next     atomic.Int64
		writeErr atomic.Pointer[error]
	)
	loadCtx := ctx
	if w.DurationS > 0 {
		var cancel context.CancelFunc
		loadCtx, cancel = context.WithTimeout(ctx, time.Duration(w.DurationS)*time.Second)
		defer cancel()
	}
	start := time.Now()

	// send escribe un lote y devuelve el offset del primero y su resultado. Sin
	// idempotencia, una sola petición; con ella, el productor de pkg/client,
	// que reintenta lo que no sabe si se escribió con la misma secuencia.
	send := func(callCtx context.Context, part int32, ids []string, t0 time.Time) (int64, string, string) {
		recs := make([]record.Record, len(ids))
		for i, id := range ids {
			recs[i] = record.Record{TimestampMs: t0.UnixMilli(), Key: []byte(id), Value: w.value(id)}
		}
		off, err := r.produce(callCtx, part, acks, w.TimeoutMs, recs)
		result, reason := classify(err)
		return off, result, reason
	}
	if w.Idempotent {
		p, err := client.NewProducer(client.ProducerConfig{Seeds: r.seeds, Acks: acks, Idempotent: true,
			Linger: time.Millisecond, RequestTimeout: time.Duration(w.TimeoutMs) * time.Millisecond,
			DeliveryTimeout: 3 * time.Duration(w.TimeoutMs) * time.Millisecond, RetryBudget: 1,
			DialOptions: r.opts})
		if err != nil {
			return nil, err
		}
		defer p.Close()
		defer func() { sum.ProducerAttempts, sum.ProducerBatches = p.Attempts(), p.Batches() }()
		send = func(callCtx context.Context, part int32, ids []string, t0 time.Time) (int64, string, string) {
			id := ids[0] // Validate no admite lotes con el productor idempotente
			d := p.Produce(callCtx, client.Message{Topic: w.Topic, Partition: &part, Key: []byte(id), Value: w.value(id),
				TimestampMs: t0.UnixMilli()})
			switch {
			case d.Err == nil:
				return d.Offset, history.ResultOK, ""
			case errors.Is(d.Err, client.ErrIndeterminate):
				return -1, history.ResultIndeterminate, d.Err.Error()
			}
			return -1, history.ResultFail, d.Err.Error()
		}
	}

	batch := int64(max(1, w.BatchRecords))
	writer := func() {
		for loadCtx.Err() == nil {
			b := next.Add(1) - 1 // lotes repartidos hasta ahora
			first, last := b*batch+1, (b+1)*batch
			if w.MaxWrites > 0 {
				last = min(last, int64(w.MaxWrites))
			}
			if first > last {
				return
			}
			ids := make([]string, 0, batch)
			for n := first; n <= last; n++ {
				ids = append(ids, fmt.Sprintf("w-%07d", n))
			}
			part := int32(b % int64(w.Partitions))
			// El plazo del canal deja margen sobre timeout_ms: así el
			// servidor responde REQUEST_TIMED_OUT antes de que el cliente corte.
			callTimeout := time.Duration(w.TimeoutMs)*time.Millisecond + 2*time.Second
			if w.Idempotent {
				callTimeout = 4*time.Duration(w.TimeoutMs)*time.Millisecond + 2*time.Second // cabe DeliveryTimeout
			}
			callCtx, cancel := context.WithTimeout(ctx, callTimeout)
			t0 := time.Now()
			off, result, reason := send(callCtx, part, ids, t0)
			lat := time.Since(t0)
			cancel()
			if result != history.ResultOK || acks == pb.Acks_ACKS_NONE {
				off = -1
			}
			// Todos los registros de un lote comparten resultado y latencia.
			for i, id := range ids {
				o := off
				if o >= 0 {
					o += int64(i)
				}
				e := history.Entry{Op: history.OpProduce, TS: now(), Topic: w.Topic, Partition: part, ID: id, Key: id,
					Acks: w.Acks, Result: result, Error: reason, Offset: history.Int64(o), LatencyUs: lat.Microseconds(),
					ElapsedUs: time.Since(start).Microseconds()}
				if err := out.Write(e); err != nil {
					writeErr.CompareAndSwap(nil, &err)
					return
				}
			}
			mu.Lock()
			sum.Writes[result] += len(ids)
			if result == history.ResultOK {
				okLat = append(okLat, lat)
			} else {
				sum.Errors[errorKey(reason)] += len(ids)
			}
			mu.Unlock()
			if result != history.ResultOK {
				select {
				case <-loadCtx.Done():
				case <-time.After(errorPause):
				}
			}
		}
	}

	var wg sync.WaitGroup
	for range w.Concurrency {
		wg.Add(1)
		go func() { defer wg.Done(); writer() }()
	}
	// Los consumidores del grupo leen mientras escriben los escritores y un
	// momento más, para leer lo último.
	consumeCtx, stopConsumers := context.WithCancel(ctx)
	defer stopConsumers()
	var consumers sync.WaitGroup
	var consumerErr atomic.Pointer[error]
	var consumerReads, consumerCrashes atomic.Int64
	for i := range w.Consumers {
		consumers.Add(1)
		go func() {
			defer consumers.Done()
			var crashEvery time.Duration
			if i == 0 {
				crashEvery = time.Duration(w.ConsumerCrashEveryS) * time.Second
			}
			n, crashes, err := consumeWithChurn(consumeCtx, r, w, i, crashEvery, start, out)
			consumerReads.Add(int64(n))
			consumerCrashes.Add(int64(crashes))
			if err != nil {
				consumerErr.CompareAndSwap(nil, &err)
			}
		}()
	}
	// El probe termina con los escritores, también cuando la carga acaba por
	// max_writes antes del plazo.
	probeCtx, stopProbe := context.WithCancel(loadCtx)
	defer stopProbe()
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		if w.ProbeIntervalMs > 0 {
			sum.ProbePasses, sum.ProbeErrors = probe(probeCtx, r, w, start, out)
		}
	}()
	wg.Wait()
	elapsed := time.Since(start)
	stopProbe()
	<-probeDone
	if w.Consumers > 0 {
		select {
		case <-ctx.Done():
		case <-time.After(consumerDrain):
		}
	}
	stopConsumers()
	consumers.Wait()
	if p := writeErr.Load(); p != nil {
		return nil, fmt.Errorf("historial: %w", *p)
	}
	if p := consumerErr.Load(); p != nil {
		return nil, fmt.Errorf("consumidores: %w", *p)
	}
	sum.ConsumerReads = int(consumerReads.Load())
	sum.ConsumerCrashes = int(consumerCrashes.Load())

	sum.DurationS = elapsed.Seconds()
	sum.LatencyOK = summarize(okLat)
	if elapsed > 0 {
		sum.ThroughputS = float64(sum.Writes[history.ResultOK]) / elapsed.Seconds()
	}

	select {
	case <-ctx.Done():
		return sum, ctx.Err()
	case <-time.After(opt.FinalDelay):
	}
	for p := range w.Partitions {
		fr := finalRead(ctx, r, p, opt.FinalTimeout, out)
		sum.FinalRead = append(sum.FinalRead, fr)
	}
	return sum, nil
}
