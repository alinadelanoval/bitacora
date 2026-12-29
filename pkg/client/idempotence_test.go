package client

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

type producerKey struct {
	tp topicPartition
	id int64
}

type seenBatch struct {
	first, count int32
	base         int64
}

// InitProducerId da identidades consecutivas desde 100, la misma para el
// mismo request_id.
func (n *fakeNode) InitProducerId(_ context.Context, req *pb.InitProducerIdRequest) (*pb.InitProducerIdResponse, error) {
	c := n.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.noPIDs {
		return nil, status.Error(codes.Unimplemented, "perfil básico")
	}
	if c.pids == nil {
		c.pids = map[string]int64{}
	}
	id, ok := c.pids[req.GetRequestId()]
	if !ok {
		id = 100 + int64(len(c.pids))
		c.pids[req.GetRequestId()] = id
	}
	return &pb.InitProducerIdResponse{ProducerId: id}, nil
}

// sequenceLocked aplica, como la líder, la regla de secuencias a un lote con
// identidad: un lote ya visto es DUPLICATE_SEQUENCE con su offset, y uno que
// no sigue al último, OUT_OF_ORDER_SEQUENCE. Se llama con c.mu tomado.
func (c *fakeCluster) sequenceLocked(tp topicPartition, h record.Header) (pb.ErrorCode, int64) {
	if h.Producer.ID < 0 {
		return pb.ErrorCode_ERROR_CODE_NONE, 0
	}
	seen := c.sequences[producerKey{tp, h.Producer.ID}]
	for _, b := range seen {
		if b.first == h.Producer.BaseSequence && b.count == h.RecordCount {
			return pb.ErrorCode_ERROR_CODE_DUPLICATE_SEQUENCE, b.base
		}
	}
	if n := len(seen); n > 0 && seen[n-1].first+seen[n-1].count != h.Producer.BaseSequence {
		return pb.ErrorCode_ERROR_CODE_OUT_OF_ORDER_SEQUENCE, 0
	}
	return pb.ErrorCode_ERROR_CODE_NONE, 0
}

func (c *fakeCluster) rememberLocked(tp topicPartition, h record.Header, base int64) {
	if h.Producer.ID < 0 {
		return
	}
	if c.sequences == nil {
		c.sequences = map[producerKey][]seenBatch{}
	}
	k := producerKey{tp, h.Producer.ID}
	c.sequences[k] = append(c.sequences[k], seenBatch{h.Producer.BaseSequence, h.RecordCount, base})
}

// producersSent son las identidades y secuencias de los intentos a tp.
func (c *fakeCluster) producersSent(tp topicPartition) []record.Producer {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []record.Producer
	for _, a := range c.attempts {
		if a.tp == tp {
			out = append(out, a.producer)
		}
	}
	return out
}

func (c *fakeCluster) identitiesGiven() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pids)
}

// Con respuestas perdidas tras escribir (un fallo del canal o
// REQUEST_TIMED_OUT), el productor idempotente reintenta con la misma
// secuencia y cada mensaje queda una vez, con el offset del original.
func TestProducer_Idempotent_LostResponsesRetried_EachRecordOnce(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0, 0)
	c.lose = func(_ topicPartition, n int) (pb.ErrorCode, error) {
		switch n % 3 { // de cada tres intentos a una partición, dos pierden la respuesta
		case 0:
			return pb.ErrorCode_ERROR_CODE_NONE, status.Error(codes.Unavailable, "respuesta perdida")
		case 1:
			return pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT, nil
		}
		return pb.ErrorCode_ERROR_CODE_NONE, nil
	}
	p := newTestProducer(t, c, ProducerConfig{Idempotent: true, BatchSize: 1, RetryBudget: 5})
	var msgs []Message
	for i := range 12 {
		msgs = append(msgs, Message{Topic: "t", Partition: part(int32(i % 2)), Value: []byte(fmt.Sprint(i))})
	}
	results := sendAll(t, p, msgs)
	for partition := int32(0); partition < 2; partition++ {
		recs := c.records("t", partition)
		if len(recs) != 6 {
			t.Fatalf("partición %d: %d registros; se esperaban 6, sin duplicados", partition, len(recs))
		}
		for i, r := range recs {
			if want := fmt.Sprint(2*i + int(partition)); string(r.Value) != want {
				t.Fatalf("partición %d, offset %d: %q; se esperaba %q", partition, i, r.Value, want)
			}
		}
	}
	for i, r := range results {
		if r.Err != nil || r.Offset != int64(i/2) {
			t.Errorf("mensaje %d: offset %d, %v; se esperaba %d", i, r.Offset, r.Err, i/2)
		}
	}
	if n := c.identitiesGiven(); n != 1 {
		t.Errorf("%d identidades; se esperaba una para todo el productor", n)
	}
}

// Cada partición numera sus lotes por registros desde 0, y los reintentos
// llevan la misma secuencia.
func TestProducer_Idempotent_SequencesCountRecordsPerPartition(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0, 0)
	c.hook = func(_ int, _ topicPartition, n int) pb.ErrorCode {
		if n == 1 {
			return pb.ErrorCode_ERROR_CODE_NOT_LEADER // el segundo intento se rechaza y se repite
		}
		return pb.ErrorCode_ERROR_CODE_NONE
	}
	p := newTestProducer(t, c, ProducerConfig{Idempotent: true})
	for _, n := range []int{3, 1, 2} {
		var msgs []Message
		for range n {
			msgs = append(msgs, Message{Topic: "t", Partition: part(0), Value: []byte("v")})
		}
		sendAll(t, p, msgs)
		if err := p.Flush(testCtx(t)); err != nil {
			t.Fatal(err)
		}
	}
	var seqs []int32
	for _, pr := range c.producersSent(topicPartition{"t", 0}) {
		if pr.ID != 100 || pr.Epoch != 0 {
			t.Fatalf("identidad %d/%d; se esperaba 100/0", pr.ID, pr.Epoch)
		}
		seqs = append(seqs, pr.BaseSequence)
	}
	if want := []int32{0, 3, 3, 4}; fmt.Sprint(seqs) != fmt.Sprint(want) {
		t.Fatalf("secuencias enviadas %v; se esperaba %v", seqs, want)
	}
}

// Un lote rechazado sin escribirse devuelve su secuencia: el siguiente la
// usa, con la misma identidad.
func TestProducer_Idempotent_RejectedBatch_NextReusesItsSequence(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0)
	c.hook = func(_ int, _ topicPartition, n int) pb.ErrorCode {
		if n == 0 {
			return pb.ErrorCode_ERROR_CODE_INVALID_REQUEST
		}
		return pb.ErrorCode_ERROR_CODE_NONE
	}
	p := newTestProducer(t, c, ProducerConfig{Idempotent: true})
	if r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("a")}); Code(r.Err) != pb.ErrorCode_ERROR_CODE_INVALID_REQUEST {
		t.Fatalf("primer lote: %v", r.Err)
	}
	if r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("b")}); r.Err != nil {
		t.Fatal(r.Err)
	}
	sent := c.producersSent(topicPartition{"t", 0})
	if sent[1].ID != sent[0].ID || sent[1].BaseSequence != 0 || c.identitiesGiven() != 1 {
		t.Fatalf("lotes %+v con %d identidades; el segundo debía reutilizar la secuencia 0", sent, c.identitiesGiven())
	}
}

// Si un lote termina sin saberse si se escribió, o la líder no acepta su
// secuencia, la partición pasa a una identidad nueva y empieza en 0: el lote
// siguiente no puede confundirse con él.
func TestProducer_Idempotent_UnknownOutcomeOrOutOfOrder_NextBatchUsesNewIdentity(t *testing.T) {
	for _, c := range []struct {
		name string
		code pb.ErrorCode
		want error
	}{
		{"resultado desconocido al vencer el plazo", pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT, ErrIndeterminate},
		{"secuencia rechazada", pb.ErrorCode_ERROR_CODE_OUT_OF_ORDER_SEQUENCE, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			fc := newFakeCluster(t, 1, true)
			fc.topic("t", 0)
			failing := true
			fc.hook = func(int, topicPartition, int) pb.ErrorCode {
				fc.mu.Lock()
				defer fc.mu.Unlock()
				if failing {
					return c.code
				}
				return pb.ErrorCode_ERROR_CODE_NONE
			}
			p := newTestProducer(t, fc, ProducerConfig{Idempotent: true, DeliveryTimeout: 300 * time.Millisecond,
				RequestTimeout: 100 * time.Millisecond})
			r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("a")})
			// Con resultado desconocido, el último error puede ser el del plazo, si
			// vence mientras se piden los metadatos: basta con que sea indeterminado.
			if c.want != nil && !errors.Is(r.Err, c.want) || c.want == nil && Code(r.Err) != c.code {
				t.Fatalf("primer lote: %v; se esperaba %v", r.Err, c.code)
			}
			fc.mu.Lock()
			failing = false
			fc.mu.Unlock()
			if r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("b")}); r.Err != nil {
				t.Fatal(r.Err)
			}
			sent := fc.producersSent(topicPartition{"t", 0})
			last := sent[len(sent)-1]
			if last.ID == sent[0].ID || last.BaseSequence != 0 || fc.identitiesGiven() != 2 {
				t.Fatalf("último lote %+v, primero %+v, %d identidades; se esperaba una identidad nueva desde 0",
					last, sent[0], fc.identitiesGiven())
			}
		})
	}
}

// Una partición que cambia de identidad no arrastra a las demás: siguen con
// la suya y su secuencia.
func TestProducer_Idempotent_IdentityChangeInOnePartition_OthersKeepTheirs(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0, 0)
	c.hook = func(_ int, tp topicPartition, n int) pb.ErrorCode {
		if tp.partition == 0 && n == 1 {
			return pb.ErrorCode_ERROR_CODE_OUT_OF_ORDER_SEQUENCE
		}
		return pb.ErrorCode_ERROR_CODE_NONE
	}
	p := newTestProducer(t, c, ProducerConfig{Idempotent: true})
	for _, partition := range []int32{0, 1, 0, 1, 0, 1} {
		p.Produce(testCtx(t), Message{Topic: "t", Partition: part(partition), Value: []byte("v")})
	}
	seqs := func(partition int32) string {
		var out []string
		for _, pr := range c.producersSent(topicPartition{"t", partition}) {
			out = append(out, fmt.Sprintf("%d:%d", pr.ID, pr.BaseSequence))
		}
		return fmt.Sprint(out)
	}
	if got, want := seqs(0), "[100:0 100:1 101:0]"; got != want {
		t.Errorf("partición 0: %s; se esperaba %s", got, want)
	}
	if got, want := seqs(1), "[100:0 100:1 100:2]"; got != want {
		t.Errorf("partición 1: %s; se esperaba %s", got, want)
	}
}

// Contra una implementación sin identidades (perfil básico), la entrega falla
// con el estado UNIMPLEMENTED y no envía ningún lote.
func TestProducer_Idempotent_NoProducerIDs_DeliveryFailsWithoutSending(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0)
	c.noPIDs = true
	p := newTestProducer(t, c, ProducerConfig{Idempotent: true})
	r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("a")})
	if status.Code(errors.Unwrap(r.Err)) != codes.Unimplemented {
		t.Fatalf("err %v; se esperaba UNIMPLEMENTED", r.Err)
	}
	if n := c.attemptsTo(0); n != 0 {
		t.Fatalf("%d lotes enviados sin identidad", n)
	}
}

// La identidad de productor se pide también al siguiente nodo si el primero
// no contesta, con tiempo de sobra dentro del plazo.
func TestInitProducerID_FirstNodeNeverAnswers_AsksTheNext(t *testing.T) {
	fc := newFakeCluster(t, 1, false)
	c := newConns(nil)
	t.Cleanup(func() { c.close() })
	ids := newIdentities(newMetadataCache([]string{silentAddr(t), fc.nodes[0].addr}, c, time.Minute))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	if _, err := ids.initProducerID(ctx); err != nil {
		t.Fatalf("sin identidad tras %v: %v", time.Since(start), err)
	}
	if d := time.Since(start); d > 900*time.Millisecond {
		t.Fatalf("identidad a los %v: el nodo callado se quedó con casi todo el plazo", d)
	}
}
