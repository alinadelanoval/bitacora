package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/internal/replica"
	"github.com/alinadelanoval/bitacora/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// notLeader es un replica.Manager en el que este nodo tiene la partición
// pero otro es la líder.
type notLeader struct{}

func (notLeader) Get(t string, p int32) (*replica.Partition, error) {
	return nil, fmt.Errorf("%w: %s/%d", replica.ErrNotLeader, t, p)
}

// stuckLog es un log cuyo escritor no termina nunca una escritura: sirve
// para que venza timeout_ms.
type stuckLog struct{ storage.Log }

func (stuckLog) AppendAsLeader(ctx context.Context, _ []byte, _ int32) (int64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func records(values ...string) []record.Record {
	recs := make([]record.Record, len(values))
	for i, v := range values {
		recs[i] = record.Record{TimestampMs: 1, Value: []byte(v)}
	}
	return recs
}

// Criterio del issue: base_offset para lotes válidos.
func TestProduce_ValidBatches_ContiguousBaseOffsetsVisibleToFetch(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	var want []string
	for i, acks := range []pb.Acks{pb.Acks_ACKS_ALL, pb.Acks_ACKS_LEADER, pb.Acks_ACKS_ALL} {
		values := []string{fmt.Sprintf("%d-a", i), fmt.Sprintf("%d-b", i)}
		base, err := c.Produce(ctx(t), topic, 0, acks, 5000, records(values...))
		if err != nil || base != int64(len(want)) {
			t.Fatalf("lote %d (%v): base_offset %d err %v; se esperaba %d", i, acks, base, err, len(want))
		}
		for _, v := range values {
			want = append(want, fmt.Sprintf("%d:%s", len(want), v))
		}
	}
	// Sin seguidoras, confirmado al escribir: Fetch lo ve sin esperar.
	recs, hw, err := c.Fetch(ctx(t), topic, 0, 0, 1<<20, 0)
	if err != nil || hw != 6 || fmt.Sprint(values(recs)) != fmt.Sprint(want) {
		t.Fatalf("Fetch: %v hw %d err %v; se esperaba %v", values(recs), hw, err, want)
	}
	// Cada lote lleva la época de la líder que lo escribió.
	raw := fetchRaw(t, c, 0, 1<<20, 0)
	batches, _ := record.Split(raw.GetRecordBatches())
	for _, b := range batches {
		if h, _ := record.ParseHeader(b); h.PartitionLeaderEpoch != leaderEpoch {
			t.Fatalf("lote %d con época %d; se esperaba %d", h.BaseOffset, h.PartitionLeaderEpoch, leaderEpoch)
		}
	}
}

// Criterio del issue: CRC incorrecto, CORRUPT_MESSAGE; tema o partición
// inexistentes, UNKNOWN_TOPIC_OR_PARTITION. Los casos son los de la prueba
// del contrato (contracttest, comprobación 6), más los de acks.
func TestProduce_CorruptOrIncompleteRequests_RejectedWithoutWriting(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	good, _ := record.Encode(records("x"), record.NoProducer)
	damaged := append([]byte(nil), good...)
	damaged[len(damaged)-1] ^= 0xFF
	partial, _ := record.Encode(records("x"), record.Producer{ID: 7, Epoch: -1, BaseSequence: -1})
	zero, unknown := int32(0), int32(99)
	req := func(f func(*pb.ProduceRequest)) *pb.ProduceRequest {
		r := &pb.ProduceRequest{Topic: topic, Partition: &zero, Acks: pb.Acks_ACKS_ALL, TimeoutMs: 5000, RecordBatch: good}
		f(r)
		return r
	}
	cases := []struct {
		name string
		req  *pb.ProduceRequest
		want pb.ErrorCode
	}{
		{"CRC incorrecto", req(func(r *pb.ProduceRequest) { r.RecordBatch = damaged }), pb.ErrorCode_ERROR_CODE_CORRUPT_MESSAGE},
		{"CRC incorrecto con ACKS_NONE", req(func(r *pb.ProduceRequest) { r.RecordBatch, r.Acks = damaged, pb.Acks_ACKS_NONE }), pb.ErrorCode_ERROR_CODE_CORRUPT_MESSAGE},
		{"lote cortado", req(func(r *pb.ProduceRequest) { r.RecordBatch = good[:len(good)-1] }), pb.ErrorCode_ERROR_CODE_CORRUPT_MESSAGE},
		{"sin lote", req(func(r *pb.ProduceRequest) { r.RecordBatch = nil }), pb.ErrorCode_ERROR_CODE_CORRUPT_MESSAGE},
		{"identidad de productor parcial", req(func(r *pb.ProduceRequest) { r.RecordBatch = partial }), pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"sin partición", req(func(r *pb.ProduceRequest) { r.Partition = nil }), pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"acks sin especificar", req(func(r *pb.ProduceRequest) { r.Acks = pb.Acks_ACKS_UNSPECIFIED }), pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"acks fuera del enum", req(func(r *pb.ProduceRequest) { r.Acks = 99 }), pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"timeout_ms = 0", req(func(r *pb.ProduceRequest) { r.TimeoutMs = 0 }), pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"timeout_ms negativo", req(func(r *pb.ProduceRequest) { r.TimeoutMs = -1 }), pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"partición inexistente", req(func(r *pb.ProduceRequest) { r.Partition = &unknown }), pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION},
		{"tema inexistente", req(func(r *pb.ProduceRequest) { r.Topic = "nadie" }), pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION},
	}
	for _, tc := range cases {
		resp, err := c.Log.Produce(ctx(t), tc.req)
		if err != nil || resp.GetError() != tc.want {
			t.Errorf("%s: %v (canal: %v); se esperaba %v", tc.name, resp.GetError(), err, tc.want)
		}
	}
	time.Sleep(50 * time.Millisecond) // por si el lote con ACKS_NONE se hubiera colado
	if leo := l.LogEndOffset(); leo != 0 {
		t.Fatalf("LEO %d: se escribieron lotes rechazados", leo)
	}
}

// ACKS_NONE responde sin offset, pero el lote se escribe.
func TestProduce_AcksNone_ReturnsMinusOneAndTheBatchIsWritten(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	base, err := c.Produce(ctx(t), topic, 0, pb.Acks_ACKS_NONE, 5000, records("sin respuesta"))
	if err != nil || base != -1 {
		t.Fatalf("base_offset %d err %v; se esperaba -1", base, err)
	}
	timeout := time.After(5 * time.Second)
	for {
		advanced := l.HighWatermarkAdvanced()
		if l.HighWatermark() == 1 {
			break
		}
		select {
		case <-advanced:
		case <-timeout:
			t.Fatalf("el lote no llegó a escribirse: LEO %d HW %d", l.LogEndOffset(), l.HighWatermark())
		}
	}
	recs, _, err := c.Fetch(ctx(t), topic, 0, 0, 1<<20, 0)
	if err != nil || fmt.Sprint(values(recs)) != "[0:sin respuesta]" {
		t.Fatalf("Fetch: %v %v", values(recs), err)
	}
}

func TestProduce_NotLeader_ReturnsNotLeader(t *testing.T) {
	c := serve(t, notLeader{})
	resp, err := c.Log.Produce(ctx(t), &pb.ProduceRequest{Topic: topic, Partition: new(int32),
		Acks: pb.Acks_ACKS_ALL, TimeoutMs: 1000, RecordBatch: encode(t, "x")})
	if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_NOT_LEADER {
		t.Fatalf("%v (canal: %v)", resp.GetError(), err)
	}
}

// Si la escritura no termina en timeout_ms, REQUEST_TIMED_OUT: un error de
// dominio que el productor lee como resultado indeterminado. Si es el plazo
// del propio cliente el que vence antes, el cliente recibe DeadlineExceeded
// del canal, no un código del contrato.
func TestProduce_WriteNotDoneInTimeoutMs_RequestTimedOut(t *testing.T) {
	l := stuckLog{openPartition(t)}
	c := serve(t, catalog{l})
	start := time.Now()
	resp, err := c.Log.Produce(ctx(t), &pb.ProduceRequest{Topic: topic, Partition: new(int32),
		Acks: pb.Acks_ACKS_ALL, TimeoutMs: 200, RecordBatch: encode(t, "x")})
	if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT {
		t.Fatalf("%v (canal: %v)", resp.GetError(), err)
	}
	if d := time.Since(start); d < 200*time.Millisecond || d > 3*time.Second {
		t.Fatalf("respondió tras %v con timeout_ms = 200", d)
	}

	short, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err = c.Log.Produce(short, &pb.ProduceRequest{Topic: topic, Partition: new(int32),
		Acks: pb.Acks_ACKS_ALL, TimeoutMs: 10_000, RecordBatch: encode(t, "x")})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("con el plazo del cliente vencido: %v", err)
	}
}

// Las escrituras de varios productores a la vez reciben offsets distintos, y
// lo que cada uno lee confirma su propio offset.
func TestProduce_ConcurrentProducers_EachGetsItsOwnOffset(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	const producers, each = 6, 50
	type ack struct {
		base  int64
		value string
	}
	acks := make(chan ack, producers*each)
	errs := make(chan error, producers)
	for w := range producers {
		go func() {
			for i := range each {
				v := fmt.Sprintf("%d-%d", w, i)
				base, err := c.Produce(ctx(t), topic, 0, pb.Acks_ACKS_ALL, 5000, records(v))
				if err != nil {
					errs <- err
					return
				}
				acks <- ack{base, v}
			}
			errs <- nil
		}()
	}
	for range producers {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	close(acks)
	recs, _, err := c.Fetch(ctx(t), topic, 0, 0, 1<<24, 0)
	if err != nil || len(recs) != producers*each {
		t.Fatalf("%d registros, %v", len(recs), err)
	}
	for a := range acks {
		if got := string(recs[a.base].Value); got != a.value {
			t.Fatalf("offset %d: %q; el productor recibió ese offset para %q", a.base, got, a.value)
		}
	}
}

// only es un replica.Manager con una sola réplica líder.
type only struct{ p *replica.Partition }

func (o only) Get(string, int32) (*replica.Partition, error) { return o.p, nil }

// Lo que se responde con ACKS_ALL cuando no se puede confirmar distingue si
// se escribió: NOT_ENOUGH_REPLICAS es «sin efecto» y REQUEST_TIMED_OUT, «pudo
// tenerlo».
func TestProduce_AcksAllWithoutConfirmation_CodeTellsWhetherItWasWritten(t *testing.T) {
	for name, c := range map[string]struct {
		isr  []string
		acks pb.Acks
		want pb.ErrorCode
		leo  int64
	}{
		"ISR por debajo del mínimo": {[]string{"n1"}, pb.Acks_ACKS_ALL, pb.ErrorCode_ERROR_CODE_NOT_ENOUGH_REPLICAS, 0},
		"la seguidora no copia":     {[]string{"n1", "n2"}, pb.Acks_ACKS_ALL, pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT, 1},
		"ACKS_LEADER no espera":     {[]string{"n1"}, pb.Acks_ACKS_LEADER, pb.ErrorCode_ERROR_CODE_NONE, 1},
	} {
		l := openPartition(t)
		s := serve(t, only{replica.NewReplicatedLeader(l, replica.LeaderConfig{
			Node: "n1", Epoch: leaderEpoch, Replicas: []string{"n1", "n2"}, ISR: c.isr, MinISR: 2})})
		p := int32(0)
		resp, err := s.Log.Produce(ctx(t), &pb.ProduceRequest{Topic: topic, Partition: &p, Acks: c.acks,
			TimeoutMs: 50, RecordBatch: encode(t, "a")})
		if err != nil || resp.GetError() != c.want || l.LogEndOffset() != c.leo {
			t.Errorf("%s: %v, %v, LEO %d; se esperaba %v con LEO %d", name, resp.GetError(), err, l.LogEndOffset(), c.want, c.leo)
		}
	}
}
