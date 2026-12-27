package contracttest

import (
	"testing"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// initProducer pide una identidad de productor con requestID.
func (e *env) initProducer(requestID string) *pb.InitProducerIdResponse {
	e.t.Helper()
	resp, err := e.c.Admin.InitProducerId(e.ctx(), &pb.InitProducerIdRequest{RequestId: requestID})
	if err != nil || resp.GetError() != errNone {
		e.t.Fatalf("InitProducerId: %v %v", err, resp.GetError())
	}
	return resp
}

// InitProducerId en el perfil completo: una identidad válida, distinta para
// cada request_id y la misma al repetirlo (contrato, «Operaciones»).
func TestInitProducerID_CompleteProfile_UniquePerRequestAndRepeatable(t *testing.T) {
	e := connect(t)
	e.requireComplete()
	req := name("req")
	first := e.initProducer(req)
	if first.GetProducerId() < 0 || first.GetProducerEpoch() < 0 {
		t.Fatalf("identidad no válida: %d/%d", first.GetProducerId(), first.GetProducerEpoch())
	}
	again := e.initProducer(req)
	if again.GetProducerId() != first.GetProducerId() || again.GetProducerEpoch() != first.GetProducerEpoch() {
		t.Errorf("el mismo request_id dio %d/%d y luego %d/%d", first.GetProducerId(), first.GetProducerEpoch(),
			again.GetProducerId(), again.GetProducerEpoch())
	}
	if other := e.initProducer(name("req")); other.GetProducerId() == first.GetProducerId() {
		t.Errorf("dos request_id distintos dieron la misma identidad %d", other.GetProducerId())
	}
}

// Comprobación 7 (completo): un lote con identidad de productor que se
// reenvía porque su respuesta se perdió no se escribe otra vez; la respuesta
// es DUPLICATE_SEQUENCE con el offset del original. Una secuencia con hueco
// se rechaza sin escribir (contrato, «Identidad de productor»).
func TestProduce_RetriedBatchWithProducerID_WrittenOnce(t *testing.T) {
	e := connect(t)
	e.requireComplete()
	topic := e.topic(1, 3)
	id := e.initProducer(name("req"))
	producer := func(seq int32) record.Producer {
		return record.Producer{ID: id.GetProducerId(), Epoch: int16(id.GetProducerEpoch()), BaseSequence: seq}
	}
	zero := int32(0)
	produce := func(what string, seq int32, values ...string) *pb.ProduceResponse {
		t.Helper()
		recs := make([]record.Record, len(values))
		for i, v := range values {
			recs[i] = record.Record{TimestampMs: 1, Value: []byte(v)}
		}
		batch, err := record.Encode(recs, producer(seq))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := e.on(topic, 0).Log.Produce(e.ctx(), &pb.ProduceRequest{Topic: topic, Partition: &zero,
			Acks: pb.Acks_ACKS_ALL, TimeoutMs: 10_000, RecordBatch: batch})
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		return resp
	}
	expect := func(what string, resp *pb.ProduceResponse, code pb.ErrorCode, base int64) {
		t.Helper()
		if resp.GetError() != code || (base >= 0 && resp.GetBaseOffset() != base) {
			t.Errorf("%s: %v en %d; se esperaba %v en %d", what, resp.GetError(), resp.GetBaseOffset(), code, base)
		}
	}

	first := produce("primer lote", 0, "a", "b")
	expect("primer lote", first, errNone, 0)
	expect("reintento del primer lote", produce("reintento", 0, "a", "b"), pb.ErrorCode_ERROR_CODE_DUPLICATE_SEQUENCE, 0)
	expect("segundo lote", produce("segundo lote", 2, "c"), errNone, 2)
	expect("reintento tardío del primer lote", produce("reintento tardío", 0, "a", "b"),
		pb.ErrorCode_ERROR_CODE_DUPLICATE_SEQUENCE, 0)
	expect("reintento del segundo lote", produce("reintento", 2, "c"), pb.ErrorCode_ERROR_CODE_DUPLICATE_SEQUENCE, 2)
	expect("hueco en la secuencia", produce("hueco", 5, "x"), pb.ErrorCode_ERROR_CODE_OUT_OF_ORDER_SEQUENCE, -1)
	expect("lote que solapa", produce("solape", 1, "x", "y"), pb.ErrorCode_ERROR_CODE_OUT_OF_ORDER_SEQUENCE, -1)
	expect("tercer lote", produce("tercer lote", 3, "d"), errNone, 3)

	got := e.readAll(topic, 0, 0)
	var values []string
	for _, r := range got {
		values = append(values, string(r.Value))
	}
	if want := []string{"a", "b", "c", "d"}; len(values) != len(want) || values[0] != "a" || values[1] != "b" ||
		values[2] != "c" || values[3] != "d" {
		t.Fatalf("la partición tiene %v; se esperaba %v", values, want)
	}
}
