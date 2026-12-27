package server

import (
	"testing"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// Un reintento de un lote con identidad responde DUPLICATE_SEQUENCE con el
// offset del original, con cualquier acks que espere respuesta; un hueco,
// OUT_OF_ORDER_SEQUENCE. Ninguno de los dos escribe.
func TestProduce_RetryAndGapWithProducerID_DuplicateWithOffsetAndOutOfOrder(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	write(t, l, "previo")
	zero := int32(0)
	send := func(seq int32, acks pb.Acks, values ...string) *pb.ProduceResponse {
		t.Helper()
		recs := make([]record.Record, len(values))
		for i, v := range values {
			recs[i] = record.Record{TimestampMs: 1, Value: []byte(v)}
		}
		b, err := record.Encode(recs, record.Producer{ID: 11, Epoch: 0, BaseSequence: seq})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := c.Log.Produce(ctx(t), &pb.ProduceRequest{Topic: topic, Partition: &zero, Acks: acks,
			TimeoutMs: 5000, RecordBatch: b})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	if r := send(0, pb.Acks_ACKS_ALL, "a", "b"); r.GetError() != pb.ErrorCode_ERROR_CODE_NONE || r.GetBaseOffset() != 1 {
		t.Fatalf("original: %v en %d", r.GetError(), r.GetBaseOffset())
	}
	for _, acks := range []pb.Acks{pb.Acks_ACKS_ALL, pb.Acks_ACKS_LEADER} {
		r := send(0, acks, "a", "b")
		if r.GetError() != pb.ErrorCode_ERROR_CODE_DUPLICATE_SEQUENCE || r.GetBaseOffset() != 1 {
			t.Errorf("reintento con %v: %v en %d; se esperaba DUPLICATE_SEQUENCE en 1", acks, r.GetError(), r.GetBaseOffset())
		}
	}
	if r := send(7, pb.Acks_ACKS_ALL, "c"); r.GetError() != pb.ErrorCode_ERROR_CODE_OUT_OF_ORDER_SEQUENCE {
		t.Errorf("hueco: %v; se esperaba OUT_OF_ORDER_SEQUENCE", r.GetError())
	}
	if leo := l.LogEndOffset(); leo != 3 {
		t.Fatalf("LEO %d; se esperaba 3", leo)
	}
}
