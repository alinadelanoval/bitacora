package server

import (
	"testing"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

// epochCases es la regla de épocas para una líder en la época leaderEpoch:
// la misma, 0 o negativa se atienden; una anterior está cercada; una
// posterior es de otra líder.
var epochCases = []struct {
	name  string
	epoch int32
	want  pb.ErrorCode
}{
	{"la de la líder", leaderEpoch, pb.ErrorCode_ERROR_CODE_NONE},
	{"sin época (0)", 0, pb.ErrorCode_ERROR_CODE_NONE},
	{"sin época (-1)", -1, pb.ErrorCode_ERROR_CODE_NONE},
	{"anterior", leaderEpoch - 1, pb.ErrorCode_ERROR_CODE_FENCED_LEADER_EPOCH},
	{"posterior", leaderEpoch + 1, pb.ErrorCode_ERROR_CODE_NOT_LEADER},
}

func TestProduce_LeaderEpoch_FencedOrNotLeaderWithoutWriting(t *testing.T) {
	for _, acks := range []pb.Acks{pb.Acks_ACKS_NONE, pb.Acks_ACKS_LEADER, pb.Acks_ACKS_ALL} {
		l := openPartition(t)
		c := serve(t, catalog{l})
		written := int64(0)
		for _, tc := range epochCases {
			resp, err := c.Log.Produce(ctx(t), &pb.ProduceRequest{Topic: topic, Partition: new(int32),
				LeaderEpoch: tc.epoch, Acks: acks, TimeoutMs: 1000, RecordBatch: encode(t, tc.name)})
			if err != nil || resp.GetError() != tc.want {
				t.Errorf("%v, época %s: %v (canal: %v); se esperaba %v", acks, tc.name, resp.GetError(), err, tc.want)
			}
			if tc.want == pb.ErrorCode_ERROR_CODE_NONE {
				written++
			}
		}
		waitLEO(t, l, written)
	}
}

func TestFetch_LeaderEpoch_FencedOrNotLeaderWithoutRecords(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	produce(t, l, "a", "b")
	for _, tc := range epochCases {
		resp, err := c.Log.Fetch(ctx(t), &pb.FetchRequest{Topic: topic, Partition: new(int32),
			LeaderEpoch: tc.epoch, MaxBytes: 1 << 20})
		if err != nil || resp.GetError() != tc.want {
			t.Errorf("época %s: %v (canal: %v); se esperaba %v", tc.name, resp.GetError(), err, tc.want)
			continue
		}
		if ok := tc.want == pb.ErrorCode_ERROR_CODE_NONE; ok != (len(resp.GetRecordBatches()) > 0) {
			t.Errorf("época %s: %d bytes de lotes", tc.name, len(resp.GetRecordBatches()))
		}
	}
}

// El cliente mínimo no envía época: sigue funcionando contra una líder en
// cualquier época, como un cliente del contrato 1.0.
func TestClient_WithoutLeaderEpoch_NotChecked(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	if _, err := c.Produce(ctx(t), topic, 0, pb.Acks_ACKS_LEADER, 1000, records("a")); err != nil {
		t.Fatal(err)
	}
	if err := l.SetHighWatermark(l.LogEndOffset()); err != nil {
		t.Fatal(err)
	}
	recs, _, err := c.Fetch(ctx(t), topic, 0, 0, 1<<20, 0)
	if err != nil || len(recs) != 1 {
		t.Fatalf("%d registros, %v", len(recs), err)
	}
}

// waitLEO espera a que el log llegue a leo: con ACKS_NONE la escritura
// termina después de la respuesta. Comprueba además que no pase de ahí.
func waitLEO(t *testing.T, l storage.Log, leo int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for l.LogEndOffset() < leo && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // una escritura rechazada que se colara llegaría ya
	if got := l.LogEndOffset(); got != leo {
		t.Fatalf("LEO %d; se esperaba %d", got, leo)
	}
}
