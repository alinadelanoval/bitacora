package faults

import (
	"context"
	"syscall"
	"testing"
	"time"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// produceAll envía a n un lote de un registro y espera la confirmación de
// todas las réplicas sincronizadas durante timeout.
func produceAll(t *testing.T, n *node, topic, value string, timeout time.Duration) *bitacorav1.ProduceResponse {
	t.Helper()
	b, err := record.Encode([]record.Record{{TimestampMs: time.Now().UnixMilli(), Value: []byte(value)}}, record.NoProducer)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout+5*time.Second)
	defer cancel()
	partition := int32(0)
	resp, err := bitacorav1.NewLogClient(public(t, n)).Produce(ctx, &bitacorav1.ProduceRequest{
		Topic: topic, Partition: &partition, Acks: bitacorav1.Acks_ACKS_ALL,
		TimeoutMs: int32(timeout.Milliseconds()), RecordBatch: b,
	})
	if err != nil {
		t.Fatalf("Produce en %s: %v", n.id, err)
	}
	return resp
}

// visible devuelve el high watermark que n da a los consumidores y cuántos
// registros entrega desde el principio.
func visible(t *testing.T, n *node, topic string) (hw int64, count int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	partition := int32(0)
	resp, err := bitacorav1.NewLogClient(public(t, n)).Fetch(ctx, &bitacorav1.FetchRequest{
		Topic: topic, Partition: &partition, MaxBytes: 1 << 20,
	})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("Fetch en %s: %v, %v", n.id, resp, err)
	}
	batches, err := record.Split(resp.GetRecordBatches())
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range batches {
		h, err := record.ParseHeader(b)
		if err != nil {
			t.Fatal(err)
		}
		count += int(h.LastOffsetDelta) + 1
	}
	return resp.GetHighWatermark(), count
}

// F3: una seguidora del ISR se congela. Nada nuevo queda confirmado ni es
// visible, y al volver se confirma todo lo escrito.
func TestISRProcesses_FollowerStopped_NothingConfirmedUntilItCopies(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "r-isr", Topic: "pedidos", Partitions: 1, ReplicationFactor: 3,
	})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	ids := resp.GetMetadata().GetPartitions()[0].GetReplicaIds()
	leader, slow := c.byID(ids[0]), c.byID(ids[2])

	waitFor(t, "la líder confirma con las tres réplicas", func() bool {
		return produceAll(t, leader, "pedidos", "a", 3*time.Second).GetError() == bitacorav1.ErrorCode_ERROR_CODE_NONE
	})
	before, _ := visible(t, leader, "pedidos")

	if err := slow.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	// Una petición que la seguidora dejó en camino aún puede confirmar un
	// lote; el siguiente ya no.
	produceAll(t, leader, "pedidos", "b", 500*time.Millisecond)
	frozen, _ := visible(t, leader, "pedidos")
	if r := produceAll(t, leader, "pedidos", "c", time.Second); r.GetError() != bitacorav1.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT {
		t.Fatalf("ACKS_ALL con una réplica del ISR congelada: %v; se esperaba REQUEST_TIMED_OUT", r)
	}
	if r := produce(t, leader, "pedidos", 0, "d"); r.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("ACKS_LEADER: %v", r)
	}
	hw, count := visible(t, leader, "pedidos")
	if hw != frozen || int64(count) != hw {
		t.Fatalf("con la seguidora congelada, HW %d y %d registros visibles; se esperaba %d", hw, count, frozen)
	}

	if err := slow.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	waitFor(t, "se confirma todo al volver la seguidora", func() bool {
		hw, count := visible(t, leader, "pedidos")
		return hw == before+3 && int64(count) == hw
	})
	t.Logf("todo confirmado %v después de reanudar la seguidora", time.Since(start))
}
