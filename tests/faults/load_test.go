package faults

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	clustertest "github.com/alinadelanoval/bitacora/tests/cluster"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
)

// F16 en pequeño, en cinco procesos con un máximo de 20 escrituras en espera:
// con una seguidora pausada, las escrituras con ACKS_ALL de la líder esperan;
// de una ráfaga de 100, como mucho 20 quedan en espera y las demás reciben
// RESOURCE_EXHAUSTED en el acto. Ninguna rechazada aparece después al leer,
// y al continuar la seguidora la líder vuelve a confirmar.
func TestLoadProcesses_FollowerPaused_BurstAboveTheLimitRejectedAtOnce(t *testing.T) {
	const limit, burst = 20, 100
	c := startCluster(t, clustertest.Config{Clients: true, Args: []string{"--max-pending-writes", fmt.Sprint(limit)}})
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.Nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "carga", Topic: "carga", Partitions: 1, ReplicationFactor: 3})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	meta := resp.GetMetadata().GetPartitions()[0]
	leader := c.byID(meta.GetLeaderId())
	waitFor(t, "la líder confirma", func() bool { _, ok := tryProduceAll(ctx, t, leader, "carga", "previo"); return ok })
	var follower *node
	for _, id := range meta.GetReplicaIds() {
		if id != leader.ID {
			follower = c.byID(id)
			break
		}
	}
	if err := c.Stop(follower); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Cont(follower) })

	type result struct {
		value    string
		code     codes.Code
		errCode  bitacorav1.ErrorCode
		duration time.Duration
	}
	conn := bitacorav1.NewLogClient(public(t, leader))
	results := make([]result, burst)
	var wg sync.WaitGroup
	for i := range burst {
		wg.Add(1)
		go func() {
			defer wg.Done()
			value := fmt.Sprintf("r%03d", i)
			b, _ := record.Encode([]record.Record{{TimestampMs: time.Now().UnixMilli(), Value: []byte(value)}}, record.NoProducer)
			partition := int32(0)
			start := time.Now()
			resp, err := conn.Produce(ctx, &bitacorav1.ProduceRequest{Topic: "carga", Partition: &partition,
				Acks: bitacorav1.Acks_ACKS_ALL, TimeoutMs: 3000, RecordBatch: b})
			results[i] = result{value, grpcstatus.Code(err), resp.GetError(), time.Since(start)}
		}()
	}
	wg.Wait()
	rejected := map[string]bool{}
	admitted := 0
	for _, r := range results {
		switch {
		case r.code == codes.ResourceExhausted:
			rejected[r.value] = true
			if r.duration > time.Second {
				t.Errorf("%s rechazada a los %v; el rechazo debe ser inmediato", r.value, r.duration)
			}
		case r.code == codes.OK:
			admitted++
		default:
			t.Errorf("%s: estado %v", r.value, r.code)
		}
	}
	if admitted > limit || len(rejected) < burst-limit {
		t.Fatalf("%d admitidas y %d rechazadas; con un máximo de %d se esperaban como mucho %d admitidas",
			admitted, len(rejected), limit, limit)
	}
	if countIn(t, leader, "nodo sobrecargado: se rechazan escrituras") == 0 {
		t.Errorf("la líder no anotó la sobrecarga")
	}

	if err := c.Cont(follower); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "la líder vuelve a confirmar", func() bool { _, ok := tryProduceAll(ctx, t, leader, "carga", "después"); return ok })
	start := time.Now()
	if _, ok := tryProduceAll(ctx, t, leader, "carga", "normal"); !ok {
		t.Fatal("una escritura tras la sobrecarga no se confirmó")
	} else if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("una escritura tras la sobrecarga tardó %v", d)
	}
	for off, v := range readAll(t, leader, "carga") {
		if rejected[v] {
			t.Fatalf("el offset %d tiene %s, una escritura rechazada", off, v)
		}
	}
}
