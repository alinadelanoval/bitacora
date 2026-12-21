package faults

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// partitionBytes devuelve el contenido de los segmentos de topic-partition en
// el disco de n, en orden. Los segmentos solo crecen, así que leerlos mientras
// el nodo escribe da un prefijo de lo escrito.
func partitionBytes(t *testing.T, n *node, dir string) []byte {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(n.dir, "partitions", dir, "*.log"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(names)
	var all []byte
	for _, name := range names {
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, b...)
	}
	return all
}

// epochs devuelve la época de líder de cada lote de data.
func epochs(t *testing.T, data []byte) []int32 {
	t.Helper()
	batches, err := record.Split(data)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]int32, len(batches))
	for i, b := range batches {
		h, err := record.ParseHeader(b)
		if err != nil {
			t.Fatal(err)
		}
		out[i] = h.PartitionLeaderEpoch
	}
	return out
}

// waitIdentical espera a que las tres réplicas tengan los mismos bytes que la
// líder y devuelve ese contenido.
func waitIdentical(t *testing.T, leader *node, replicas []*node, what string) []byte {
	t.Helper()
	var want []byte
	waitFor(t, what, func() bool {
		want = partitionBytes(t, leader, "pedidos-0")
		for _, r := range replicas {
			if !bytes.Equal(partitionBytes(t, r, "pedidos-0"), want) {
				return false
			}
		}
		return true
	})
	return want
}

func TestReplicationProcesses_FollowersCatchUp_IdenticalLogsKeepEpochsAcrossLeaderChange(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "r-copia", Topic: "pedidos", Partitions: 1, ReplicationFactor: 3,
	})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	p := resp.GetMetadata().GetPartitions()[0]
	var replicas []*node
	for _, id := range p.GetReplicaIds() {
		replicas = append(replicas, c.byID(id))
	}
	first, second := replicas[0], replicas[1]

	// Época 0: seis lotes en la primera líder.
	waitFor(t, "la líder abre su réplica", func() bool {
		return produce(t, first, "pedidos", 0, "e0-0").GetError() == bitacorav1.ErrorCode_ERROR_CODE_NONE
	})
	for _, v := range []string{"e0-1", "e0-2", "e0-3", "e0-4", "e0-5"} {
		if r := produce(t, first, "pedidos", 0, v); r.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
			t.Fatalf("Produce %s: %v", v, r)
		}
	}
	start := time.Now()
	waitIdentical(t, first, replicas, "las seguidoras copian los seis lotes")
	t.Logf("las dos seguidoras tenían los seis lotes %v después del último Produce", time.Since(start))

	// Época 1: la segunda réplica pasa a líder y escribe tres lotes más.
	er, err := controllerv1.NewControllerClient(ctrl.conn).ElectLeader(ctx, &controllerv1.ElectLeaderRequest{
		Topic: "pedidos", Partition: 0, LeaderId: second.id,
	})
	if err != nil || er.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("ElectLeader: %v, %v", er, err)
	}
	waitFor(t, "la líder nueva acepta escrituras", func() bool {
		return produce(t, second, "pedidos", 0, "e1-0").GetError() == bitacorav1.ErrorCode_ERROR_CODE_NONE
	})
	for _, v := range []string{"e1-1", "e1-2"} {
		if r := produce(t, second, "pedidos", 0, v); r.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
			t.Fatalf("Produce %s: %v", v, r)
		}
	}
	data := waitIdentical(t, second, replicas, "las tres réplicas tienen los nueve lotes")

	got := epochs(t, data)
	want := []int32{0, 0, 0, 0, 0, 0, 1, 1, 1}
	if len(got) != len(want) {
		t.Fatalf("hay %d lotes; se esperaban %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("épocas de los lotes %v; se esperaba %v", got, want)
		}
	}
}
