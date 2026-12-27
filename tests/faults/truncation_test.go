package faults

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// wantTruncated comprueba que n borró registros de una réplica: sin eso, una
// prueba que solo compara los logs finales pasaría aunque no hubiera nada que
// borrar.
func wantTruncated(t *testing.T, n *node) {
	t.Helper()
	log, err := os.ReadFile(n.Log())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(log, []byte(`"msg":"log truncado"`)) {
		t.Errorf("%s no truncó nada", n.ID)
	}
}

// F2: la líder escribe lotes que nadie copia, muere y se reinicia cuando ya
// hay otra. Al volver los borra, conserva todo lo confirmado y acaba con el
// mismo log que la líder nueva.
func TestTruncationProcesses_LeaderRestartedWithUncopiedBatches_SameLogAsTheNewLeader(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	// La líder no debe ser el controlador: su caída cambiaría las dos cosas.
	var replicas []*node
	topic := ""
	for i := 0; topic == ""; i++ {
		name := fmt.Sprintf("t%d", i)
		resp, err := bitacorav1.NewAdminClient(public(t, c.Nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
			RequestId: name, Topic: name, Partitions: 1, ReplicationFactor: 3,
		})
		if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
			t.Fatalf("CreateTopic: %v, %v", resp, err)
		}
		if ids := resp.GetMetadata().GetPartitions()[0].GetReplicaIds(); ids[0] != ctrl.ID {
			topic = name
			for _, id := range ids {
				replicas = append(replicas, c.byID(id))
			}
		}
	}
	old, followers := replicas[0], replicas[1:]
	confirmed := map[int64]string{}
	write := func(n *node, v string) bool {
		base, ok := tryProduceAll(ctx, t, n, topic, v)
		if ok {
			confirmed[base] = v
		}
		return ok
	}
	waitFor(t, "la líder confirma", func() bool { return write(old, "a") })
	for i := range 10 {
		write(old, fmt.Sprintf("b%d", i))
	}

	// Con las seguidoras congeladas, lo que se escribe se queda en la líder. Se
	// reanudan en cuanto muere, antes de que venzan sus sesiones. Una copia que
	// ya estaba en camino puede llevarse los primeros lotes, no los últimos.
	for _, f := range followers {
		if err := c.Stop(f); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 10 {
		if r := produce(t, old, topic, 0, fmt.Sprintf("solo-%d", i)); r.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
			t.Fatalf("Produce con ACKS_LEADER: %v", r)
		}
	}
	alone := partitionBytes(t, old, topic+"-0")
	c.Kill(old)
	for _, f := range followers {
		if err := c.Cont(f); err != nil {
			t.Fatal(err)
		}
	}

	var leader *node
	waitFor(t, "otra réplica confirma", func() bool {
		id := partitionMeta(t, followers[0], topic, 0).GetLeaderId()
		if id == "" || id == old.ID || !write(c.byID(id), "c") {
			return false
		}
		leader = c.byID(id)
		return true
	})
	for i := range 10 {
		write(leader, fmt.Sprintf("d%d", i))
	}
	if err := c.Restart(old); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "la antigua líder tiene el mismo log que la nueva", func() bool {
		want := partitionBytes(t, leader, topic+"-0")
		return bytes.Equal(partitionBytes(t, old, topic+"-0"), want)
	})
	wantTruncated(t, old)
	if bytes.HasPrefix(partitionBytes(t, old, topic+"-0"), alone) {
		t.Error("la antigua líder conserva los lotes que nadie copió")
	}
	got := readAll(t, leader, topic)
	for off, v := range confirmed {
		if got[off] != v {
			t.Errorf("offset %d: hay %q y se confirmó %q", off, got[off], v)
		}
	}
	t.Logf("%d lotes confirmados, todos en su offset", len(confirmed))
}
