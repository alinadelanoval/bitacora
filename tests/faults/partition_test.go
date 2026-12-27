package faults

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	clustertest "github.com/alinadelanoval/bitacora/tests/cluster"
)

// F5 y F7: la líder de una partición queda con otro nodo, separada de los
// otros tres, y hay clientes a los dos lados. En la minoría no se confirma
// nada; la mayoría elige otra líder y sigue. Al sanar hay una sola historia,
// con todo lo confirmado, y la antigua líder no recupera el liderazgo.
func TestPartitionProcesses_LeaderInMinority_OnlyTheMajorityConfirms(t *testing.T) {
	c := startCluster(t, clustertest.Config{Clients: true, Network: true})
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	const topic = "pedidos"
	resp, err := bitacorav1.NewAdminClient(public(t, c.Nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "r-f5", Topic: topic, Partitions: 1, ReplicationFactor: 3,
	})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	replicas := resp.GetMetadata().GetPartitions()[0].GetReplicaIds()
	old := c.byID(replicas[0])

	confirmed := map[int64]string{}
	next := 0
	write := func(n *node) bool {
		v := fmt.Sprintf("%s-%d", n.ID, next)
		next++
		base, ok := tryProduceAll(ctx, t, n, topic, v)
		if ok {
			if prev, dup := confirmed[base]; dup {
				t.Fatalf("offset %d confirmado dos veces: %q y %q", base, prev, v)
			}
			confirmed[base] = v
		}
		return ok
	}
	waitFor(t, "la líder confirma", func() bool { return write(old) })
	for range 20 {
		write(old)
	}

	// La minoría son la líder y un nodo que no es réplica: a la mayoría le
	// quedan dos réplicas del ISR, las que hacen falta para confirmar.
	minority, majority := []string{old.ID}, []string{}
	for _, n := range c.Nodes {
		switch {
		case n == old:
		case len(minority) < 2 && !slices.Contains(replicas, n.ID):
			minority = append(minority, n.ID)
		default:
			majority = append(majority, n.ID)
		}
	}
	cut := time.Now()
	c.Net.Partition(minority, majority)

	// Una copia que ya había llegado puede confirmar una escritura; desde
	// entonces, ninguna más.
	write(old)
	var leader *node
	for leader == nil && time.Since(cut) < waitLong {
		if write(old) {
			t.Fatalf("%s confirmó una escritura en minoría, %v después del corte", old.ID, time.Since(cut))
		}
		for _, id := range majority {
			if l := partitionMeta(t, c.byID(id), topic, 0).GetLeaderId(); l != "" && l != old.ID && write(c.byID(l)) {
				leader = c.byID(l)
				break
			}
		}
	}
	if leader == nil {
		t.Fatalf("la mayoría %v no volvió a confirmar en %v", majority, waitLong)
	}
	t.Logf("la mayoría confirma %v después del corte", time.Since(cut).Round(10*time.Millisecond))
	for range 10 {
		if write(old) {
			t.Fatalf("%s confirmó una escritura en minoría con %s ya de líder", old.ID, leader.ID)
		}
		write(leader)
	}

	healed := time.Now()
	c.Net.Heal()
	waitFor(t, "los cinco nodos ven la misma líder", func() bool {
		for _, n := range c.Nodes {
			if partitionMeta(t, n, topic, 0).GetLeaderId() != leader.ID {
				return false
			}
		}
		return true
	})
	t.Logf("los cinco ven a la misma líder %v después de sanar", time.Since(healed).Round(10*time.Millisecond))
	waitFor(t, "se confirma después de sanar", func() bool { return write(leader) })
	got := readAll(t, leader, topic)
	for off, v := range confirmed {
		if got[off] != v {
			t.Errorf("offset %d: hay %q y se confirmó %q", off, got[off], v)
		}
	}
	t.Logf("%d lotes confirmados, todos en su offset", len(confirmed))

	// La antigua líder borra lo que escribió sola y copia lo de la nueva: las
	// tres réplicas acaban con el mismo contenido.
	var nodes []*node
	for _, id := range replicas {
		nodes = append(nodes, c.byID(id))
	}
	waitIdentical(t, leader, nodes, "la antigua líder tiene el mismo log que la nueva")
	wantTruncated(t, old)
}
