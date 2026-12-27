package faults

import (
	"context"
	"slices"
	"testing"
	"time"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/replica"
	clustertest "github.com/alinadelanoval/bitacora/tests/cluster"
)

// isrLag es replica.lag.time.max en esta prueba: bastante menor que la
// sesión de 6 s, para que la seguidora pausada salga del ISR por ir rezagada
// y no porque el controlador la cerque.
const isrLag = 1500 * time.Millisecond

// F3, pasado replica.lag.time.max: una seguidora se para (SIGSTOP) sin morir. Las escrituras con ACKS_ALL
// se detienen hasta que la líder pide sacarla del ISR, antes de que el
// controlador la cerque, y después siguen con dos réplicas. Al continuar
// (SIGCONT), se pone al día y la líder la readmite; la líder y su época no
// cambian en ningún momento.
// followerMaxWait es lo que una seguidora al día espera en cada ReplicaFetch
// si no hay nada nuevo.
const followerMaxWait = replica.FetchMaxWait

func TestISRProcesses_FollowerPaused_LeavesTheISRAndReturns(t *testing.T) {
	c := startCluster(t, clustertest.Config{Clients: true, Args: []string{"--replica-lag-time-max", isrLag.String()}})
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.Nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "r-f3", Topic: "pedidos", Partitions: 1, ReplicationFactor: 3,
	})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	ids := resp.GetMetadata().GetPartitions()[0].GetReplicaIds()
	leader, follower := c.byID(ids[0]), c.byID(ids[1])
	waitFor(t, "la líder confirma", func() bool {
		_, ok := tryProduceAll(ctx, t, leader, "pedidos", "a")
		return ok
	})
	before := partitionMeta(t, leader, "pedidos", 0)

	paused := time.Now()
	if err := c.Stop(follower); err != nil {
		t.Fatal(err)
	}
	resumed := false
	t.Cleanup(func() {
		if !resumed {
			c.Cont(follower)
		}
	})
	waitFor(t, "se vuelve a confirmar sin la seguidora pausada", func() bool {
		_, ok := tryProduceAll(ctx, t, leader, "pedidos", "b")
		return ok
	})
	out := time.Since(paused)
	m := partitionMeta(t, leader, "pedidos", 0)
	switch {
	case slices.Contains(m.GetIsrIds(), follower.ID) || len(m.GetIsrIds()) != 2:
		t.Fatalf("ISR %v; se esperaba sin %s", m.GetIsrIds(), follower.ID)
	case m.GetLeaderId() != leader.ID || m.GetLeaderEpoch() != before.GetLeaderEpoch():
		t.Fatalf("metadatos %v; la líder y su época no debían cambiar", m)
	case out < isrLag-followerMaxWait:
		// El plazo cuenta desde la última vez que la seguidora estuvo al día,
		// que puede ser hasta una espera de ReplicaFetch antes de pausarla.
		t.Fatalf("salió del ISR a los %v, antes de replica.lag.time.max (%v) menos una espera de copia", out, isrLag)
	case out > 5*time.Second:
		t.Fatalf("se volvió a confirmar a los %v: lo explica el cercado, no el retraso", out)
	}
	if !logged(t, leader, "cambio de ISR pedido") {
		t.Fatal("la líder no registró su petición de cambio de ISR")
	}

	if err := c.Cont(follower); err != nil {
		t.Fatal(err)
	}
	resumed = true
	cont := time.Now()
	waitFor(t, follower.ID+" vuelve al ISR", func() bool {
		return slices.Contains(partitionMeta(t, leader, "pedidos", 0).GetIsrIds(), follower.ID)
	})
	back := time.Since(cont)
	m = partitionMeta(t, leader, "pedidos", 0)
	if m.GetLeaderId() != leader.ID || m.GetLeaderEpoch() != before.GetLeaderEpoch() || len(m.GetIsrIds()) != 3 {
		t.Fatalf("metadatos %v tras volver", m)
	}
	if _, ok := tryProduceAll(ctx, t, leader, "pedidos", "c"); !ok {
		t.Fatal("no se confirma con las tres réplicas")
	}
	t.Logf("fuera del ISR a los %v de pausarla; dentro otra vez a los %v de continuar", out, back)
}
