package replica

import (
	"context"
	"slices"
	"testing"
)

// Status da, por cada réplica local y en orden, su rol y época, sus
// posiciones y, en la líder, el ISR; con un tema, solo las de ese tema.
func TestLocalStatus_EachLocalReplica_RoleEpochPositionsAndLeaderISR(t *testing.T) {
	ml := cluster(t)
	l := newLocal(t, "n3", ml, t.TempDir())
	l.reconcile(context.Background(), ml.Current())
	leader, err := l.Get("pedidos", 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.Append(context.Background(), batch(t, "a", "b")); err != nil {
		t.Fatal(err)
	}

	// El orden no puede salir del mapa por casualidad: se pide varias veces.
	var got []ReplicaStatus
	for range 20 {
		got = l.Status()
		if len(got) != 3 || got[0].Partition != 0 || got[1].Partition != 1 || got[2].Partition != 2 {
			t.Fatalf("réplicas %+v; se esperaban pedidos-0, 1 y 2 en orden", got)
		}
	}
	p2 := got[2]
	if p2.Role != Leader || p2.Leader != "n3" || p2.LeaderEpoch != 1 || p2.LogEndOffset != 2 ||
		p2.LatestEpoch != 1 || p2.Stats.BatchesWritten != 1 || !slices.Equal(p2.ISR, []string{"n3", "n4", "n5"}) {
		t.Errorf("pedidos-2 = %+v; se esperaba la líder con LEO 2, época 1, un lote y ISR n3,n4,n5", p2)
	}
	if p0 := got[0]; p0.Role != Follower || p0.Leader != "n1" || p0.LogEndOffset != 0 || p0.LatestEpoch != -1 ||
		len(p0.ISR) != 0 {
		t.Errorf("pedidos-0 = %+v; se esperaba una seguidora vacía de n1, sin ISR", p0)
	}
	if n := len(l.Status("otro")); n != 0 {
		t.Errorf("%d réplicas de un tema que no existe", n)
	}
	if n := len(l.Status("pedidos")); n != 3 {
		t.Errorf("%d réplicas de pedidos; se esperaban 3", n)
	}
}
