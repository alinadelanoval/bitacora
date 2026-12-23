package controller

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
)

// imageWith devuelve una imagen con n1…n4, los de fenced cercados.
func imageWith(t *testing.T, fenced ...string) *metadata.Image {
	t.Helper()
	f := metadata.NewFSM()
	index := uint64(0)
	apply := func(c metadata.Command) {
		b, err := metadata.Encode(c)
		if err != nil {
			t.Fatal(err)
		}
		index++
		if res := f.Apply(raft.CommittedEntry{Index: index, Term: 1, Command: b}); res != nil {
			t.Fatalf("Apply(%#v): %v", c, res)
		}
	}
	for _, n := range []string{"n1", "n2", "n3", "n4"} {
		apply(metadata.RegisterBroker{Node: n, Addr: "a-" + n, Incarnation: "i-" + n})
		if !slices.Contains(fenced, n) {
			apply(metadata.UnfenceBroker{Node: n, Epoch: index})
		}
	}
	return f.Current()
}

func TestRepairPartition_Cases(t *testing.T) {
	part := func(leader string, isr ...string) metadata.Partition {
		return metadata.Partition{Index: 0, Replicas: []string{"n1", "n2", "n3"}, ISR: isr,
			Leader: leader, LeaderEpoch: 4, PartitionEpoch: 7}
	}
	change := func(leader string, isr ...string) metadata.Command {
		return metadata.LeaderChange{Topic: "t", Leader: leader, ISR: isr, LeaderEpoch: 4}
	}
	for _, tt := range []struct {
		name   string
		fenced []string
		p      metadata.Partition
		want   metadata.Command
	}{
		{"todos disponibles", nil, part("n1", "n1", "n2", "n3"), nil},
		{"cercado fuera de la partición", []string{"n4"}, part("n1", "n1", "n2", "n3"), nil},
		{"cercada una seguidora", []string{"n3"}, part("n1", "n1", "n2", "n3"),
			metadata.ISRChange{Topic: "t", ISR: []string{"n1", "n2"}, LeaderEpoch: 4, PartitionEpoch: 7}},
		{"cercada una réplica que ya no está en el ISR", []string{"n3"}, part("n1", "n1", "n2"), nil},
		{"cercado el líder", []string{"n1"}, part("n1", "n1", "n2", "n3"), change("n2", "n2", "n3")},
		{"cercado el líder; n2 fuera del ISR", []string{"n1"}, part("n1", "n1", "n3"), change("n3", "n3")},
		{"cercados el líder y n2", []string{"n1", "n2"}, part("n1", "n1", "n2", "n3"), change("n3", "n3")},
		{"cercado todo el ISR; n3, disponible, no puede", []string{"n1", "n2"}, part("n1", "n1", "n2"), change("", "n1", "n2")},
		{"sin líder y sin nadie que vuelva", []string{"n1", "n2"}, part("", "n1", "n2"), nil},
		{"sin líder y vuelve n2", []string{"n1"}, part("", "n1", "n2"), change("n2", "n2")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := repairPartition(imageWith(t, tt.fenced...), "t", tt.p); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("%#v; se esperaba %#v", got, tt.want)
			}
		})
	}
}

// beat envía heartbeats de los nodos hasta que termina la prueba o se llama a
// la función devuelta.
func beat(t *testing.T, g *group, nodes ...string) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			for _, m := range g.members {
				for _, n := range nodes {
					if b, ok := m.log.Current().Broker(n); ok && m.log.IsController() {
						m.c.Heartbeat(ctx, n, b.Epoch, b.Epoch)
					}
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func partition0(m *member) metadata.Partition {
	tp, ok := m.log.Current().Topic("pedidos")
	if !ok {
		return metadata.Partition{}
	}
	return tp.Partitions[0]
}

func TestControllerRun_LeaderStopsHeartbeats_NextInISRLeadsAndOldOneDoesNotReturn(t *testing.T) {
	cfg := testConfig()
	cfg.SessionTimeout = time.Second
	g := startGroup(t, 3, cfg)
	c := g.controller(t)
	others := []string{"n2", "n3", "n4"}
	makeAvailable(t, c, append([]string{"n1"}, others...)...)
	beat(t, g, others...)
	stopN1 := beat(t, g, "n1")
	if _, _, err := c.c.CreateTopic(t.Context(), "r1", "pedidos", 1, 3); err != nil {
		t.Fatal(err)
	}
	stopN1()

	eventually(t, "otra líder", func() bool { return partition0(c).Leader == "n2" })
	if p := partition0(c); p.LeaderEpoch != 1 || !slices.Equal(p.ISR, []string{"n2", "n3"}) {
		t.Fatalf("p0 = %+v; se esperaba epoch 1 e ISR [n2 n3]", p)
	}
	// n1 vuelve: queda disponible, pero n2 sigue siendo la líder.
	beat(t, g, "n1")
	eventually(t, "n1 disponible", func() bool { return !broker(t, c, "n1").Fenced })
	time.Sleep(10 * cfg.CheckInterval)
	if p := partition0(c); p.Leader != "n2" || p.LeaderEpoch != 1 || slices.Contains(p.ISR, "n1") {
		t.Fatalf("p0 = %+v; se esperaba que n1 no recuperase nada por volver", p)
	}
}

// El controlador anterior cercó a n1 y cayó antes de cambiar el líder: el
// nuevo termina el cambio, porque decide con la imagen.
func TestControllerRun_FencedLeaderLeftByAnotherController_Repaired(t *testing.T) {
	_, c := withPedidos(t)
	b := broker(t, c, "n1")
	if err := c.log.Propose(t.Context(), metadata.FenceBroker{Node: "n1", Epoch: b.Epoch}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "p0 pasa a n2", func() bool { return partition0(c).Leader == "n2" })
	if p := partition0(c); p.LeaderEpoch != 1 || !slices.Equal(p.ISR, []string{"n2", "n3"}) {
		t.Fatalf("p0 = %+v", p)
	}
}
