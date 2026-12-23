package faults

import (
	"context"
	"fmt"
	"testing"
	"time"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// tryProduceAll envía a n un lote con ACKS_ALL y devuelve su offset, y true
// solo si n respondió que está confirmado.
func tryProduceAll(ctx context.Context, t *testing.T, n *node, topic, value string) (int64, bool) {
	t.Helper()
	b, err := record.Encode([]record.Record{{TimestampMs: time.Now().UnixMilli(), Value: []byte(value)}}, record.NoProducer)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	partition := int32(0)
	resp, err := bitacorav1.NewLogClient(public(t, n)).Produce(ctx, &bitacorav1.ProduceRequest{
		Topic: topic, Partition: &partition, Acks: bitacorav1.Acks_ACKS_ALL, TimeoutMs: 500, RecordBatch: b,
	})
	return resp.GetBaseOffset(), err == nil && resp.GetError() == bitacorav1.ErrorCode_ERROR_CODE_NONE
}

// readAll devuelve el valor de cada offset visible en n.
func readAll(t *testing.T, n *node, topic string) map[int64]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	partition := int32(0)
	resp, err := bitacorav1.NewLogClient(public(t, n)).Fetch(ctx, &bitacorav1.FetchRequest{
		Topic: topic, Partition: &partition, MaxBytes: 16 << 20,
	})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("Fetch en %s: %v, %v", n.id, resp.GetError(), err)
	}
	batches, err := record.Split(resp.GetRecordBatches())
	if err != nil {
		t.Fatal(err)
	}
	out := map[int64]string{}
	for _, b := range batches {
		_, recs, err := record.Decode(b)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range recs {
			out[r.Offset] = string(r.Value)
		}
	}
	return out
}

// F15: muere la líder de una partición mientras se escribe con ACKS_ALL.
// Otra réplica del ISR la sustituye sola y todo lo confirmado sigue en su
// offset. En el segundo caso, la líder es también el controlador.
func TestFailoverProcesses_LeaderKilledWhileProducing_NothingConfirmedIsLost(t *testing.T) {
	for _, tt := range []struct {
		name       string
		controller bool
	}{{"líder de partición", false}, {"líder de partición y controlador", true}} {
		t.Run(tt.name, func(t *testing.T) {
			c := newClusterWith(t, true)
			ctrl := c.controllerNode(nil)
			waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
			// Con cinco particiones hay una con cada nodo como líder; se usa la
			// partición 0 del tema cuya líder interesa.
			topic, victim := "", (*node)(nil)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			for i := 0; topic == ""; i++ {
				name := fmt.Sprintf("t%d", i)
				resp, err := bitacorav1.NewAdminClient(public(t, c.nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
					RequestId: name, Topic: name, Partitions: 1, ReplicationFactor: 3,
				})
				if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
					t.Fatalf("CreateTopic: %v, %v", resp, err)
				}
				leader := c.byID(resp.GetMetadata().GetPartitions()[0].GetLeaderId())
				if (leader == ctrl) == tt.controller {
					topic, victim = name, leader
				}
			}

			confirmed := map[int64]string{}
			next := 0
			write := func(n *node) bool {
				v := fmt.Sprintf("v%d", next)
				next++
				base, ok := tryProduceAll(ctx, t, n, topic, v)
				if ok {
					if old, dup := confirmed[base]; dup {
						t.Fatalf("offset %d confirmado dos veces: %q y %q", base, old, v)
					}
					confirmed[base] = v
				}
				return ok
			}
			waitFor(t, "la líder confirma", func() bool { return write(victim) })
			for range 50 {
				write(victim)
			}
			before := len(confirmed)
			killed := time.Now()
			c.kill(victim)

			var alive []*node
			for _, n := range c.nodes {
				if n != victim {
					alive = append(alive, n)
				}
			}
			var leader *node
			for leader == nil && time.Since(killed) < 20*time.Second {
				for _, n := range alive {
					m := partitionMeta(t, n, topic, 0)
					if id := m.GetLeaderId(); id != "" && id != victim.id && write(c.byID(id)) {
						leader = c.byID(id)
						break
					}
				}
			}
			if leader == nil {
				t.Fatal("ninguna réplica confirmó escrituras en 20 s")
			}
			gap := time.Since(killed)
			t.Logf("primera escritura confirmada %v después de matar a la líder", gap)
			// RNF-02 pide menos de 10 s en la configuración de referencia. Aquí
			// el límite deja margen a una máquina cargada.
			if gap > 15*time.Second {
				t.Errorf("la partición tardó %v en volver", gap)
			}
			for range 20 {
				write(leader)
			}
			if len(confirmed) < before+20 {
				t.Errorf("la líder nueva solo confirmó %d de 20", len(confirmed)-before)
			}
			m := partitionMeta(t, leader, topic, 0)
			if m.GetLeaderEpoch() != 2 || len(m.GetIsrIds()) != 2 {
				t.Errorf("metadatos %v; se esperaba epoch 2 y dos réplicas en el ISR", m)
			}
			got := readAll(t, leader, topic)
			for off, v := range confirmed {
				if got[off] != v {
					t.Errorf("offset %d: hay %q y se confirmó %q", off, got[off], v)
				}
			}
			t.Logf("%d lotes confirmados, todos en su offset", len(confirmed))
		})
	}
}

// F1: muere una seguidora. Las escrituras se detienen hasta que el controlador
// la saca del ISR y después siguen con dos réplicas.
func TestFailoverProcesses_FollowerKilled_WritesResumeWithTwoReplicas(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "r-f1", Topic: "pedidos", Partitions: 1, ReplicationFactor: 3,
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
	killed := time.Now()
	c.kill(follower)
	waitFor(t, "se vuelve a confirmar sin la seguidora", func() bool {
		if time.Since(killed) < time.Second {
			return false // lo que ya estaba en camino
		}
		_, ok := tryProduceAll(ctx, t, leader, "pedidos", "b")
		return ok
	})
	t.Logf("se vuelve a confirmar %v después de matar a la seguidora", time.Since(killed))
	m := partitionMeta(t, leader, "pedidos", 0)
	if m.GetLeaderId() != leader.id || m.GetLeaderEpoch() != 1 || len(m.GetIsrIds()) != 2 {
		t.Fatalf("metadatos %v; se esperaba la misma líder y época, con dos réplicas en el ISR", m)
	}
}
