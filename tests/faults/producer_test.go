package faults

import (
	"context"
	"fmt"
	"testing"
	"time"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

func prodCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// leaderClient devuelve una conexión con el líder actual de la partición,
// según los metadatos de entry.
func leaderClient(t *testing.T, entry *client.Client, topic string, partition int32) (*client.Client, string) {
	t.Helper()
	resp, err := entry.Admin.GetMetadata(prodCtx(t), &bitacorav1.GetMetadataRequest{Topics: []string{topic}})
	if err != nil {
		t.Fatal(err)
	}
	leader := resp.GetTopics()[0].GetPartitions()[partition].GetLeaderId()
	for _, n := range resp.GetNodes() {
		if n.GetNodeId() == leader {
			c, err := client.Dial(n.GetAddress())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { c.Close() })
			return c, leader
		}
	}
	t.Fatalf("el líder %s de %s-%d no aparece entre los nodos", leader, topic, partition)
	return nil, ""
}

// readPartition lee la partición entera de su líder.
func readPartition(t *testing.T, c *client.Client, topic string, partition int32) []record.Record {
	t.Helper()
	var out []record.Record
	for offset := int64(0); ; {
		recs, hw, err := c.Fetch(prodCtx(t), topic, partition, offset, 1<<20, 0)
		if err != nil {
			t.Fatalf("Fetch %s-%d en %d: %v", topic, partition, offset, err)
		}
		out = append(out, recs...)
		if len(recs) == 0 || recs[len(recs)-1].Offset+1 >= hw {
			return out
		}
		offset = recs[len(recs)-1].Offset + 1
	}
}

// El productor contra cinco procesos bitacorad: descubre a los líderes con
// GetMetadata desde una sola semilla, publica justo después de crear el tema
// (ADR-011), reparte por clave con murmur2 y, cuando el líder de una
// partición cambia, refresca los metadatos y sigue sin errores (F10).
func TestProducerProcesses_KeyedMessagesAndLeaderChange_DeliveredToTheLeaders(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	for _, n := range c.Nodes {
		waitFor(t, n.ID+" ve a los cinco disponibles", func() bool { return c.allAvailable(n) })
	}
	entry, err := client.Dial(c.Nodes[0].ClientAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer entry.Close()
	if _, err := entry.CreateTopic(prodCtx(t), "r-pedidos", "pedidos", 3, 3); err != nil {
		t.Fatal(err)
	}

	p, err := client.NewProducer(client.ProducerConfig{Seeds: []string{c.Nodes[0].ClientAddr},
		Linger: 5 * time.Millisecond, BatchSize: 2000})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	send := func(prefix string, count int) []client.DeliveryResult {
		ds := make([]*client.Delivery, count)
		for i := range count {
			key := fmt.Sprintf("cliente-%d", i%30)
			ds[i] = p.Send(prodCtx(t), client.Message{Topic: "pedidos", Key: []byte(key),
				Value: []byte(fmt.Sprintf("%s/%s/%03d", prefix, key, i))})
		}
		out := make([]client.DeliveryResult, count)
		for i, d := range ds {
			if out[i] = d.Wait(prodCtx(t)); out[i].Err != nil {
				t.Fatalf("%s %d: %v", prefix, i, out[i].Err)
			}
		}
		return out
	}

	// Parte A: 300 mensajes justo después de crear el tema.
	sent := send("a", 300)
	for partition := range int32(3) {
		lc, leader := leaderClient(t, entry, "pedidos", partition)
		recs := readPartition(t, lc, "pedidos", partition)
		byOffset := map[int64]string{}
		for _, r := range recs {
			byOffset[r.Offset] = string(r.Value)
		}
		for i, r := range sent {
			if r.Partition != partition {
				continue
			}
			want := fmt.Sprintf("a/cliente-%d/%03d", i%30, i)
			if byOffset[r.Offset] != want {
				t.Fatalf("p%d en %s, offset %d: %q; el productor dijo %q", partition, leader, r.Offset, byOffset[r.Offset], want)
			}
		}
		last := map[string]string{}
		for _, r := range recs {
			if prev := last[string(r.Key)]; prev != "" && string(r.Value) < prev {
				t.Fatalf("p%d: %s después de %s", partition, r.Value, prev)
			}
			last[string(r.Key)] = string(r.Value)
		}
	}

	// Parte B: el líder de la partición 0 cambia a otro nodo del ISR.
	resp, err := entry.Admin.GetMetadata(prodCtx(t), &bitacorav1.GetMetadataRequest{Topics: []string{"pedidos"}})
	if err != nil {
		t.Fatal(err)
	}
	p0 := resp.GetTopics()[0].GetPartitions()[0]
	var target string
	for _, id := range p0.GetIsrIds() {
		if id != p0.GetLeaderId() {
			target = id
			break
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	er, err := controllerv1.NewControllerClient(ctrl.Conn).ElectLeader(ctx,
		&controllerv1.ElectLeaderRequest{Topic: "pedidos", Partition: 0, LeaderId: target})
	if err != nil || er.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("ElectLeader: %v %v", er, err)
	}
	// ElectLeader responde cuando el controlador aplica el cambio. Hasta que
	// el líder antiguo lo aplica también, sigue aceptando escrituras de quien
	// traiga su época, y la caché del productor aún tiene esa (ADR-017). Se
	// espera a que los dos nodos afectados hayan cambiado el rol de su réplica.
	for _, id := range []string{p0.GetLeaderId(), target} {
		n := c.byID(id)
		waitFor(t, id+" registra el cambio de rol", func() bool { return logged(t, n, "cambio de rol") })
	}
	before := p.Attempts()
	after := send("b", 90) // la caché del productor aún dice el líder antiguo
	// El lote de p0 fue primero al líder antiguo (NOT_LEADER) y después al
	// nuevo: al menos un intento más que lotes.
	if extra := p.Attempts() - before; extra < 4 {
		t.Fatalf("%d intentos para la parte B; se esperaba al menos un reintento en p0", extra)
	}
	// Sin replicación (BIT-60), el líder nuevo empieza con el log vacío: los
	// mensajes de la parte B están en él, desde el offset 0.
	lc, leader := leaderClient(t, entry, "pedidos", 0)
	if leader != target {
		t.Fatalf("el líder de p0 es %s; se eligió %s", leader, target)
	}
	got := map[int64]string{}
	for _, r := range readPartition(t, lc, "pedidos", 0) {
		got[r.Offset] = string(r.Value)
	}
	n := 0
	for i, r := range after {
		if r.Partition != 0 {
			continue
		}
		n++
		if want := fmt.Sprintf("b/cliente-%d/%03d", i%30, i); got[r.Offset] != want {
			t.Fatalf("p0 en %s, offset %d: %q; el productor dijo %q", leader, r.Offset, got[r.Offset], want)
		}
	}
	if n == 0 {
		t.Fatal("ningún mensaje de la parte B fue a p0")
	}
}
