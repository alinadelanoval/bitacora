package faults

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// events lee las líneas con event de los logs de todos los nodos. Cada línea
// debe ser JSON y no repetir la clave node, que al decodificarla escondería
// la primera; la prueba falla si alguna no lo cumple.
func events(t *testing.T, c *cluster) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, n := range c.Nodes {
		f, err := os.Open(n.Log())
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			var m map[string]any
			if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
				f.Close()
				t.Fatalf("%s: línea que no es JSON: %q", n.ID, sc.Text())
			}
			if bytes.Count(sc.Bytes(), []byte(`"node":`)) > 1 {
				f.Close()
				t.Fatalf("%s: línea con node repetido: %q", n.ID, sc.Text())
			}
			if _, ok := m["event"]; ok {
				m["log_of"] = n.ID
				out = append(out, m)
			}
		}
		f.Close()
	}
	return out
}

// Cinco procesos pasan por las transiciones que mira la campaña: un tema
// nuevo, un cambio de líder pedido, una seguidora que muere y sale del ISR, y
// un miembro de grupo que entra y deja de latir. Cada una deja una línea JSON
// con event en el log del nodo que la vive, con ese nodo, y las de una
// partición, con su tema, su partición y su época de líder.
func TestTransitionsProcesses_EachTransitionLoggedWithNodeTopicPartitionAndEpoch(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.Nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "trans", Topic: "trans", Partitions: 1, ReplicationFactor: 3})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	meta := resp.GetMetadata().GetPartitions()[0]
	old := c.byID(meta.GetLeaderId())
	waitFor(t, "la líder confirma", func() bool { _, ok := tryProduceAll(ctx, t, old, "trans", "a"); return ok })
	var target, victim *node
	for _, id := range meta.GetReplicaIds() {
		switch {
		case id == old.ID:
		case target == nil:
			target = c.byID(id)
		default:
			victim = c.byID(id)
		}
	}
	if victim == ctrl {
		victim, target = target, victim // matar al controlador cambiaría de controlador, no es lo que se mira
	}
	if er, err := controllerv1.NewControllerClient(ctrl.Conn).ElectLeader(ctx, &controllerv1.ElectLeaderRequest{
		Topic: "trans", Partition: 0, LeaderId: target.ID}); err != nil || er.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("ElectLeader: %v %v", er, err)
	}
	m := &consumer{id: "lector", entry: c.Nodes[0], topic: "trans"}
	if _, err := m.beat(ctx, t, 0); err != nil {
		t.Fatal(err)
	}
	c.Kill(victim)

	want := map[string]bool{"replica_opened": false, "role_changed": false, "topic_created": false,
		"leader_elected": false, "broker_fenced": false, "isr_shrunk": false, "isr_adopted": false,
		"member_joined": false, "member_expelled": false, "controller_started": false}
	waitFor(t, "las transiciones en los logs", func() bool {
		for _, e := range events(t, c) {
			want[e["event"].(string)] = true
		}
		for _, seen := range want {
			if !seen {
				return false
			}
		}
		return true
	})

	partitionEvents := map[string]bool{"replica_opened": true, "role_changed": true, "isr_adopted": true,
		"leader_elected": true, "leader_changed": true, "isr_shrunk": true,
		"isr_change_requested": true, "isr_change_rejected": true, "isr_changed": true}
	for _, e := range events(t, c) {
		ev := e["event"].(string)
		if e["node"] != e["log_of"] {
			t.Errorf("%s en el log de %s dice node=%v", ev, e["log_of"], e["node"])
		}
		if partitionEvents[ev] {
			for _, k := range []string{"topic", "partition", "leader_epoch"} {
				if _, ok := e[k]; !ok {
					t.Errorf("%s sin %s: %v", ev, k, e)
				}
			}
		}
		switch ev {
		case "broker_fenced":
			if e["broker"] != victim.ID || e["log_of"] != ctrl.ID {
				t.Errorf("cercado %v; se esperaba %s cercado por el controlador %s", e, victim.ID, ctrl.ID)
			}
		case "member_joined", "member_expelled":
			if e["group"] != "g" || e["generation"] == nil {
				t.Errorf("%s sin grupo o generación: %v", ev, e)
			}
		case "isr_adopted":
			if e["log_of"] != target.ID {
				t.Errorf("ISR adoptado en %v; se esperaba en la líder %s", e["log_of"], target.ID)
			}
		}
	}
}
