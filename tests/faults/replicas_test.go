package faults

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// replicaLine es una línea INFO del gestor de réplicas: «réplica abierta» o
// «cambio de rol».
type replicaLine struct {
	Time        time.Time
	Msg         string
	Topic       string
	Partition   int32
	Role        string
	LeaderEpoch int32 `json:"leader_epoch"`
}

// replicaLines devuelve las líneas msg de n para el tema topic.
func replicaLines(t *testing.T, n *node, msg, topic string) []replicaLine {
	t.Helper()
	f, err := os.Open(filepath.Join(n.dir, "bitacorad.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []replicaLine
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var l replicaLine
		if json.Unmarshal(sc.Bytes(), &l) == nil && l.Msg == msg && l.Topic == topic {
			out = append(out, l)
		}
	}
	return out
}

// lineTime devuelve la hora de la primera línea INFO msg de n.
func lineTime(t *testing.T, n *node, msg string) time.Time {
	t.Helper()
	f, err := os.Open(filepath.Join(n.dir, "bitacorad.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var rec struct {
			Time       time.Time
			Level, Msg string
		}
		if json.Unmarshal(sc.Bytes(), &rec) == nil && rec.Level == "INFO" && rec.Msg == msg {
			return rec.Time
		}
	}
	t.Fatalf("%s no registró %q", n.id, msg)
	return time.Time{}
}

// public abre una conexión con la dirección para clientes de n.
func public(t *testing.T, n *node) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+n.clientAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// produce envía a n un lote de un registro con valor value.
func produce(t *testing.T, n *node, topic string, partition int32, value string) *bitacorav1.ProduceResponse {
	t.Helper()
	b, err := record.Encode([]record.Record{{TimestampMs: time.Now().UnixMilli(), Value: []byte(value)}}, record.NoProducer)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewLogClient(public(t, n)).Produce(ctx, &bitacorav1.ProduceRequest{
		Topic: topic, Partition: &partition, Acks: bitacorav1.Acks_ACKS_LEADER, TimeoutMs: 3000, RecordBatch: b,
	})
	if err != nil {
		t.Fatalf("Produce en %s: %v", n.id, err)
	}
	return resp
}

// partitionMeta devuelve los metadatos de topic-partition según n.
func partitionMeta(t *testing.T, n *node, topic string, partition int32) *bitacorav1.PartitionMetadata {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, n)).GetMetadata(ctx, &bitacorav1.GetMetadataRequest{Topics: []string{topic}})
	if err != nil || len(resp.GetTopics()) != 1 {
		t.Fatalf("GetMetadata en %s: %v, %v", n.id, resp, err)
	}
	return resp.GetTopics()[0].GetPartitions()[partition]
}

func TestReplicaProcesses_TopicCreated_EveryNodeOpensItsReplicasWithinOneSecond(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "r-replicas", Topic: "pedidos", Partitions: 5, ReplicationFactor: 3,
	})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	created := lineTime(t, ctrl, "tema creado")

	// Cada nodo abre exactamente las réplicas que la imagen le asigna, con el
	// rol que la imagen le da.
	parts := resp.GetMetadata().GetPartitions()
	for _, n := range c.nodes {
		want := map[int32]string{}
		for _, p := range parts {
			for _, r := range p.GetReplicaIds() {
				if r == n.id {
					want[p.GetPartition()] = "follower"
					if p.GetLeaderId() == n.id {
						want[p.GetPartition()] = "líder"
					}
				}
			}
		}
		waitFor(t, n.id+" abre sus réplicas", func() bool {
			return len(replicaLines(t, n, "réplica abierta", "pedidos")) == len(want)
		})
		for _, l := range replicaLines(t, n, "réplica abierta", "pedidos") {
			if want[l.Partition] != l.Role || l.LeaderEpoch != 0 {
				t.Errorf("%s abrió pedidos-%d como %s con epoch %d; se esperaba %s con epoch 0",
					n.id, l.Partition, l.Role, l.LeaderEpoch, want[l.Partition])
			}
			if lag := l.Time.Sub(created); lag >= time.Second {
				t.Errorf("%s abrió pedidos-%d %v después de crear el tema; se esperaba menos de 1 s", n.id, l.Partition, lag)
			} else {
				t.Logf("%s abrió pedidos-%d como %s %v después de crear el tema", n.id, l.Partition, l.Role, lag)
			}
		}
	}

	// La líder acepta lotes; una follower responde NOT_LEADER.
	p0 := parts[0]
	leader, follower := c.byID(p0.GetLeaderId()), c.byID(p0.GetReplicaIds()[1])
	if r := produce(t, leader, "pedidos", 0, "a"); r.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE || r.GetBaseOffset() != 0 {
		t.Fatalf("Produce en la líder %s: %v", leader.id, r)
	}
	if r := produce(t, follower, "pedidos", 0, "b"); r.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NOT_LEADER {
		t.Fatalf("Produce en la follower %s: %v; se esperaba NOT_LEADER", follower.id, r)
	}
}

func TestReplicaProcesses_LeaderChanged_RolesSwapAndEpochGoesUp(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "r-cambio", Topic: "pedidos", Partitions: 1, ReplicationFactor: 3,
	})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	p := resp.GetMetadata().GetPartitions()[0]
	oldLeader, newLeader := c.byID(p.GetLeaderId()), c.byID(p.GetReplicaIds()[1])
	waitFor(t, "la líder abre su réplica", func() bool {
		return produce(t, oldLeader, "pedidos", 0, "antes").GetError() == bitacorav1.ErrorCode_ERROR_CODE_NONE
	})

	er, err := controllerv1.NewControllerClient(ctrl.conn).ElectLeader(ctx, &controllerv1.ElectLeaderRequest{
		Topic: "pedidos", Partition: 0, LeaderId: newLeader.id,
	})
	if err != nil || er.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE || er.GetPartition().GetLeaderEpoch() != 1 {
		t.Fatalf("ElectLeader: %v, %v", er, err)
	}
	elected := lineTime(t, ctrl, "líder elegido")

	for _, tt := range []struct {
		n    *node
		role string
	}{{oldLeader, "follower"}, {newLeader, "líder"}} {
		var got []replicaLine
		waitFor(t, tt.n.id+" cambia de rol", func() bool {
			got = replicaLines(t, tt.n, "cambio de rol", "pedidos")
			return len(got) == 1
		})
		if l := got[0]; l.Role != tt.role || l.LeaderEpoch != 1 {
			t.Errorf("%s pasó a %s con epoch %d; se esperaba %s con epoch 1", tt.n.id, l.Role, l.LeaderEpoch, tt.role)
		} else {
			t.Logf("%s pasó a %s %v después de elegir el líder", tt.n.id, l.Role, l.Time.Sub(elected))
		}
	}

	if r := produce(t, oldLeader, "pedidos", 0, "tarde"); r.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NOT_LEADER {
		t.Fatalf("Produce en la líder antigua %s: %v; se esperaba NOT_LEADER", oldLeader.id, r)
	}
	if r := produce(t, newLeader, "pedidos", 0, "después"); r.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("Produce en la líder nueva %s: %v", newLeader.id, r)
	}
	// Cualquier nodo da el líder y el epoch nuevos, cuando ha aplicado el cambio.
	for _, n := range c.nodes {
		waitFor(t, n.id+" da el líder nuevo en GetMetadata", func() bool {
			m := partitionMeta(t, n, "pedidos", 0)
			return m.GetLeaderId() == newLeader.id && m.GetLeaderEpoch() == 1
		})
	}
}
