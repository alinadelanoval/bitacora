package faults

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpcstatus "google.golang.org/grpc/status"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/auth"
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

// Replication es interno: la dirección de clientes no lo sirve.
func TestReplicationProcesses_PublicAddress_DoesNotServeReplicaFetch(t *testing.T) {
	c := newClusterWith(t, true)
	c.controllerNode(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := bitacorav1.NewReplicationClient(public(t, c.nodes[0])).ReplicaFetch(ctx, grpc.WaitForReady(true))
	if err == nil {
		_, err = stream.Recv()
	}
	if got := grpcstatus.Code(err); got != codes.Unimplemented {
		t.Fatalf("ReplicaFetch en la dirección de clientes: %v; se esperaba Unimplemented", err)
	}
}

// Con autenticación, ReplicaFetch solo lo acepta el rol node: las seguidoras
// tienen que pedir con el token de clúster, o no copian nada.
func TestReplicationProcesses_WithTokens_FollowersCopyWithTheClusterToken(t *testing.T) {
	a := newAuthFiles(t)
	c := newClusterAuth(t, true, a)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	dial := func(n *node, role auth.Role) *grpc.ClientConn {
		conn, err := grpc.NewClient("passthrough:///"+n.clientAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()), auth.WithToken(a.tokens[role]))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(dial(c.nodes[0], auth.RoleAdmin)).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "r-copia-tokens", Topic: "pedidos", Partitions: 1, ReplicationFactor: 3,
	})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	p := resp.GetMetadata().GetPartitions()[0]
	var replicas []*node
	for _, id := range p.GetReplicaIds() {
		replicas = append(replicas, c.byID(id))
	}
	producer := bitacorav1.NewLogClient(dial(replicas[0], auth.RoleProducer))
	partition := int32(0)
	for _, v := range []string{"a", "b", "c"} {
		b, err := record.Encode([]record.Record{{TimestampMs: time.Now().UnixMilli(), Value: []byte(v)}}, record.NoProducer)
		if err != nil {
			t.Fatal(err)
		}
		req := &bitacorav1.ProduceRequest{Topic: "pedidos", Partition: &partition,
			Acks: bitacorav1.Acks_ACKS_LEADER, TimeoutMs: 3000, RecordBatch: b}
		waitFor(t, "la líder acepta el lote "+v, func() bool {
			r, err := producer.Produce(ctx, req)
			return err == nil && r.GetError() == bitacorav1.ErrorCode_ERROR_CODE_NONE
		})
	}
	data := waitIdentical(t, replicas[0], replicas, "las seguidoras copian con el token de clúster")
	if got := len(epochs(t, data)); got != 3 {
		t.Fatalf("hay %d lotes; se esperaban 3", got)
	}
}
