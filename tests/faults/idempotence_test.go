package faults

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/pkg/client"
	clustertest "github.com/alinadelanoval/bitacora/tests/cluster"
	"google.golang.org/grpc"
)

// countIn cuenta las apariciones de s en el log de n.
func countIn(t *testing.T, n *node, s string) int {
	t.Helper()
	data, err := os.ReadFile(n.Log())
	if err != nil {
		t.Fatal(err)
	}
	return strings.Count(string(data), s)
}

// F8 y F9 en cinco procesos: la líder escribe un lote del productor
// idempotente y su respuesta se pierde; mientras el productor reintenta, la
// líder pasa a otra réplica. La líder nueva reconoce el reintento por la
// secuencia (DUPLICATE_SEQUENCE), el productor recibe el offset original y
// cada registro queda una vez.
func TestIdempotenceProcesses_LostResponseThenLeaderChange_EachRecordOnce(t *testing.T) {
	c := startCluster(t, clustertest.Config{Clients: true, Network: true})
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.Nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "idem", Topic: "idem", Partitions: 1, ReplicationFactor: 3})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	meta := resp.GetMetadata().GetPartitions()[0]
	old := c.byID(meta.GetLeaderId())
	var target *node
	for _, id := range meta.GetReplicaIds() {
		if id != old.ID {
			target = c.byID(id)
			break
		}
	}

	dialer, err := c.Net.Dialer("productor")
	if err != nil {
		t.Fatal(err)
	}
	p, err := client.NewProducer(client.ProducerConfig{Seeds: []string{c.Nodes[0].ClientAddr}, Idempotent: true,
		RequestTimeout: time.Second, DeliveryTimeout: 45 * time.Second, RetryBudget: 1,
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(dialer)}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	partition := int32(0)
	send := func(value string) *client.Delivery {
		return p.Send(ctx, client.Message{Topic: "idem", Partition: &partition, Value: []byte(value)})
	}
	if r := send("a").Wait(ctx); r.Err != nil || r.Offset != 0 {
		t.Fatalf("primer mensaje: %+v", r)
	}

	// La líder recibe y escribe «b», pero el productor no recibe la respuesta.
	c.Net.Link("productor", old.ID).DropResponses()
	b := send("b")
	waitFor(t, "«b» confirmado en la líder", func() bool { return readAll(t, old, "idem")[1] == "b" })

	// La líder pasa a otra réplica antes de que llegue el reintento.
	er, err := controllerv1.NewControllerClient(ctrl.Conn).ElectLeader(ctx,
		&controllerv1.ElectLeaderRequest{Topic: "idem", Partition: 0, LeaderId: target.ID})
	if err != nil || er.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("ElectLeader: %v %v", er, err)
	}
	waitFor(t, "la líder antigua deja de serlo", func() bool {
		return fetchWithEpoch(t, old, "idem", 0) == bitacorav1.ErrorCode_ERROR_CODE_NOT_LEADER &&
			fetchWithEpoch(t, target, "idem", 0) == bitacorav1.ErrorCode_ERROR_CODE_NONE
	})
	c.Net.Heal()

	r := b.Wait(ctx)
	if r.Err != nil || r.Offset != 1 {
		t.Fatalf("«b» tras perder la respuesta: %+v; se esperaba el offset original 1", r)
	}
	if n := countIn(t, target, "ERROR_CODE_DUPLICATE_SEQUENCE"); n == 0 {
		t.Errorf("la líder nueva no respondió DUPLICATE_SEQUENCE: el reintento no llegó a ella")
	}
	if r := send("c").Wait(ctx); r.Err != nil || r.Offset != 2 {
		t.Fatalf("mensaje siguiente: %+v; se esperaba el offset 2", r)
	}
	got := readAll(t, target, "idem")
	if len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
		t.Fatalf("la partición tiene %v; se esperaba a, b, c una vez cada uno", got)
	}
	if n := p.Attempts(); n < 4 {
		t.Errorf("%d intentos; «b» debía reintentarse", n)
	}
}
