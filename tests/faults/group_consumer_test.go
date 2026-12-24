package faults

import (
	"context"
	"fmt"
	"testing"
	"time"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/pkg/client"
	clustertest "github.com/alinadelanoval/bitacora/tests/cluster"
	"google.golang.org/grpc"
)

const consumedTopic = "lecturas"

// consumerCluster arranca cinco nodos con la red intermediada y un tema de
// dos particiones con 20 registros en cada una, valores «p-i».
func consumerCluster(t *testing.T) *cluster {
	t.Helper()
	c := startCluster(t, clustertest.Config{Clients: true, Network: true})
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	resp, err := bitacorav1.NewAdminClient(public(t, c.Nodes[0])).CreateTopic(prodCtx(t), &bitacorav1.CreateTopicRequest{
		RequestId: "lecturas", Topic: consumedTopic, Partitions: 2, ReplicationFactor: 3})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	p, err := client.NewProducer(client.ProducerConfig{Seeds: []string{c.Nodes[0].ClientAddr}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for part := int32(0); part < 2; part++ {
		for i := range 20 {
			part := part
			if r := p.Produce(prodCtx(t), client.Message{Topic: consumedTopic, Partition: &part,
				Value: []byte(fmt.Sprintf("%d-%d", part, i))}); r.Err != nil {
				t.Fatal(r.Err)
			}
		}
	}
	return c
}

// groupConsumer crea un consumidor del grupo «lectores» que conecta como name
// a través de la red intermediada.
func groupConsumer(t *testing.T, c *cluster, name string, manual bool) *client.GroupConsumer {
	t.Helper()
	dialer, err := c.Net.Dialer(name)
	if err != nil {
		t.Fatal(err)
	}
	g, err := client.NewGroupConsumer(client.GroupConsumerConfig{
		ConsumerConfig: client.ConsumerConfig{Seeds: []string{c.Nodes[0].ClientAddr}, MaxWait: 200 * time.Millisecond,
			DialOptions: []grpc.DialOption{grpc.WithContextDialer(dialer)}},
		Group: "lectores", Topics: []string{consumedTopic}, MemberID: name, ManualCommit: manual,
		AutoCommitInterval: 100 * time.Millisecond, RequestTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// readUntil lee con g hasta tener n registros o vencer el plazo.
func readUntil(t *testing.T, g *client.GroupConsumer, n int) []client.ConsumerRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var out []client.ConsumerRecord
	for len(out) < n {
		recs, err := g.Poll(ctx)
		if ctx.Err() != nil {
			t.Fatalf("%s leyó %d de %d registros: %v", g.MemberID(), len(out), n, err)
		}
		out = append(out, recs...)
	}
	return out
}

// Un consumidor lee parte del tema, se cierra (confirma y sale) y otro con el
// mismo grupo sigue exactamente donde lo dejó: ni repite ni salta.
func TestGroupConsumerProcesses_CleanRestart_ResumesExactlyWhereItStopped(t *testing.T) {
	c := consumerCluster(t)
	first := groupConsumer(t, c, "primero", false)
	got := readUntil(t, first, 1)
	positions := map[int32]int64{}
	for _, tp := range first.Assignment() {
		pos, _ := first.Position(tp)
		positions[tp.Partition] = pos
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	second := groupConsumer(t, c, "segundo", false)
	defer second.Close()
	rest := readUntil(t, second, 40-len(got))
	seen := map[string]int{}
	for _, r := range append(got, rest...) {
		seen[string(r.Value)]++
	}
	for part := range 2 {
		for i := range 20 {
			if v := fmt.Sprintf("%d-%d", part, i); seen[v] != 1 {
				t.Errorf("%s leído %d veces; se esperaba una", v, seen[v])
			}
		}
	}
	for _, r := range rest {
		if pos, ok := positions[r.Partition]; ok && r.Offset < pos {
			t.Errorf("el segundo leyó %d-%d, anterior a la posición %d en que se cerró el primero", r.Partition, r.Offset, pos)
		}
	}
}

// Un consumidor confirma la mitad de lo que lee y se queda sin red, como si
// hubiera caído. Al vencer su sesión, otro del mismo grupo empieza en lo
// confirmado: vuelve a leer lo que el primero leyó sin confirmar (al menos
// una vez) y no salta nada.
func TestGroupConsumerProcesses_Crash_OtherResumesFromCommittedAndRereadsTheRest(t *testing.T) {
	c := consumerCluster(t)
	first := groupConsumer(t, c, "caido", true)
	got := readUntil(t, first, 40)
	committed := map[client.TopicPartition]int64{}
	for _, r := range got {
		tp := client.TopicPartition{Topic: r.Topic, Partition: r.Partition}
		if r.Offset < 10 {
			committed[tp] = max(committed[tp], r.Offset+1)
		}
	}
	if err := first.CommitOffsets(prodCtx(t), committed); err != nil {
		t.Fatalf("CommitOffsets: %v", err)
	}
	var nodes []string
	for _, n := range c.Nodes {
		nodes = append(nodes, n.ID)
	}
	c.Net.Partition([]string{"caido"}, nodes)
	defer first.Close()

	second := groupConsumer(t, c, "sucesor", true)
	defer second.Close()
	rest := readUntil(t, second, 20)
	for _, r := range rest {
		if r.Offset < 10 {
			t.Errorf("el sucesor leyó %d-%d, ya confirmado", r.Partition, r.Offset)
		}
	}
	seen := map[string]bool{}
	for _, r := range rest {
		seen[string(r.Value)] = true
	}
	for part := range 2 {
		for i := 10; i < 20; i++ {
			if v := fmt.Sprintf("%d-%d", part, i); !seen[v] {
				t.Errorf("el sucesor no leyó %s, leído por el caído sin confirmar", v)
			}
		}
	}
}

// Entra un segundo consumidor mientras el primero lee: el primero confirma y
// deja una partición, el segundo la toma desde ese punto, y entre los dos
// leen cada registro al menos una vez, sin que una partición tenga dos
// lectores a la vez.
func TestGroupConsumerProcesses_SecondJoins_OnePartitionEachNoneSkipped(t *testing.T) {
	c := consumerCluster(t)
	first := groupConsumer(t, c, "uno", false)
	defer first.Close()
	got := readUntil(t, first, 1)
	second := groupConsumer(t, c, "dos", false)
	defer second.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var rest []client.ConsumerRecord
	for ctx.Err() == nil {
		for _, g := range []*client.GroupConsumer{first, second} {
			recs, _ := g.Poll(ctx)
			rest = append(rest, recs...)
		}
		a, b := first.Assignment(), second.Assignment()
		for _, tp := range a {
			for _, other := range b {
				if tp == other {
					t.Fatalf("%v la leen los dos a la vez", tp)
				}
			}
		}
		if len(a) == 1 && len(b) == 1 {
			break
		}
	}
	if len(first.Assignment()) != 1 || len(second.Assignment()) != 1 {
		t.Fatalf("asignaciones %v y %v; se esperaba una partición cada uno", first.Assignment(), second.Assignment())
	}
	seen := map[string]bool{}
	for _, r := range append(got, rest...) {
		seen[string(r.Value)] = true
	}
	for len(seen) < 40 && ctx.Err() == nil {
		for _, g := range []*client.GroupConsumer{first, second} {
			recs, _ := g.Poll(ctx)
			for _, r := range recs {
				seen[string(r.Value)] = true
			}
		}
	}
	if len(seen) != 40 {
		t.Fatalf("entre los dos leyeron %d registros distintos de 40", len(seen))
	}
}
