package main

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/tools/history"
)

// fakeNode es un nodo de un clúster: responde con los metadatos que tiene, que
// pueden ser antiguos, y no implementa ListOffsets, como la versión nativa.
type fakeNode struct {
	*fakeLog
	leader string
	epoch  int32
	addrs  map[string]string
}

func (f *fakeNode) ListOffsets(ctx context.Context, r *pb.ListOffsetsRequest) (*pb.ListOffsetsResponse, error) {
	return pb.UnimplementedLogServer{}.ListOffsets(ctx, r)
}

func (f *fakeNode) GetMetadata(_ context.Context, r *pb.GetMetadataRequest) (*pb.GetMetadataResponse, error) {
	resp := &pb.GetMetadataResponse{Topics: []*pb.TopicMetadata{{Topic: r.Topics[0],
		Partitions: []*pb.PartitionMetadata{{Partition: 0, LeaderId: f.leader, LeaderEpoch: f.epoch}}}}}
	for id, a := range f.addrs {
		resp.Nodes = append(resp.Nodes, &pb.NodeMetadata{NodeId: id, Address: a})
	}
	return resp, nil
}

// twoNodes arranca n1, que se cree líder con la época 0, y n2, líder con la 1.
func twoNodes(t *testing.T) (n1, n2 *fakeNode) {
	t.Helper()
	n1 = &fakeNode{fakeLog: &fakeLog{}, leader: "n1", epoch: 0}
	n2 = &fakeNode{fakeLog: &fakeLog{}, leader: "n2", epoch: 1}
	addrs := map[string]string{"n1": serve(t, n1), "n2": serve(t, n2)}
	n1.addrs, n2.addrs = addrs, addrs
	return n1, n2
}

func one(id string) []record.Record { return []record.Record{{Key: []byte(id), Value: []byte(id)}} }

func TestRouter_StaleNodeAnswers_HigherEpochWins(t *testing.T) {
	n1, n2 := twoNodes(t)
	r := newRouter([]string{n1.addrs["n1"], n1.addrs["n2"]}, "w5")
	defer r.close()
	if _, err := r.produce(context.Background(), 0, pb.Acks_ACKS_ALL, 1000, one("a")); err != nil {
		t.Fatal(err)
	}
	if n1.produced != 0 || n2.produced != 1 {
		t.Fatalf("n1 recibió %d y n2 %d; se esperaba solo en n2", n1.produced, n2.produced)
	}
	// Sin ListOffsets, el final sale del high watermark de Fetch.
	if start, hw, err := r.bounds(context.Background(), 0); start != 0 || hw != 1 || err != nil {
		t.Fatalf("límites [%d, %d), %v; se esperaba [0, 1)", start, hw, err)
	}
}

// Tras NOT_LEADER, la escritura que falló no se repite; la siguiente vuelve a
// preguntar y llega a la líder nueva.
func TestRouter_LeaderMoves_NextOperationFindsIt(t *testing.T) {
	n1, n2 := twoNodes(t)
	n1.epoch, n2.epoch, n2.leader = 0, 0, "n1"
	n1.action = func(int) int { return notLeader }
	r := newRouter([]string{n1.addrs["n2"]}, "w5")
	defer r.close()
	if _, err := r.produce(context.Background(), 0, pb.Acks_ACKS_ALL, 1000, one("a")); err == nil {
		t.Fatal("la antigua líder aceptó la escritura")
	}
	n2.leader, n2.epoch = "n2", 1
	if _, err := r.produce(context.Background(), 0, pb.Acks_ACKS_ALL, 1000, one("b")); err != nil {
		t.Fatal(err)
	}
	if n1.produced != 1 || n2.produced != 1 {
		t.Fatalf("n1 recibió %d y n2 %d; se esperaba una cada uno", n1.produced, n2.produced)
	}
}

func TestRouter_NoNodeKnowsTheLeader_FailWithoutEffect(t *testing.T) {
	n1, _ := twoNodes(t)
	n1.leader = "" // la partición se quedó sin líder
	r := newRouter([]string{n1.addrs["n1"]}, "w5")
	defer r.close()
	_, err := r.produce(context.Background(), 0, pb.Acks_ACKS_ALL, 1000, one("a"))
	if !errors.Is(err, errNoLeader) {
		t.Fatalf("error %v; se esperaba errNoLeader", err)
	}
	if res, reason := classify(err); res != history.ResultFail || reason != "NO_LEADER" {
		t.Fatalf("clasificada como %s (%s); se esperaba fail", res, reason)
	}
}

func TestParseVia_ConnectsToTheRealAddress(t *testing.T) {
	n1, _ := twoNodes(t)
	real := n1.addrs["n1"]
	n1.addrs = map[string]string{"n1": "192.0.2.1:9"} // anunciada, inalcanzable
	opt, err := parseVia("192.0.2.1:9=" + real)
	if err != nil {
		t.Fatal(err)
	}
	r := newRouter([]string{real}, "w5", opt)
	defer r.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := r.produce(ctx, 0, pb.Acks_ACKS_ALL, 1000, one("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := parseVia("sin-igual"); err == nil {
		t.Fatal("parseVia aceptó un par sin «=»")
	}
}
