package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	"github.com/alinadelanoval/bitacora/tests/cluster"
)

func TestScenarioFiles_AllParse(t *testing.T) {
	files, err := filepath.Glob("../scenarios/*.txt")
	if err != nil || len(files) == 0 {
		t.Fatalf("escenarios: %v, %v", files, err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cluster.ParseScenario(string(b), 5, loadClient); err != nil {
			t.Errorf("%s: %v", filepath.Base(f), err)
		}
	}
}

// fakeNode atiende Node.Status y ClusterStatus; con hang, no responde nunca,
// como un nodo pausado.
type fakeNode struct {
	controllerv1.UnimplementedNodeServer
	controllerv1.UnimplementedControllerServer
	id   string
	hang bool
}

func (f *fakeNode) Status(ctx context.Context, _ *controllerv1.NodeStatusRequest) (*controllerv1.NodeStatusResponse, error) {
	if f.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &controllerv1.NodeStatusResponse{NodeId: f.id, Replicas: []*controllerv1.ReplicaStatus{
		{Topic: "t", Role: "leader", LogEndOffset: 12, HighWatermark: 10, IsrIds: []string{"n1"}}}}, nil
}

func (f *fakeNode) ClusterStatus(context.Context, *controllerv1.ClusterStatusRequest) (*controllerv1.ClusterStatusResponse, error) {
	return &controllerv1.ClusterStatusResponse{NodeId: f.id, Role: "leader"}, nil
}

func serveFake(t *testing.T, f *fakeNode) *cluster.Node {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	controllerv1.RegisterNodeServer(srv, f)
	controllerv1.RegisterControllerServer(srv, f)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return &cluster.Node{ID: f.id, Conn: dialFake(t, lis.Addr().String())}
}

func dialFake(t *testing.T, addr string) *grpc.ClientConn {
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// Una instantánea recoge el estado de cada nodo que responde y, de los que
// no, por qué; un nodo pausado no la retrasa más que el plazo.
func TestSnapshot_LiveDeadAndPausedNodes_StateOrReasonWithinTheTimeout(t *testing.T) {
	c := &cluster.Cluster{Nodes: []*cluster.Node{
		serveFake(t, &fakeNode{id: "n1"}),
		{ID: "n2", Conn: dialFake(t, "127.0.0.1:1")}, // muerto: nadie escucha
		serveFake(t, &fakeNode{id: "n3", hang: true}),
		serveFake(t, &fakeNode{id: "n4", hang: true}),
	}}
	s, err := newSnapshotter(c, filepath.Join(t.TempDir(), "metrics"))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	s.take("step-01", "kill follower")
	if err := s.wait(); err != nil {
		t.Fatal(err)
	}
	// Dos nodos pausados: preguntando en serie tardaría dos plazos.
	if d := time.Since(start); d > snapshotTimeout*3/2 {
		t.Fatalf("la instantánea tardó %v con un plazo de %v por nodo", d, snapshotTimeout)
	}
	b, err := os.ReadFile(filepath.Join(s.dir, "step-01.json"))
	if err != nil {
		t.Fatal(err)
	}
	var snap struct {
		Name, Step string
		Nodes      map[string]struct {
			Status struct {
				NodeID   string `json:"node_id"`
				Replicas []struct {
					LogEndOffset string   `json:"log_end_offset"`
					ISR          []string `json:"isr_ids"`
				}
			}
			Cluster struct{ Role string }
			Error   string
		}
	}
	if err := json.Unmarshal(b, &snap); err != nil {
		t.Fatalf("%v\n%s", err, b)
	}
	n1 := snap.Nodes["n1"]
	if snap.Name != "step-01" || snap.Step != "kill follower" || n1.Error != "" || n1.Status.NodeID != "n1" ||
		len(n1.Status.Replicas) != 1 || n1.Status.Replicas[0].LogEndOffset != "12" || n1.Cluster.Role != "leader" {
		t.Errorf("n1 o la cabecera: %s", b)
	}
	if snap.Nodes["n2"].Error == "" || snap.Nodes["n3"].Error == "" || snap.Nodes["n4"].Error == "" {
		t.Errorf("el nodo muerto y el pausado deben decir por qué faltan: %s", b)
	}
}
