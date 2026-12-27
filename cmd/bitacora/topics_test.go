package main

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// statusNode contesta a Node.Status con una réplica de la partición 0.
type statusNode struct {
	controllerv1.UnimplementedNodeServer
	leo int64
}

func (n statusNode) Status(context.Context, *controllerv1.NodeStatusRequest) (*controllerv1.NodeStatusResponse, error) {
	return &controllerv1.NodeStatusResponse{Replicas: []*controllerv1.ReplicaStatus{{Topic: "pedidos", LogEndOffset: n.leo}}}, nil
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })
	return lis
}

// n1 acepta la conexión y no contesta nunca, como un proceso detenido. Los
// demás, que van detrás en la lista, sí aparecen con su estado.
func TestReplicaRows_OneNodeNeverAnswers_TheOthersStillAppear(t *testing.T) {
	silent := listen(t)
	nodes := []*pb.NodeMetadata{{NodeId: "n1", Address: silent.Addr().String()}}
	for i, id := range []string{"n2", "n3"} {
		lis := listen(t)
		srv := grpc.NewServer()
		controllerv1.RegisterNodeServer(srv, statusNode{leo: int64(10 + i)})
		go srv.Serve(lis)
		t.Cleanup(srv.Stop)
		nodes = append(nodes, &pb.NodeMetadata{NodeId: id, Address: lis.Addr().String()})
	}
	md := &pb.GetMetadataResponse{Nodes: nodes, Topics: []*pb.TopicMetadata{{Topic: "pedidos",
		Partitions: []*pb.PartitionMetadata{{ReplicaIds: []string{"n1", "n2", "n3"}}}}}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows := replicaRows(ctx, md, "")

	if len(rows) != 3 || rows[0].status != nil || rows[0].missing == "" {
		t.Fatalf("filas %+v; se esperaba n1 sin estado, con el motivo", rows)
	}
	for i, r := range rows[1:] {
		if r.status.GetLogEndOffset() != int64(10+i) {
			t.Errorf("%s: %v, %q; se esperaba su estado", r.node, r.status, r.missing)
		}
	}
	if ctx.Err() != nil {
		t.Error("el nodo que no contesta agotó el plazo de la orden entera")
	}
}
