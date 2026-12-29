package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// Una orden mal escrita no llega al nodo, en lugar de ejecutarse sin la parte
// que no se entendió.
func TestGroupReset_BadArguments_ExitTwoAndSendsNothing(t *testing.T) {
	for _, args := range []string{
		"--to-earliest 5 --execute", "--to-earliest --execute --partition -5",
		"--to-earliest --execute --partition 4294967297", "--to-earliest --execute --partition uno",
		"--to-earliest", "--to-earliest --dry-run --execute",
	} {
		f := &fakeNode{}
		startFake(t, f)
		if code, _, errOut := reset(f, strings.Fields(args)...); code != 2 || f.got != nil || errOut == "" {
			t.Errorf("%s: código %d, petición %v, error %q; quiero 2, ninguna y el motivo", args, code, f.got, errOut)
		}
	}
}

func TestRun_ExtraArgumentOrNumberOutOfRange_ExitTwo(t *testing.T) {
	for _, args := range []string{
		"cluster status --addr 127.0.0.1:1 n1", "topics list --addr 127.0.0.1:1 pedidos",
		"topics create t --partitions 0 --addr 127.0.0.1:1", "topics create t --replication-factor 4294967297 --addr 127.0.0.1:1",
		"partitions elect t --leader n1 --partition 4294967296 --addr 127.0.0.1:1", "group describe g --addr 127.0.0.1:1 h",
	} {
		var out, errOut bytes.Buffer
		if code := run(strings.Fields(args), &out, &errOut); code != 2 || errOut.Len() == 0 {
			t.Errorf("%s: código %d, %q; quiero 2 con el motivo", args, code, errOut.String())
		}
	}
}

// timedOutNode contesta que venció su plazo: la orden pudo tener efecto.
type timedOutNode struct{ pb.UnimplementedAdminServer }

func (timedOutNode) CreateTopic(context.Context, *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	return &pb.CreateTopicResponse{Error: pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT}, nil
}

func TestTopicsCreate_ServerTimedOut_ShowsTheRequestID(t *testing.T) {
	lis := listen(t)
	srv := grpc.NewServer()
	pb.RegisterAdminServer(srv, timedOutNode{})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	var out, errOut bytes.Buffer
	code := run([]string{"topics", "create", "t", "--request-id", "r-1", "--addr", lis.Addr().String()}, &out, &errOut)
	if code != 1 || !strings.Contains(errOut.String(), "no se sabe si se creó; repite la orden con --request-id r-1") {
		t.Errorf("código %d, %q; quiero 1 y cómo repetirla", code, errOut.String())
	}
}

func TestGroupReset_ServerTimedOut_SaysItMayHaveHappened(t *testing.T) {
	f := &fakeNode{code: pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT}
	startFake(t, f)
	if code, _, errOut := reset(f, "--to-earliest", "--execute"); code != 1 || !strings.Contains(errOut, "no se sabe si se fijó") {
		t.Errorf("código %d, %q; quiero 1 y el aviso", code, errOut)
	}
}

// n0 acepta la conexión y no contesta nunca, como un proceso detenido que aún
// figura como disponible: los metadatos los da el siguiente.
func TestPublicMetadata_FirstNodeNeverAnswers_AsksTheNext(t *testing.T) {
	silent, f := listen(t), &fakeNode{}
	startFake(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := publicMetadata(ctx, &controllerv1.ClusterStatusResponse{Brokers: []*controllerv1.Broker{
		{NodeId: "n0", ClientAddr: silent.Addr().String()}, {NodeId: "n1", ClientAddr: f.addr}}}, "", []string{"pedidos"})
	if err != nil || len(resp.GetTopics()) != 1 {
		t.Errorf("metadatos %v, error %v; quiero los de n1", resp, err)
	}
}

// Una líder que no contesta deja sin high watermark sus particiones, no las de
// las demás.
func TestPartitionRows_OneLeaderNeverAnswers_TheOthersHaveHighWatermark(t *testing.T) {
	silent, f := listen(t), &fakeNode{}
	startFake(t, f)
	meta := &pb.GetMetadataResponse{Nodes: []*pb.NodeMetadata{{NodeId: "n0", Address: silent.Addr().String()}, {NodeId: "n1", Address: f.addr}}}
	topic := &pb.TopicMetadata{Topic: "pedidos"}
	for p := range int32(8) { // las siete primeras, de n0
		leader := "n0"
		if p == 7 {
			leader = "n1"
		}
		topic.Partitions = append(topic.Partitions, &pb.PartitionMetadata{Partition: p, LeaderId: leader})
	}
	meta.Topics = []*pb.TopicMetadata{topic}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, unknown := partitionRows(ctx, &controllerv1.DescribeGroupResponse{}, meta, "")
	if len(rows) != 8 || len(unknown) != 7 || rows[0].hw != -1 || rows[7].hw != 50 {
		t.Errorf("filas %+v, sin high watermark %v; quiero solo la 7, con 50", rows, unknown)
	}
}
