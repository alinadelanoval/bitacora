package server

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
)

// fsmLog es un MetadataLog sobre una FSM que la prueba alimenta a mano.
type fsmLog struct{ *metadata.FSM }

func (fsmLog) Propose(context.Context, metadata.Command) error { return errors.New("no se usa") }
func (fsmLog) IsController() bool                              { return false }

func applyCmd(t *testing.T, f *metadata.FSM, index uint64, cmd metadata.Command) {
	t.Helper()
	b, err := metadata.Encode(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if res := f.Apply(raft.CommittedEntry{Index: index, Term: 1, Command: b}); res != nil {
		t.Fatalf("Apply(%d): %v", index, res)
	}
}

// withTopics devuelve una FSM con n1–n3 registrados y los temas «a» y «b».
func withTopics(t *testing.T) *metadata.FSM {
	f := metadata.NewFSM()
	for i, n := range []string{"n1", "n2", "n3"} {
		applyCmd(t, f, uint64(i+1), metadata.RegisterBroker{Node: n, Addr: "a-" + n, Incarnation: "i"})
	}
	applyCmd(t, f, 4, metadata.CreateTopic{RequestID: "r1", Topic: "b", Partitions: []metadata.PartitionAssignment{{Replicas: []string{"n2", "n3"}}}})
	applyCmd(t, f, 5, metadata.CreateTopic{RequestID: "r2", Topic: "a", Partitions: []metadata.PartitionAssignment{{Replicas: []string{"n3", "n1"}}}})
	return f
}

// creatorFunc adapta una función a TopicCreator.
type creatorFunc func(context.Context, *pb.CreateTopicRequest) (*pb.CreateTopicResponse, uint64, error)

func (f creatorFunc) CreateTopic(ctx context.Context, r *pb.CreateTopicRequest) (*pb.CreateTopicResponse, uint64, error) {
	return f(ctx, r)
}

func TestAdminGetMetadata_NoTopics_AllTopicsSortedByName(t *testing.T) {
	a := NewAdmin(fsmLog{withTopics(t)}, nil, nil)
	resp, err := a.GetMetadata(t.Context(), &pb.GetMetadataRequest{})
	if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE || len(resp.GetTopics()) != 2 {
		t.Fatalf("GetMetadata = %v, %v", resp, err)
	}
	if resp.GetTopics()[0].GetTopic() != "a" || resp.GetTopics()[1].GetTopic() != "b" {
		t.Errorf("orden = %v; quiero a, b", resp.GetTopics())
	}
	p := resp.GetTopics()[0].GetPartitions()[0]
	if p.GetLeaderId() != "n3" || len(p.GetIsrIds()) != 2 || p.GetReplicaIds()[1] != "n1" {
		t.Errorf("a/0 = %v; quiero líder n3, réplicas n3,n1 e ISR de dos", p)
	}
}

func TestAdminGetMetadata_FencedAndUnfenced_ListsOnlyAvailableNodes(t *testing.T) {
	f := withTopics(t) // n1–n3 registrados: arrancan cercados
	applyCmd(t, f, 6, metadata.UnfenceBroker{Node: "n3", Epoch: 3})
	applyCmd(t, f, 7, metadata.UnfenceBroker{Node: "n1", Epoch: 1})
	a := NewAdmin(fsmLog{f}, nil, nil)
	for _, req := range []*pb.GetMetadataRequest{{}, {Topics: []string{"a"}}} {
		resp, err := a.GetMetadata(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]string{}
		for _, n := range resp.GetNodes() {
			got[n.GetNodeId()] = n.GetAddress()
		}
		want := map[string]string{"n1": "a-n1", "n3": "a-n3"}
		if !reflect.DeepEqual(got, want) || resp.GetNodes()[0].GetNodeId() != "n1" {
			t.Errorf("GetMetadata(%v).nodes = %v; quiero n1 y n3 en orden, sin n2 (cercado)", req.GetTopics(), resp.GetNodes())
		}
	}
}

func TestAdminGetMetadata_UnknownTopic_UnknownTopicOrPartition(t *testing.T) {
	a := NewAdmin(fsmLog{withTopics(t)}, nil, nil)
	resp, err := a.GetMetadata(t.Context(), &pb.GetMetadataRequest{Topics: []string{"a", "nadie"}})
	if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION || len(resp.GetTopics()) != 0 {
		t.Errorf("GetMetadata = %v, %v; quiero UNKNOWN_TOPIC_OR_PARTITION sin temas", resp, err)
	}
}

// CreateTopic no responde hasta que la imagen local llega al índice de la
// respuesta del controlador: un GetMetadata posterior en este nodo ve el
// tema.
func TestAdminCreateTopic_LocalImageBehind_WaitsForAppliedIndex(t *testing.T) {
	f := withTopics(t)
	creator := creatorFunc(func(context.Context, *pb.CreateTopicRequest) (*pb.CreateTopicResponse, uint64, error) {
		go func() {
			time.Sleep(50 * time.Millisecond) // el controlador ya lo aplicó; este nodo, todavía no
			// Fuera de la goroutine de la prueba no se puede llamar a t.Fatal:
			// si la entrada no se aplicara, la comprobación de abajo fallaría.
			b, _ := metadata.Encode(metadata.CreateTopic{RequestID: "r3", Topic: "c", Partitions: []metadata.PartitionAssignment{{Replicas: []string{"n1"}}}})
			f.Apply(raft.CommittedEntry{Index: 6, Term: 1, Command: b})
		}()
		return &pb.CreateTopicResponse{Metadata: &pb.TopicMetadata{Topic: "c"}}, 6, nil
	})
	a := NewAdmin(fsmLog{f}, creator, nil)
	resp, err := a.CreateTopic(t.Context(), &pb.CreateTopicRequest{RequestId: "r3", Topic: "c", Partitions: 1, ReplicationFactor: 1})
	if err != nil || resp.GetMetadata().GetTopic() != "c" {
		t.Fatalf("CreateTopic = %v, %v", resp, err)
	}
	if _, ok := f.Current().Topic("c"); !ok {
		t.Error("respondió antes de que la imagen local tuviera el tema")
	}
}

func TestAdminCreateTopic_NoController_Unavailable(t *testing.T) {
	creator := creatorFunc(func(context.Context, *pb.CreateTopicRequest) (*pb.CreateTopicResponse, uint64, error) {
		return nil, 0, errors.New("sin controlador")
	})
	a := NewAdmin(fsmLog{metadata.NewFSM()}, creator, nil)
	_, err := a.CreateTopic(t.Context(), &pb.CreateTopicRequest{RequestId: "r", Topic: "t", Partitions: 1, ReplicationFactor: 1})
	if status.Code(err) != codes.Unavailable {
		t.Errorf("estado = %v; quiero Unavailable", status.Code(err))
	}
}

func TestAdminInitProducerID_BasicProfile_Unimplemented(t *testing.T) {
	a := NewAdmin(fsmLog{metadata.NewFSM()}, nil, nil)
	if _, err := a.InitProducerId(t.Context(), &pb.InitProducerIdRequest{}); status.Code(err) != codes.Unimplemented {
		t.Errorf("estado = %v; quiero Unimplemented", status.Code(err))
	}
}
