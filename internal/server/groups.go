package server

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ctlpb "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/controller"
	"github.com/alinadelanoval/bitacora/internal/coordinator"
	"github.com/alinadelanoval/bitacora/internal/group"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// Groups es el servicio público bitacora.v1.Groups: lleva cada petición al
// controlador activo, sea cual sea el nodo que la recibe.
type Groups struct {
	pb.UnimplementedGroupsServer
	fwd *controller.Forwarder
}

// NewGroups devuelve el servicio que reenvía con fwd.
func NewGroups(fwd *controller.Forwarder) *Groups { return &Groups{fwd: fwd} }

// Heartbeat reenvía un latido.
func (g *Groups) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	return controller.Route(ctx, g.fwd, func(ctx context.Context, c grpc.ClientConnInterface) (*pb.HeartbeatResponse, error) {
		r, err := ctlpb.NewGroupCoordinatorClient(c).GroupHeartbeat(ctx, &ctlpb.GroupHeartbeatRequest{Request: req})
		return r.GetResponse(), err
	})
}

// CommitOffsets reenvía una confirmación de progreso.
func (g *Groups) CommitOffsets(ctx context.Context, req *pb.CommitOffsetsRequest) (*pb.CommitOffsetsResponse, error) {
	return controller.Route(ctx, g.fwd, func(ctx context.Context, c grpc.ClientConnInterface) (*pb.CommitOffsetsResponse, error) {
		r, err := ctlpb.NewGroupCoordinatorClient(c).CommitGroupOffsets(ctx, &ctlpb.CommitGroupOffsetsRequest{Request: req})
		return r.GetResponse(), err
	})
}

// FetchCommittedOffsets reenvía una consulta de progreso.
func (g *Groups) FetchCommittedOffsets(ctx context.Context, req *pb.FetchCommittedOffsetsRequest) (*pb.FetchCommittedOffsetsResponse, error) {
	return controller.Route(ctx, g.fwd, func(ctx context.Context, c grpc.ClientConnInterface) (*pb.FetchCommittedOffsetsResponse, error) {
		r, err := ctlpb.NewGroupCoordinatorClient(c).FetchGroupOffsets(ctx, &ctlpb.FetchGroupOffsetsRequest{Request: req})
		return r.GetResponse(), err
	})
}

// ResetGroupOffsets reenvía el cambio de posición de un grupo. Es una operación
// del servicio Admin, que la llama.
func (g *Groups) ResetGroupOffsets(ctx context.Context, req *pb.ResetGroupOffsetsRequest) (*pb.ResetGroupOffsetsResponse, error) {
	return controller.Route(ctx, g.fwd, func(ctx context.Context, c grpc.ClientConnInterface) (*pb.ResetGroupOffsetsResponse, error) {
		r, err := ctlpb.NewGroupCoordinatorClient(c).ResetGroupOffsets(ctx, &ctlpb.ResetGroupOffsetsRequest{Request: req})
		return r.GetResponse(), err
	})
}

// Coordination es el servicio interno GroupCoordinator: atiende las operaciones
// de grupo que reenvían los nodos. Si este nodo no es el controlador, responde
// ERROR_CODE_NOT_CONTROLLER sin cambiar nada.
type Coordination struct {
	ctlpb.UnimplementedGroupCoordinatorServer
	c *coordinator.Coordinator
}

// NewCoordination devuelve el servicio que atiende con c.
func NewCoordination(c *coordinator.Coordinator) *Coordination { return &Coordination{c: c} }

// GroupHeartbeat atiende un latido.
func (s *Coordination) GroupHeartbeat(ctx context.Context, in *ctlpb.GroupHeartbeatRequest) (*ctlpb.GroupHeartbeatResponse, error) {
	req := in.GetRequest()
	a, err := s.c.Heartbeat(ctx, req.GetGroupId(), req.GetMemberId(), req.GetMemberEpoch(), req.GetTopics(),
		partitionsOf(req.GetOwnedPartitions()))
	code, err := groupError(err)
	if err != nil {
		return nil, err
	}
	resp := &pb.HeartbeatResponse{Error: code}
	if code == pb.ErrorCode_ERROR_CODE_NONE {
		resp.MemberEpoch, resp.GroupEpoch = a.MemberEpoch, a.GroupEpoch
		resp.HeartbeatIntervalMs = int32(s.c.HeartbeatInterval().Milliseconds())
		resp.Assignment, resp.Pending = assignmentOf(a.Usable), assignmentOf(a.Pending)
	}
	return &ctlpb.GroupHeartbeatResponse{Response: resp}, nil
}

// CommitGroupOffsets guarda el progreso que confirma un miembro.
func (s *Coordination) CommitGroupOffsets(ctx context.Context, in *ctlpb.CommitGroupOffsetsRequest) (*ctlpb.CommitGroupOffsetsResponse, error) {
	req := in.GetRequest()
	code, err := groupError(s.c.CommitOffsets(ctx, req.GetGroupId(), req.GetMemberId(), req.GetMemberEpoch(),
		offsetsOf(req.GetOffsets())))
	if err != nil {
		return nil, err
	}
	return &ctlpb.CommitGroupOffsetsResponse{Response: &pb.CommitOffsetsResponse{Error: code}}, nil
}

// FetchGroupOffsets devuelve el progreso de un grupo.
func (s *Coordination) FetchGroupOffsets(_ context.Context, in *ctlpb.FetchGroupOffsetsRequest) (*ctlpb.FetchGroupOffsetsResponse, error) {
	req := in.GetRequest()
	offsets, err := s.c.CommittedOffsets(req.GetGroupId(), partitionsOf(req.GetTopicPartitions()))
	code, err := groupError(err)
	if err != nil {
		return nil, err
	}
	resp := &pb.FetchCommittedOffsetsResponse{Error: code}
	for _, o := range offsets {
		resp.Offsets = append(resp.Offsets, &pb.CommittedOffset{TopicPartition: topicPartition(o.Partition), NextOffset: o.Next})
	}
	return &ctlpb.FetchGroupOffsetsResponse{Response: resp}, nil
}

// ResetGroupOffsets fija la posición de un grupo vacío.
func (s *Coordination) ResetGroupOffsets(ctx context.Context, in *ctlpb.ResetGroupOffsetsRequest) (*ctlpb.ResetGroupOffsetsResponse, error) {
	req := in.GetRequest()
	code, err := groupError(s.c.ResetOffsets(ctx, req.GetGroupId(), offsetsOf(req.GetOffsets())))
	if err != nil {
		return nil, err
	}
	return &ctlpb.ResetGroupOffsetsResponse{Response: &pb.ResetGroupOffsetsResponse{Error: code}}, nil
}

// groupError traduce un error del coordinador: a un código del contrato si es
// de dominio o, si no se conoce el resultado, al estado gRPC UNAVAILABLE, que
// hace que el nodo que reenvió la petición la repita.
func groupError(err error) (pb.ErrorCode, error) {
	var nc *metadata.NotControllerError
	switch {
	case err == nil:
		return pb.ErrorCode_ERROR_CODE_NONE, nil
	case errors.As(err, &nc):
		return pb.ErrorCode_ERROR_CODE_NOT_CONTROLLER, nil
	case errors.Is(err, coordinator.ErrInvalidRequest), errors.Is(err, metadata.ErrCommandTooLarge):
		return pb.ErrorCode_ERROR_CODE_INVALID_REQUEST, nil
	case errors.Is(err, coordinator.ErrGroupNotEmpty):
		return pb.ErrorCode_ERROR_CODE_GROUP_NOT_EMPTY, nil
	case errors.Is(err, group.ErrUnknownMember):
		return pb.ErrorCode_ERROR_CODE_UNKNOWN_MEMBER, nil
	case errors.Is(err, group.ErrStaleEpoch):
		return pb.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION, nil
	}
	return pb.ErrorCode_ERROR_CODE_NONE, status.Error(codes.Unavailable, err.Error())
}

func topicPartition(p group.Partition) *pb.TopicPartition {
	return &pb.TopicPartition{Topic: p.Topic, Partition: p.Index}
}

func assignmentOf(parts []group.Partition) *pb.Assignment {
	a := &pb.Assignment{}
	for _, p := range parts {
		a.Partitions = append(a.Partitions, topicPartition(p))
	}
	return a
}

func partitionsOf(in []*pb.TopicPartition) []group.Partition {
	out := make([]group.Partition, len(in))
	for i, p := range in {
		out[i] = group.Partition{Topic: p.GetTopic(), Index: p.GetPartition()}
	}
	return out
}

func offsetsOf(in []*pb.OffsetCommit) []metadata.PartitionOffset {
	out := make([]metadata.PartitionOffset, len(in))
	for i, o := range in {
		tp := o.GetTopicPartition()
		out[i] = metadata.PartitionOffset{Partition: group.Partition{Topic: tp.GetTopic(), Index: tp.GetPartition()}, Next: o.GetNextOffset()}
	}
	return out
}
