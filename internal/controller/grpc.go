package controller

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcmd "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
)

// ControllerTrailer es la clave del trailer gRPC donde un nodo que responde
// ERROR_CODE_NOT_CONTROLLER pone la dirección para clientes del controlador,
// si la conoce.
const ControllerTrailer = "bitacora-controller"

// GRPCServer expone un Controller como el servicio interno
// bitacora.controller.v1.Controller.
type GRPCServer struct {
	controllerv1.UnimplementedControllerServer
	c      *Controller
	ml     metadata.MetadataLog
	status func() raft.Status
}

// NewGRPCServer devuelve el servicio que atiende con c. ml y status son los
// mismos que recibió c, y sirven para ClusterStatus.
func NewGRPCServer(c *Controller, ml metadata.MetadataLog, status func() raft.Status) *GRPCServer {
	return &GRPCServer{c: c, ml: ml, status: status}
}

// Register registra el servicio en srv.
func (s *GRPCServer) Register(srv *grpc.Server) {
	controllerv1.RegisterControllerServer(srv, s)
}

// RegisterBroker atiende el registro de un nodo.
func (s *GRPCServer) RegisterBroker(ctx context.Context, req *controllerv1.RegisterBrokerRequest) (*controllerv1.RegisterBrokerResponse, error) {
	epoch, err := s.c.Register(ctx, req.GetNodeId(), req.GetClientAddr(), req.GetIncarnationId())
	var nc *metadata.NotControllerError
	switch {
	case err == nil:
		return &controllerv1.RegisterBrokerResponse{BrokerEpoch: epoch}, nil
	case errors.As(err, &nc):
		setControllerTrailer(ctx, nc)
		return &controllerv1.RegisterBrokerResponse{Error: bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER, ControllerId: nc.Leader}, nil
	case errors.Is(err, ErrInvalidRequest), errors.Is(err, ErrDuplicateRegistration):
		return &controllerv1.RegisterBrokerResponse{Error: bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	case errors.Is(err, metadata.ErrResultUnknown), ctx.Err() != nil:
		return &controllerv1.RegisterBrokerResponse{Error: bitacorav1.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT}, nil
	default:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
}

// BrokerHeartbeat atiende el heartbeat de un nodo.
func (s *GRPCServer) BrokerHeartbeat(ctx context.Context, req *controllerv1.BrokerHeartbeatRequest) (*controllerv1.BrokerHeartbeatResponse, error) {
	fenced, err := s.c.Heartbeat(ctx, req.GetNodeId(), req.GetBrokerEpoch(), req.GetAppliedIndex())
	var nc *metadata.NotControllerError
	switch {
	case err == nil:
		return &controllerv1.BrokerHeartbeatResponse{Fenced: fenced}, nil
	case errors.As(err, &nc):
		setControllerTrailer(ctx, nc)
		return &controllerv1.BrokerHeartbeatResponse{Error: bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER, ControllerId: nc.Leader}, nil
	case errors.Is(err, ErrStaleBroker):
		return &controllerv1.BrokerHeartbeatResponse{Error: bitacorav1.ErrorCode_ERROR_CODE_UNKNOWN_MEMBER, Fenced: true}, nil
	default:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
}

// ClusterStatus devuelve los metadatos tal como los ve este nodo.
func (s *GRPCServer) ClusterStatus(context.Context, *controllerv1.ClusterStatusRequest) (*controllerv1.ClusterStatusResponse, error) {
	st := s.status()
	img := s.ml.Current()
	resp := &controllerv1.ClusterStatusResponse{
		NodeId: string(st.ID), Role: st.Role.String(), Term: st.Term, LeaderId: string(st.Leader),
		IsController: s.ml.IsController(), AppliedIndex: img.Index(),
	}
	for _, b := range img.Brokers() {
		resp.Brokers = append(resp.Brokers, &controllerv1.Broker{
			NodeId: b.Node, ClientAddr: b.Addr, BrokerEpoch: b.Epoch, Fenced: b.Fenced,
		})
	}
	return resp, nil
}

// CreateTopic atiende una petición de CreateTopic reenviada por un nodo.
func (s *GRPCServer) CreateTopic(ctx context.Context, req *controllerv1.CreateTopicRequest) (*controllerv1.CreateTopicResponse, error) {
	r := req.GetRequest()
	t, applied, err := s.c.CreateTopic(ctx, r.GetRequestId(), r.GetTopic(), r.GetPartitions(), r.GetReplicationFactor())
	code := func(c bitacorav1.ErrorCode) *controllerv1.CreateTopicResponse {
		return &controllerv1.CreateTopicResponse{Response: &bitacorav1.CreateTopicResponse{Error: c}}
	}
	var nc *metadata.NotControllerError
	switch {
	case err == nil:
		return &controllerv1.CreateTopicResponse{
			Response:     &bitacorav1.CreateTopicResponse{Metadata: TopicMetadata(t)},
			AppliedIndex: applied,
		}, nil
	case errors.As(err, &nc):
		setControllerTrailer(ctx, nc)
		resp := code(bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER)
		resp.ControllerId = nc.Leader
		return resp, nil
	case errors.Is(err, ErrInvalidRequest):
		return code(bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST), nil
	case errors.Is(err, ErrInvalidReplicationFactor):
		return code(bitacorav1.ErrorCode_ERROR_CODE_INVALID_REPLICATION_FACTOR), nil
	case errors.Is(err, ErrTopicExists):
		return code(bitacorav1.ErrorCode_ERROR_CODE_TOPIC_ALREADY_EXISTS), nil
	case errors.Is(err, metadata.ErrResultUnknown), ctx.Err() != nil:
		return code(bitacorav1.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT), nil
	default:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
}

// TopicMetadata devuelve la fila t de la imagen como metadatos del contrato.
func TopicMetadata(t metadata.Topic) *bitacorav1.TopicMetadata {
	out := &bitacorav1.TopicMetadata{Topic: t.Name}
	for _, p := range t.Partitions {
		out.Partitions = append(out.Partitions, partitionMetadata(p))
	}
	return out
}

// partitionMetadata devuelve la partición p de la imagen como metadatos del
// contrato.
func partitionMetadata(p metadata.Partition) *bitacorav1.PartitionMetadata {
	return &bitacorav1.PartitionMetadata{
		Partition: p.Index, LeaderId: p.Leader, LeaderEpoch: p.LeaderEpoch,
		ReplicaIds: p.Replicas, IsrIds: p.ISR,
	}
}

// ElectLeader atiende una petición de cambio de líder de una partición.
func (s *GRPCServer) ElectLeader(ctx context.Context, req *controllerv1.ElectLeaderRequest) (*controllerv1.ElectLeaderResponse, error) {
	if req.GetTopic() == "" || req.GetLeaderId() == "" {
		return &controllerv1.ElectLeaderResponse{Error: bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	}
	p, applied, err := s.c.ElectLeader(ctx, req.GetTopic(), req.GetPartition(), req.GetLeaderId())
	code := func(c bitacorav1.ErrorCode) *controllerv1.ElectLeaderResponse {
		return &controllerv1.ElectLeaderResponse{Error: c}
	}
	var nc *metadata.NotControllerError
	switch {
	case err == nil:
		return &controllerv1.ElectLeaderResponse{Partition: partitionMetadata(p), AppliedIndex: applied}, nil
	case errors.As(err, &nc):
		setControllerTrailer(ctx, nc)
		resp := code(bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER)
		resp.ControllerId = nc.Leader
		return resp, nil
	case errors.Is(err, ErrUnknownPartition):
		return code(bitacorav1.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION), nil
	case errors.Is(err, ErrIneligibleLeader):
		return code(bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST), nil
	case errors.Is(err, metadata.ErrResultUnknown), ctx.Err() != nil:
		return code(bitacorav1.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT), nil
	default:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
}

// AlterPartition atiende el cambio de ISR que pide la líder de una partición.
func (s *GRPCServer) AlterPartition(ctx context.Context, req *controllerv1.AlterPartitionRequest) (*controllerv1.AlterPartitionResponse, error) {
	if req.GetTopic() == "" || req.GetLeaderId() == "" || len(req.GetIsrIds()) == 0 {
		return &controllerv1.AlterPartitionResponse{Error: bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	}
	p, err := s.c.AlterPartition(ctx, AlterPartitionRequest{Topic: req.GetTopic(), Partition: req.GetPartition(),
		Leader: req.GetLeaderId(), LeaderEpoch: req.GetLeaderEpoch(), PartitionEpoch: req.GetPartitionEpoch(),
		ISR: req.GetIsrIds()})
	resp := &controllerv1.AlterPartitionResponse{}
	if p.Leader != "" || len(p.Replicas) > 0 {
		resp.Partition = partitionMetadata(p)
	}
	var nc *metadata.NotControllerError
	switch {
	case err == nil:
	case errors.As(err, &nc):
		setControllerTrailer(ctx, nc)
		resp.Error, resp.ControllerId = bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER, nc.Leader
	case errors.Is(err, ErrUnknownPartition):
		resp.Error = bitacorav1.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION
	case errors.Is(err, ErrStaleLeader):
		resp.Error = bitacorav1.ErrorCode_ERROR_CODE_FENCED_LEADER_EPOCH
	case errors.Is(err, ErrStalePartitionEpoch):
		resp.Error = bitacorav1.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION
	case errors.Is(err, ErrInvalidISR):
		resp.Error = bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST
	case errors.Is(err, metadata.ErrResultUnknown), ctx.Err() != nil:
		resp.Error = bitacorav1.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT
	default:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return resp, nil
}

// InitProducerId atiende una petición de identidad reenviada por un nodo. Un
// resultado desconocido es UNAVAILABLE, que hace que ese nodo la repita.
func (s *GRPCServer) InitProducerId(ctx context.Context, req *controllerv1.InitProducerIdRequest) (*controllerv1.InitProducerIdResponse, error) {
	id, err := s.c.InitProducerID(ctx, req.GetRequest().GetRequestId())
	resp := &bitacorav1.InitProducerIdResponse{ProducerId: id}
	var nc *metadata.NotControllerError
	switch {
	case err == nil:
	case errors.As(err, &nc):
		resp.Error = bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER
	case errors.Is(err, ErrInvalidRequest):
		resp.Error = bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST
	default:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &controllerv1.InitProducerIdResponse{Response: resp}, nil
}

// setControllerTrailer añade a la respuesta la dirección del controlador, si
// se conoce.
func setControllerTrailer(ctx context.Context, nc *metadata.NotControllerError) {
	if nc.Addr != "" {
		// Solo falla fuera de una llamada gRPC; dentro de un manejador no puede.
		_ = grpc.SetTrailer(ctx, grpcmd.Pairs(ControllerTrailer, nc.Addr))
	}
}
