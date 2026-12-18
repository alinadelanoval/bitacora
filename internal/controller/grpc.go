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

// setControllerTrailer añade a la respuesta la dirección del controlador, si
// se conoce.
func setControllerTrailer(ctx context.Context, nc *metadata.NotControllerError) {
	if nc.Addr != "" {
		// Solo falla fuera de una llamada gRPC; dentro de un manejador no puede.
		_ = grpc.SetTrailer(ctx, grpcmd.Pairs(ControllerTrailer, nc.Addr))
	}
}
