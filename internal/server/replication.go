package server

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/replica"
)

// ReplicationService atiende el servicio interno Replication: las réplicas
// seguidoras de otros nodos piden aquí lo que les falta del log de las
// particiones que este nodo lidera.
type ReplicationService struct {
	pb.UnimplementedReplicationServer
	replicas replica.Manager
}

// NewReplicationService crea el servicio sobre las réplicas de este nodo.
func NewReplicationService(replicas replica.Manager) *ReplicationService {
	return &ReplicationService{replicas: replicas}
}

// ReplicaFetch atiende un stream de una seguidora: por cada petición responde
// con los lotes desde fetch_offset, el high watermark y la época de la líder.
// Si la seguidora ya lo tiene todo, la respuesta espera hasta
// replica.FetchMaxWait a que la líder escriba algo más. Los rechazos van en el
// ErrorCode de la respuesta y el stream sigue abierto; un fallo sin código lo
// termina.
func (s *ReplicationService) ReplicaFetch(stream grpc.BidiStreamingServer[pb.ReplicaFetchRequest, pb.ReplicaFetchResponse]) error {
	ctx := stream.Context()
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		resp, err := s.fetch(stream, req)
		if err != nil {
			return statusOf(err)
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return statusOf(ctx.Err())
		}
	}
}

// fetch atiende una petición del stream.
func (s *ReplicationService) fetch(stream grpc.ServerStream, req *pb.ReplicaFetchRequest) (*pb.ReplicaFetchResponse, error) {
	if req.GetFollowerId() == "" || req.GetMaxBytes() <= 0 || req.GetFetchOffset() < 0 {
		return &pb.ReplicaFetchResponse{Error: pb.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	}
	p, err := s.replicas.Get(req.GetTopic(), req.GetPartition())
	if err != nil {
		return replicaFetchError(err)
	}
	res, err := p.ReplicaFetch(stream.Context(), replica.FetchRequest{
		Follower: req.GetFollowerId(), LeaderEpoch: req.GetLeaderEpoch(), Offset: req.GetFetchOffset(),
		MaxBytes: int(req.GetMaxBytes()), MaxWait: replica.FetchMaxWait,
	})
	if err != nil {
		return replicaFetchError(err)
	}
	return &pb.ReplicaFetchResponse{
		RecordBatches: res.Batches, HighWatermark: res.HighWatermark, LeaderEpoch: p.LeaderEpoch(),
	}, nil
}

// OffsetForLeaderEpoch dice a una seguidora dónde termina en esta líder la
// época que pide (su última): la seguidora trunca ahí, y no en su high
// watermark, para no borrar registros confirmados que la líder también
// tiene. Con current_leader_epoch, solo responde la líder de esa época: el log
// de una anterior aún puede cambiar antes de que la seguidora empiece a
// copiar. Una época negativa no identifica ninguna y es INVALID_REQUEST; si
// esta líder no sabe responder, la respuesta lleva -1 y -1.
func (s *ReplicationService) OffsetForLeaderEpoch(_ context.Context, req *pb.OffsetForLeaderEpochRequest) (*pb.OffsetForLeaderEpochResponse, error) {
	if req.GetLeaderEpoch() < 0 {
		return &pb.OffsetForLeaderEpochResponse{Error: pb.ErrorCode_ERROR_CODE_INVALID_REQUEST, LeaderEpoch: -1, EndOffset: -1}, nil
	}
	p, err := s.replicas.Get(req.GetTopic(), req.GetPartition())
	var epoch int32
	var end int64
	if err == nil {
		err = p.CheckLeaderEpoch(req.GetCurrentLeaderEpoch())
	}
	if err == nil {
		epoch, end, err = p.EndOffsetForEpoch(req.GetLeaderEpoch())
	}
	if err != nil {
		if code, ok := errorCode(err); ok {
			return &pb.OffsetForLeaderEpochResponse{Error: code, LeaderEpoch: -1, EndOffset: -1}, nil
		}
		return nil, statusOf(err)
	}
	return &pb.OffsetForLeaderEpochResponse{LeaderEpoch: epoch, EndOffset: end}, nil
}

// replicaFetchError traduce un rechazo a su ErrorCode; lo demás se devuelve
// como error.
func replicaFetchError(err error) (*pb.ReplicaFetchResponse, error) {
	if code, ok := errorCode(err); ok {
		return &pb.ReplicaFetchResponse{Error: code}, nil
	}
	return nil, err
}
