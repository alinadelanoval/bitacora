// Package server expone el contrato bitacora.v1 por gRPC: valida cada
// petición, la resuelve con los componentes internos y traduce sus errores a
// los ErrorCode del contrato (docs/contract.md, «Operaciones» y «Errores»).
//
// Los errores de dominio van en el campo error de la respuesta; los estados
// de gRPC quedan para fallos del canal o del servidor (Unavailable al
// cerrarse un log, Internal ante un fallo de almacenamiento).
package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Partitions da el log local de una partición.
//
// Es el punto de extensión hacia el gestor de réplicas: mientras todas las
// particiones son locales basta con un catálogo de logs abiertos, y cuando
// llegue la replicación será quien sepa si este nodo es la líder.
type Partitions interface {
	// Partition devuelve el log de la partición, o ErrUnknownTopicOrPartition.
	Partition(topic string, partition int32) (storage.Log, error)
}

// ErrUnknownTopicOrPartition: el tema o la partición no existen en este nodo.
var ErrUnknownTopicOrPartition = errors.New("tema o partición desconocidos")

// LogService implementa el servicio Log del contrato. Por ahora, Fetch.
type LogService struct {
	pb.UnimplementedLogServer
	partitions Partitions
}

// NewLogService crea el servicio sobre las particiones de este nodo.
func NewLogService(partitions Partitions) *LogService {
	return &LogService{partitions: partitions}
}

// Fetch devuelve lotes completos desde el que contiene offset, hasta
// max_bytes y por debajo del high watermark. Si no hay registros visibles,
// espera hasta max_wait_ms y responde en cuanto el high watermark avanza, sin
// sondear: la espera es sobre el canal HighWatermarkAdvanced del log.
func (s *LogService) Fetch(ctx context.Context, req *pb.FetchRequest) (*pb.FetchResponse, error) {
	switch {
	case req.Partition == nil:
		return &pb.FetchResponse{Error: pb.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	case req.GetMaxBytes() <= 0:
		return &pb.FetchResponse{Error: pb.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	case req.GetMaxWaitMs() < 0:
		return &pb.FetchResponse{Error: pb.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	}
	log, err := s.partitions.Partition(req.GetTopic(), req.GetPartition())
	if err != nil {
		return fetchError(err)
	}

	var timeout <-chan time.Time
	if wait := time.Duration(req.GetMaxWaitMs()) * time.Millisecond; wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		timeout = timer.C
	}
	for {
		// El canal antes de leer: si el HW avanza justo después de la
		// lectura, el canal ya está cerrado y la espera no se lo pierde.
		advanced := log.HighWatermarkAdvanced()
		res, err := log.Read(ctx, req.GetOffset(), int(req.GetMaxBytes()), storage.ReadCommitted)
		if err != nil {
			return fetchError(err)
		}
		if len(res.Batches) > 0 || timeout == nil {
			return fetchResponse(res), nil
		}
		select {
		case <-advanced:
		case <-timeout:
			return fetchResponse(res), nil
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
}

func fetchResponse(res storage.FetchResult) *pb.FetchResponse {
	return &pb.FetchResponse{RecordBatches: res.Batches, HighWatermark: res.HighWatermark,
		LogStartOffset: res.LogStartOffset}
}

func fetchError(err error) (*pb.FetchResponse, error) {
	if code, ok := errorCode(err); ok {
		return &pb.FetchResponse{Error: code}, nil
	}
	return nil, statusOf(err)
}

// errorCode traduce los errores de dominio a su ErrorCode.
func errorCode(err error) (pb.ErrorCode, bool) {
	switch {
	case errors.Is(err, ErrUnknownTopicOrPartition):
		return pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION, true
	case errors.Is(err, storage.ErrOffsetOutOfRange):
		return pb.ErrorCode_ERROR_CODE_OFFSET_OUT_OF_RANGE, true
	}
	return pb.ErrorCode_ERROR_CODE_NONE, false
}

// statusOf traduce un error sin código en el contrato a un estado de gRPC.
func statusOf(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, storage.ErrClosed):
		return status.Error(codes.Unavailable, "la partición se está cerrando")
	}
	return status.Error(codes.Internal, fmt.Sprintf("fallo de almacenamiento: %v", err))
}
