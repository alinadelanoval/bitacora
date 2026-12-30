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
	"sync/atomic"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/internal/replica"
	"github.com/alinadelanoval/bitacora/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// LogService implementa el servicio Log del contrato: Produce, Fetch y ListOffsets.
type LogService struct {
	pb.UnimplementedLogServer
	replicas replica.Manager
	limit    writeLimiter
	// fencedEpochs son las peticiones rechazadas por la regla de épocas.
	fencedEpochs atomic.Int64
}

// checkEpoch aplica la regla de épocas de líder y cuenta los rechazos.
func (s *LogService) checkEpoch(p *replica.Partition, epoch int32) error {
	err := p.CheckLeaderEpoch(epoch)
	if err != nil {
		s.fencedEpochs.Add(1)
	}
	return err
}

// EpochRejections es el número de peticiones Produce y Fetch rechazadas por
// traer otra época de líder (FENCED_LEADER_EPOCH o NOT_LEADER) desde que se
// creó el servicio.
func (s *LogService) EpochRejections() int64 { return s.fencedEpochs.Load() }

// NewLogService crea el servicio sobre las réplicas de este nodo.
func NewLogService(replicas replica.Manager) *LogService {
	return &LogService{replicas: replicas}
}

// Produce escribe un lote en la réplica líder de la partición y responde
// según acks: con ACKS_NONE, al aceptar el lote y sin offset (-1); con
// ACKS_LEADER, cuando la líder lo ha escrito, y con ACKS_ALL, cuando lo tienen
// todas las réplicas sincronizadas, con el offset de su primer registro. Si
// timeout_ms vence antes, REQUEST_TIMED_OUT: el lote pudo escribirse.
//
// Un lote con identidad de productor que repite uno de los últimos de ese
// productor no se escribe otra vez: responde DUPLICATE_SEQUENCE con el offset
// del original, cuando el original cumple acks. Uno cuya secuencia no es la
// siguiente responde OUT_OF_ORDER_SEQUENCE sin escribir.
//
// Con el nodo por encima de su máximo de escrituras en espera
// (SetMaxPendingWrites), responde en el acto el estado RESOURCE_EXHAUSTED sin
// escribir.
func (s *LogService) Produce(ctx context.Context, req *pb.ProduceRequest) (*pb.ProduceResponse, error) {
	if !s.limit.acquire(ctx) {
		return nil, s.limit.errOverloaded()
	}
	detached := false // con ACKS_NONE, la escritura suelta su hueco al terminar
	defer func() {
		if !detached {
			s.limit.release()
		}
	}()
	switch {
	case req.Partition == nil,
		req.GetAcks() == pb.Acks_ACKS_UNSPECIFIED,
		req.GetTimeoutMs() <= 0:
		return &pb.ProduceResponse{Error: pb.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	}
	if _, ok := pb.Acks_name[int32(req.GetAcks())]; !ok {
		return &pb.ProduceResponse{Error: pb.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	}
	p, err := s.replicas.Get(req.GetTopic(), req.GetPartition())
	if err == nil {
		err = s.checkEpoch(p, req.GetLeaderEpoch())
	}
	if err != nil {
		return produceError(ctx, err)
	}
	timeout := time.Duration(req.GetTimeoutMs()) * time.Millisecond

	if req.GetAcks() == pb.Acks_ACKS_NONE {
		// El lote se comprueba antes de responder, para que un lote dañado no
		// se dé por aceptado; la escritura sigue sin el productor, que ya no
		// sabrá cómo terminó. No depende del contexto de la llamada, que gRPC
		// cancela al responder.
		if _, err := record.Validate(req.GetRecordBatch()); err != nil {
			return produceError(ctx, err)
		}
		logger := loggerFrom(ctx)
		detached = true
		go func() {
			defer s.limit.release()
			wctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			if _, err := p.Append(wctx, req.GetRecordBatch()); err != nil {
				logger.Warn("escritura con ACKS_NONE fallida", "error", err)
			}
		}()
		return &pb.ProduceResponse{BaseOffset: -1, LogStartOffset: p.Log().LogStartOffset()}, nil
	}

	wctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	write := p.Append
	if req.GetAcks() == pb.Acks_ACKS_ALL {
		write = p.AppendCommitted
	}
	base, err := write(wctx, req.GetRecordBatch())
	if errors.Is(err, storage.ErrDuplicateSequence) {
		// Un reintento de un lote que ya está en el log: el productor lo
		// trata como éxito con el offset del original.
		return &pb.ProduceResponse{Error: pb.ErrorCode_ERROR_CODE_DUPLICATE_SEQUENCE, BaseOffset: base,
			LogStartOffset: p.Log().LogStartOffset()}, nil
	}
	if err != nil {
		return produceError(ctx, err)
	}
	return &pb.ProduceResponse{BaseOffset: base, LogStartOffset: p.Log().LogStartOffset()}, nil
}

// produceError traduce un error de Produce. ctx es el de la llamada: si
// venció el plazo de timeout_ms pero la llamada sigue viva, es
// REQUEST_TIMED_OUT; si el cliente canceló o venció su propio plazo, el estado
// de su contexto.
func produceError(ctx context.Context, err error) (*pb.ProduceResponse, error) {
	switch {
	case errors.Is(err, record.ErrCorrupt):
		return &pb.ProduceResponse{Error: pb.ErrorCode_ERROR_CODE_CORRUPT_MESSAGE}, nil
	case errors.Is(err, record.ErrInvalid):
		return &pb.ProduceResponse{Error: pb.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
		return &pb.ProduceResponse{Error: pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT}, nil
	}
	if code, ok := errorCode(err); ok {
		return &pb.ProduceResponse{Error: code}, nil
	}
	return nil, statusOf(err)
}

// maxFetchBytes acota max_bytes: por encima de 4 MiB, el máximo de un mensaje
// gRPC, el cliente no podría recibir la respuesta y no avanzaría nunca. El
// margen es para los demás campos.
const maxFetchBytes = 4<<20 - 1<<10

// Fetch devuelve lotes completos desde el que contiene offset, hasta
// max_bytes (o maxFetchBytes, si es menor) y por debajo del high watermark. Si no hay registros visibles,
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
	p, err := s.replicas.Get(req.GetTopic(), req.GetPartition())
	if err == nil {
		err = s.checkEpoch(p, req.GetLeaderEpoch())
	}
	if err != nil {
		return fetchError(err)
	}
	log := p.Log()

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
		res, err := log.Read(ctx, req.GetOffset(), min(int(req.GetMaxBytes()), maxFetchBytes), storage.ReadCommitted)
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

// fetchError traduce un error de Fetch. Un lote dañado al leer es un fallo
// del almacenamiento de este nodo, no del cliente: Internal, nunca
// CORRUPT_MESSAGE.
func fetchError(err error) (*pb.FetchResponse, error) {
	if code, ok := errorCode(err); ok {
		return &pb.FetchResponse{Error: code}, nil
	}
	return nil, statusOf(err)
}

// errorCode traduce los errores de dominio comunes a su ErrorCode.
func errorCode(err error) (pb.ErrorCode, bool) {
	switch {
	case errors.Is(err, replica.ErrUnknownTopicOrPartition):
		return pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION, true
	case errors.Is(err, replica.ErrNotLeader):
		return pb.ErrorCode_ERROR_CODE_NOT_LEADER, true
	case errors.Is(err, replica.ErrFencedLeaderEpoch):
		return pb.ErrorCode_ERROR_CODE_FENCED_LEADER_EPOCH, true
	case errors.Is(err, replica.ErrNotEnoughReplicas):
		return pb.ErrorCode_ERROR_CODE_NOT_ENOUGH_REPLICAS, true
	case errors.Is(err, replica.ErrUnconfirmed):
		return pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT, true
	case errors.Is(err, replica.ErrNotReplica):
		return pb.ErrorCode_ERROR_CODE_INVALID_REQUEST, true
	case errors.Is(err, storage.ErrOffsetOutOfRange):
		return pb.ErrorCode_ERROR_CODE_OFFSET_OUT_OF_RANGE, true
	case errors.Is(err, storage.ErrOutOfOrderSequence):
		return pb.ErrorCode_ERROR_CODE_OUT_OF_ORDER_SEQUENCE, true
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
