package server

import (
	"context"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

// timestampScanBytes es cuánto lee cada paso de la búsqueda por fecha.
const timestampScanBytes = 1 << 20

// ListOffsets devuelve el offset de una posición declarada de la partición,
// en su líder (contrato, «Operaciones»):
//
//   - OFFSET_POSITION_EARLIEST: el primer offset disponible;
//   - OFFSET_POSITION_LATEST: el high watermark, donde empezará a leer quien
//     solo quiera lo nuevo;
//   - OFFSET_POSITION_TIMESTAMP: el primer offset confirmado cuyo registro
//     tenga una marca de tiempo igual o posterior a timestamp_unix_ms, en
//     orden de offset, o -1 si no hay ninguno.
//
// Las marcas de tiempo las pone el productor y no tienen por qué crecer con
// el offset: por eso la búsqueda devuelve el primero que cumple, no el de
// marca más cercana. Recorre el log desde el principio sin índice por tiempo;
// el MaxTimestamp de la cabecera de cada lote permite saltar sin decodificar
// los lotes que no pueden contener la respuesta.
func (s *LogService) ListOffsets(ctx context.Context, req *pb.ListOffsetsRequest) (*pb.ListOffsetsResponse, error) {
	tp := req.GetTopicPartition()
	switch req.GetPosition() {
	case pb.OffsetPosition_OFFSET_POSITION_EARLIEST, pb.OffsetPosition_OFFSET_POSITION_LATEST,
		pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP:
	default:
		return &pb.ListOffsetsResponse{Error: pb.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	}
	if tp == nil {
		return &pb.ListOffsetsResponse{Error: pb.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	}
	p, err := s.replicas.Get(tp.GetTopic(), tp.GetPartition())
	if err != nil {
		return listOffsetsError(err)
	}
	log := p.Log()
	var offset int64
	switch req.GetPosition() {
	case pb.OffsetPosition_OFFSET_POSITION_EARLIEST:
		offset = log.LogStartOffset()
	case pb.OffsetPosition_OFFSET_POSITION_LATEST:
		offset = log.HighWatermark()
	default:
		if offset, err = offsetForTimestamp(ctx, log, req.GetTimestampUnixMs()); err != nil {
			return listOffsetsError(err)
		}
	}
	return &pb.ListOffsetsResponse{Offset: offset}, nil
}

func listOffsetsError(err error) (*pb.ListOffsetsResponse, error) {
	if code, ok := errorCode(err); ok {
		return &pb.ListOffsetsResponse{Error: code}, nil
	}
	return nil, statusOf(err)
}

// offsetForTimestamp busca, por debajo del high watermark, el primer offset
// cuyo registro tenga una marca de tiempo ≥ ts; -1 si no hay ninguno.
func offsetForTimestamp(ctx context.Context, log storage.Log, ts int64) (int64, error) {
	offset := log.LogStartOffset()
	for {
		res, err := log.Read(ctx, offset, timestampScanBytes, storage.ReadCommitted)
		if err != nil {
			return 0, err
		}
		batches, err := record.Split(res.Batches)
		if err != nil {
			return 0, err
		}
		if len(batches) == 0 {
			return -1, nil
		}
		for _, b := range batches {
			h, err := record.ParseHeader(b)
			if err != nil {
				return 0, err
			}
			if h.MaxTimestamp >= ts {
				_, recs, err := record.Decode(b)
				if err != nil {
					return 0, err
				}
				for _, r := range recs {
					// ReadCommitted solo devuelve lotes por debajo del high watermark.
					if r.Offset >= offset && r.TimestampMs >= ts {
						return r.Offset, nil
					}
				}
			}
			offset = h.NextOffset()
		}
		if offset >= res.HighWatermark {
			return -1, nil
		}
	}
}
