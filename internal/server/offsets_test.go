package server

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"testing"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// writeAt añade un lote con las marcas de tiempo dadas, sin mover el HW.
func writeAt(t *testing.T, l storage.Log, timestamps ...int64) {
	t.Helper()
	recs := make([]record.Record, len(timestamps))
	for i, ts := range timestamps {
		recs[i] = record.Record{TimestampMs: ts, Value: []byte("v")}
	}
	b, err := record.Encode(recs, record.NoProducer)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.AppendAsLeader(context.Background(), b, 1); err != nil {
		t.Fatal(err)
	}
}

func listOffsets(t *testing.T, s *LogService, position pb.OffsetPosition, ts int64) *pb.ListOffsetsResponse {
	t.Helper()
	resp, err := s.ListOffsets(context.Background(), &pb.ListOffsetsRequest{
		TopicPartition: &pb.TopicPartition{Topic: topic, Partition: 0}, Position: position, TimestampUnixMs: ts})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// Las tres posiciones sobre lotes de horas conocidas, fuera de orden: la
// búsqueda por fecha da el primero en orden de offset con marca ≥ la pedida,
// salta lotes enteros y no mira lo que está por encima del high watermark.
func TestListOffsets_KnownTimestamps_EarliestLatestAndFirstAtOrAfter(t *testing.T) {
	l := openPartition(t)
	writeAt(t, l, 1000, 1100)       // offsets 0–1
	writeAt(t, l, 5000, 2000, 3000) // 2–4: el primero ya es posterior a todo lo demás
	writeAt(t, l, 4000)             // 5
	if err := l.SetHighWatermark(l.LogEndOffset()); err != nil {
		t.Fatal(err)
	}
	writeAt(t, l, 9000) // 6: sin confirmar
	s := NewLogService(catalog{l})
	cases := []struct {
		name     string
		position pb.OffsetPosition
		ts       int64
		want     int64
	}{
		{"principio", pb.OffsetPosition_OFFSET_POSITION_EARLIEST, 0, 0},
		{"final: el high watermark, no el LEO", pb.OffsetPosition_OFFSET_POSITION_LATEST, 0, 6},
		{"antes de todo", pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP, -5, 0},
		{"exacta", pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP, 1100, 1},
		{"entre dos registros de un lote", pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP, 1050, 1},
		{"el primero en orden de offset, no el más cercano", pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP, 1500, 2},
		{"solo la supera un registro anterior a otros más tempranos", pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP, 4500, 2},
		{"después de todo lo confirmado", pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP, 5001, -1},
		{"solo por encima del high watermark", pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP, 8000, -1},
	}
	for _, c := range cases {
		r := listOffsets(t, s, c.position, c.ts)
		if r.GetError() != pb.ErrorCode_ERROR_CODE_NONE || r.GetOffset() != c.want {
			t.Errorf("%s: %v en %d; se esperaba %d", c.name, r.GetError(), r.GetOffset(), c.want)
		}
	}
}

// Con un log de muchos lotes, la búsqueda lee en pasos y encuentra un
// registro del final.
func TestListOffsets_TimestampBeyondOneReadStep_Found(t *testing.T) {
	l := openPartition(t)
	big := make([]int64, 2000)
	for i := range 60 { // unos 60 lotes de ~70 KB: varias lecturas de 1 MiB
		for j := range big {
			big[j] = int64(i)
		}
		writeAt(t, l, big...)
	}
	writeAt(t, l, 100)
	if err := l.SetHighWatermark(l.LogEndOffset()); err != nil {
		t.Fatal(err)
	}
	s := NewLogService(catalog{l})
	if r := listOffsets(t, s, pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP, 100); r.GetOffset() != 60*2000 {
		t.Fatalf("offset %d, %v; se esperaba %d", r.GetOffset(), r.GetError(), 60*2000)
	}
}

func TestListOffsets_EmptyLog_EarliestAndLatestZeroTimestampMinusOne(t *testing.T) {
	s := NewLogService(catalog{openPartition(t)})
	for position, want := range map[pb.OffsetPosition]int64{pb.OffsetPosition_OFFSET_POSITION_EARLIEST: 0,
		pb.OffsetPosition_OFFSET_POSITION_LATEST: 0, pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP: -1} {
		if r := listOffsets(t, s, position, 0); r.GetOffset() != want {
			t.Errorf("%v: %d; se esperaba %d", position, r.GetOffset(), want)
		}
	}
}

func TestListOffsets_InvalidUnknownOrNotLeader_TheirErrorCode(t *testing.T) {
	s := NewLogService(catalog{openPartition(t)})
	tp := &pb.TopicPartition{Topic: topic, Partition: 0}
	cases := []struct {
		name string
		svc  *LogService
		req  *pb.ListOffsetsRequest
		want pb.ErrorCode
	}{
		{"sin posición", s, &pb.ListOffsetsRequest{TopicPartition: tp}, pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"posición desconocida", s, &pb.ListOffsetsRequest{TopicPartition: tp, Position: 9}, pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"sin partición", s, &pb.ListOffsetsRequest{Position: pb.OffsetPosition_OFFSET_POSITION_LATEST}, pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"partición desconocida", s, &pb.ListOffsetsRequest{TopicPartition: &pb.TopicPartition{Topic: topic, Partition: 3},
			Position: pb.OffsetPosition_OFFSET_POSITION_LATEST}, pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION},
		{"no es la líder", NewLogService(notLeader{}), &pb.ListOffsetsRequest{TopicPartition: tp,
			Position: pb.OffsetPosition_OFFSET_POSITION_LATEST}, pb.ErrorCode_ERROR_CODE_NOT_LEADER},
	}
	for _, c := range cases {
		r, err := c.svc.ListOffsets(context.Background(), c.req)
		if err != nil || r.GetError() != c.want {
			t.Errorf("%s: %v, %v; se esperaba %v", c.name, r.GetError(), err, c.want)
		}
	}
}

// startsAt es un log cuyo primer offset disponible no es 0, como el de una
// partición con retención.
type startsAt struct {
	storage.Log
	start int64
}

func (s startsAt) LogStartOffset() int64 { return s.start }

func TestListOffsets_Earliest_IsTheLogStartOffsetNotZero(t *testing.T) {
	s := NewLogService(catalog{startsAt{openPartition(t), 7}})
	if r := listOffsets(t, s, pb.OffsetPosition_OFFSET_POSITION_EARLIEST, 0); r.GetOffset() != 7 {
		t.Fatalf("EARLIEST: %d; se esperaba 7", r.GetOffset())
	}
}

// Un lote con el CRC correcto y los registros mal formados está en el log: la
// búsqueda por fecha falla con un error, sin tumbar el nodo.
func TestListOffsets_MalformedRecordsInTheLog_ReturnsAnError(t *testing.T) {
	l := openPartition(t)
	b := encode(t, "un valor")
	b[record.HeaderSize] = 0 // longitud del primer registro
	binary.BigEndian.PutUint32(b[17:], crc32.Checksum(b[21:], crc32.MakeTable(crc32.Castagnoli)))
	if _, err := l.AppendAsLeader(context.Background(), b, 1); err != nil {
		t.Fatal(err)
	}
	if err := l.SetHighWatermark(l.LogEndOffset()); err != nil {
		t.Fatal(err)
	}
	_, err := NewLogService(catalog{l}).ListOffsets(context.Background(), &pb.ListOffsetsRequest{
		TopicPartition: &pb.TopicPartition{Topic: topic}, Position: pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP})
	if status.Code(err) != codes.Internal {
		t.Fatalf("%v; se esperaba Internal", err)
	}
}
