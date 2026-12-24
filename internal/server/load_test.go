package server

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/replica"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// stalled es una líder con una seguidora en el ISR que nunca copia: las
// escrituras con ACKS_ALL esperan hasta su timeout_ms, como con una seguidora
// pausada.
func stalled(t *testing.T) (*LogService, *replica.Partition) {
	t.Helper()
	p := replica.NewReplicatedLeader(openPartition(t), replica.LeaderConfig{Node: "n1", Epoch: leaderEpoch,
		Replicas: []string{"n1", "n2"}, ISR: []string{"n1", "n2"}, MinISR: 2})
	return NewLogService(only{p}), p
}

func produceReq(t *testing.T, acks pb.Acks, timeoutMs int32, value string) *pb.ProduceRequest {
	zero := int32(0)
	return &pb.ProduceRequest{Topic: topic, Partition: &zero, Acks: acks, TimeoutMs: timeoutMs, RecordBatch: encode(t, value)}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: no ocurrió en 5 s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// Con una seguidora que no copia, las escrituras con ACKS_ALL se acumulan
// hasta el máximo; las demás reciben RESOURCE_EXHAUSTED en el acto y no
// aparecen en el log. Al vencer las que esperaban, el nodo vuelve a admitir.
func TestProduce_PendingWritesAtTheLimit_RestRejectedAtOnceWithoutWriting(t *testing.T) {
	s, p := stalled(t)
	s.SetMaxPendingWrites(3)
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := s.Produce(context.Background(), produceReq(t, pb.Acks_ACKS_ALL, 400, "admitida"))
			if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT {
				t.Errorf("escritura admitida %d: %v, %v; se esperaba REQUEST_TIMED_OUT", i, resp.GetError(), err)
			}
		}()
	}
	waitFor(t, "tres escrituras en espera", func() bool { return s.PendingWrites() == 3 })
	for range 20 {
		start := time.Now()
		_, err := s.Produce(context.Background(), produceReq(t, pb.Acks_ACKS_ALL, 400, "rechazada"))
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("con el nodo lleno: %v; se esperaba RESOURCE_EXHAUSTED", err)
		}
		if d := time.Since(start); d > 50*time.Millisecond {
			t.Fatalf("el rechazo tardó %v", d)
		}
		if n := s.PendingWrites(); n > 3 {
			t.Fatalf("%d escrituras en espera con un máximo de 3", n)
		}
	}
	if leo := p.Log().LogEndOffset(); leo != 3 {
		t.Fatalf("LEO %d: se escribió alguna rechazada", leo)
	}
	if n := s.RejectedWrites(); n != 20 {
		t.Fatalf("%d rechazos contados; se esperaban 20", n)
	}
	wg.Wait()
	if n := s.PendingWrites(); n != 0 {
		t.Fatalf("%d escrituras en espera al terminar todas", n)
	}
	if resp, err := s.Produce(context.Background(), produceReq(t, pb.Acks_ACKS_LEADER, 400, "después")); err != nil ||
		resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("tras la sobrecarga: %v, %v", resp.GetError(), err)
	}
}

// Una escritura con ACKS_NONE sigue ocupando su hueco después de responder,
// mientras se escribe.
func TestProduce_AcksNone_HoldsItsSlotUntilTheWriteEnds(t *testing.T) {
	s := NewLogService(catalog{stuckLog{openPartition(t)}})
	s.SetMaxPendingWrites(1)
	resp, err := s.Produce(context.Background(), produceReq(t, pb.Acks_ACKS_NONE, 300, "sin espera"))
	if err != nil || resp.GetBaseOffset() != -1 {
		t.Fatalf("ACKS_NONE: %v, %v", resp, err)
	}
	if _, err := s.Produce(context.Background(), produceReq(t, pb.Acks_ACKS_NONE, 300, "otra")); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("con la anterior escribiéndose: %v; se esperaba RESOURCE_EXHAUSTED", err)
	}
	waitFor(t, "la escritura termina", func() bool { return s.PendingWrites() == 0 })
}

// Las peticiones que no pasan la validación también salen del recuento.
func TestProduce_RejectedRequests_ReleaseTheirSlot(t *testing.T) {
	s := NewLogService(catalog{openPartition(t)})
	s.SetMaxPendingWrites(1)
	for range 5 {
		resp, err := s.Produce(context.Background(), &pb.ProduceRequest{Topic: topic})
		if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_INVALID_REQUEST {
			t.Fatalf("petición sin partición: %v, %v", resp.GetError(), err)
		}
	}
	if n := s.PendingWrites(); n != 0 {
		t.Fatalf("%d en espera tras peticiones rechazadas", n)
	}
}

// Sin máximo no se rechaza nada.
func TestProduce_NoLimit_NeverRejects(t *testing.T) {
	s, _ := stalled(t)
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.Produce(context.Background(), produceReq(t, pb.Acks_ACKS_ALL, 200, "v")); err != nil {
				t.Errorf("sin límite: %v", err)
			}
		}()
	}
	wg.Wait()
	if s.RejectedWrites() != 0 {
		t.Fatalf("%d rechazos sin límite", s.RejectedWrites())
	}
}

// Una sobrecarga se anota al empezar y al terminar, no en cada rechazo.
func TestWriteLimiter_LogsTheStartAndTheEndOfEachOverload(t *testing.T) {
	var buf bytes.Buffer
	ctx := context.WithValue(context.Background(), loggerKey{}, slog.New(slog.NewTextHandler(&buf, nil)))
	l := writeLimiter{max: 1}
	if !l.acquire(ctx) {
		t.Fatal("la primera no cabe")
	}
	for range 10 {
		if l.acquire(ctx) {
			t.Fatal("cupo una segunda con un máximo de 1")
		}
	}
	l.release()
	if !l.acquire(ctx) {
		t.Fatal("no cabe tras soltar")
	}
	l.acquire(ctx) // otra sobrecarga
	out := buf.String()
	if strings.Count(out, "nodo sobrecargado") != 2 || strings.Count(out, "fin de la sobrecarga") != 1 {
		t.Fatalf("registro:\n%s\nse esperaban dos comienzos y un fin", out)
	}
}

// Cada rechazo por sobrecarga queda en Debug, no en Warn: en una sobrecarga
// son miles.
func TestLogging_OverloadRejection_LoggedAtDebug(t *testing.T) {
	logs := &logBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	intercept := Logging(logger, "n2")
	_, err := intercept(context.Background(), &pb.ProduceRequest{Topic: topic}, &grpc.UnaryServerInfo{FullMethod: "/bitacora.v1.Log/Produce"},
		func(context.Context, any) (any, error) { return nil, status.Error(codes.ResourceExhausted, "lleno") })
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
	lines := logs.lines(t, "rpc")
	if len(lines) != 1 || lines[0]["level"] != "DEBUG" || lines[0]["status"] != "ResourceExhausted" {
		t.Fatalf("líneas %v; se esperaba una en DEBUG con el estado", lines)
	}
}
