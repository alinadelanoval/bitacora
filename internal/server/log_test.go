package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/internal/replica"
	"github.com/alinadelanoval/bitacora/internal/storage"
	"github.com/alinadelanoval/bitacora/pkg/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const topic = "eventos"

// catalog es un replica.Manager de prueba: los logs de un único tema, todos
// con este nodo como líder.
type catalog []storage.Log

func (c catalog) Get(t string, p int32) (*replica.Partition, error) {
	if t != topic || p < 0 || int(p) >= len(c) {
		return nil, fmt.Errorf("%w: %s/%d", replica.ErrUnknownTopicOrPartition, t, p)
	}
	return replica.NewLeader(c[p], leaderEpoch), nil
}

const leaderEpoch = 3

// countingLog cuenta las lecturas: una espera sin sondeo lee una vez al
// empezar y otra por cada avance del HW, nunca a intervalos.
type countingLog struct {
	storage.Log
	reads atomic.Int64
}

func (c *countingLog) Read(ctx context.Context, offset int64, maxBytes int, iso storage.Isolation) (storage.FetchResult, error) {
	c.reads.Add(1)
	return c.Log.Read(ctx, offset, maxBytes, iso)
}

func openPartition(t *testing.T) *storage.PartitionLog {
	t.Helper()
	l, err := storage.Open(storage.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

// serve arranca un servidor gRPC con el servicio Log sobre parts y devuelve
// un cliente conectado a él.
func serve(t *testing.T, parts replica.Manager) *client.Client {
	t.Helper()
	return serveWith(t, parts)
}

func serveWith(t *testing.T, parts replica.Manager, opts ...grpc.ServerOption) *client.Client {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(opts...)
	pb.RegisterLogServer(srv, NewLogService(parts))
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	c, err := client.Dial(lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func encode(t *testing.T, values ...string) []byte {
	t.Helper()
	recs := make([]record.Record, len(values))
	for i, v := range values {
		recs[i] = record.Record{TimestampMs: 1, Value: []byte(v)}
	}
	b, err := record.Encode(recs, record.NoProducer)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// write añade un lote como líder sin mover el HW.
func write(t *testing.T, l storage.Log, values ...string) {
	t.Helper()
	if _, err := l.AppendAsLeader(context.Background(), encode(t, values...), 1); err != nil {
		t.Fatal(err)
	}
}

// produce añade un lote y lo hace visible: en este sprint, sin réplicas,
// HW = LEO tras cada escritura.
func produce(t *testing.T, l storage.Log, values ...string) {
	t.Helper()
	write(t, l, values...)
	if err := l.SetHighWatermark(l.LogEndOffset()); err != nil {
		t.Fatal(err)
	}
}

func values(recs []record.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = fmt.Sprintf("%d:%s", r.Offset, r.Value)
	}
	return out
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return c
}

func fetchRaw(t *testing.T, c *client.Client, offset int64, maxBytes, maxWaitMs int32) *pb.FetchResponse {
	t.Helper()
	p := int32(0)
	resp, err := c.Log.Fetch(ctx(t), &pb.FetchRequest{Topic: topic, Partition: &p, Offset: offset,
		MaxBytes: maxBytes, MaxWaitMs: maxWaitMs})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestFetch_FromMiddleOfABatch_ReturnsFromThatOffsetToHighWatermark(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	produce(t, l, "a", "b", "c")
	produce(t, l, "d", "e")

	recs, hw, err := c.Fetch(ctx(t), topic, 0, 1, 1<<20, 0)
	if err != nil || hw != 5 {
		t.Fatalf("Fetch: hw %d, err %v", hw, err)
	}
	if got := fmt.Sprint(values(recs)); got != "[1:b 2:c 3:d 4:e]" {
		t.Fatalf("registros %s", got)
	}
	// El servidor devuelve el lote entero que contiene el offset: el cliente
	// descarta el registro 0.
	raw := fetchRaw(t, c, 1, 1<<20, 0)
	if batches, _ := record.Split(raw.GetRecordBatches()); len(batches) != 2 {
		t.Fatalf("%d lotes; se esperaban los dos enteros", len(batches))
	}
}

// Criterio del issue: como mucho max_bytes desde el offset pedido.
func TestFetch_MaxBytes_WholeBatchesWithinTheLimit(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	for i := range 10 {
		produce(t, l, fmt.Sprintf("valor-%d", i))
	}
	size := len(encode(t, "valor-0"))
	maxBytes := int32(size*3 + size/2) // tres lotes y medio

	raw := fetchRaw(t, c, 0, maxBytes, 0)
	if n := len(raw.GetRecordBatches()); n != 3*size {
		t.Fatalf("%d bytes con max_bytes %d; se esperaban 3 lotes de %d", n, maxBytes, size)
	}
	// Leyendo con ese límite se recorre la partición entera, sin huecos.
	var got []string
	for offset := int64(0); offset < 10; {
		recs, _, err := c.Fetch(ctx(t), topic, 0, offset, maxBytes, 0)
		if err != nil || len(recs) == 0 {
			t.Fatalf("Fetch(%d): %d registros, %v", offset, len(recs), err)
		}
		got = append(got, values(recs)...)
		offset = recs[len(recs)-1].Offset + 1
	}
	if len(got) != 10 || got[9] != "9:valor-9" {
		t.Fatalf("lectura completa: %v", got)
	}
}

// Un lote mayor que max_bytes se devuelve entero: si no, el consumidor se
// quedaría atascado en él para siempre.
func TestFetch_FirstBatchLargerThanMaxBytes_ReturnedWhole(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	produce(t, l, string(make([]byte, 5000)))
	produce(t, l, "pequeño")
	raw := fetchRaw(t, c, 0, 100, 0)
	batches, err := record.Split(raw.GetRecordBatches())
	if err != nil || len(batches) != 1 || len(batches[0]) < 5000 {
		t.Fatalf("%d lotes, %v; se esperaba solo el grande, entero", len(batches), err)
	}
}

// Criterio del issue: solo por debajo del HW.
func TestFetch_RecordsAboveHighWatermark_NotReturned(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	produce(t, l, "a")
	produce(t, l, "b")
	write(t, l, "c") // escrito, pero no visible
	write(t, l, "d")

	recs, hw, err := c.Fetch(ctx(t), topic, 0, 0, 1<<20, 0)
	if err != nil || hw != 2 || fmt.Sprint(values(recs)) != "[0:a 1:b]" {
		t.Fatalf("desde 0: %v hw %d err %v", values(recs), hw, err)
	}
	// Entre el HW y el LEO no hay error: todavía no hay nada visible.
	recs, hw, err = c.Fetch(ctx(t), topic, 0, 3, 1<<20, 0)
	if err != nil || len(recs) != 0 || hw != 2 {
		t.Fatalf("desde 3 con HW 2 y LEO 4: %v hw %d err %v", values(recs), hw, err)
	}
}

// Criterio del issue: sin datos nuevos espera hasta max_wait_ms, sin sondeo.
func TestFetch_AtEndWithoutNewRecords_WaitsMaxWaitReadingOnce(t *testing.T) {
	l := &countingLog{Log: openPartition(t)}
	c := serve(t, catalog{l})
	produce(t, l, "a")
	write(t, l, "no visible") // mueve el LEO, no el HW: no debe despertar la espera

	start := time.Now()
	recs, hw, err := c.Fetch(ctx(t), topic, 0, 1, 1<<20, 400)
	elapsed := time.Since(start)
	if err != nil || len(recs) != 0 || hw != 1 {
		t.Fatalf("%v hw %d err %v", values(recs), hw, err)
	}
	if elapsed < 400*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("la espera duró %v con max_wait_ms = 400", elapsed)
	}
	if n := l.reads.Load(); n != 1 {
		t.Fatalf("%d lecturas durante la espera; sin sondeo se lee una sola vez", n)
	}
}

// Criterio del issue: responde en cuanto llegan, por la señal del HW.
func TestFetch_WaitingWhenHighWatermarkAdvances_RespondsAtOnce(t *testing.T) {
	l := &countingLog{Log: openPartition(t)}
	c := serve(t, catalog{l})
	produce(t, l, "a")

	type result struct {
		recs    []record.Record
		err     error
		elapsed time.Duration
	}
	done := make(chan result, 1)
	start := time.Now()
	go func() {
		recs, _, err := c.Fetch(ctx(t), topic, 0, 1, 1<<20, 10_000)
		done <- result{recs, err, time.Since(start)}
	}()
	time.Sleep(200 * time.Millisecond)
	write(t, l, "llega")
	select {
	case r := <-done:
		t.Fatalf("respondió antes de que avanzara el HW: %v %v", values(r.recs), r.err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := l.SetHighWatermark(2); err != nil {
		t.Fatal(err)
	}
	r := <-done
	if r.err != nil || fmt.Sprint(values(r.recs)) != "[1:llega]" {
		t.Fatalf("%v %v", values(r.recs), r.err)
	}
	if r.elapsed > 2*time.Second {
		t.Fatalf("tardó %v en responder tras avanzar el HW", r.elapsed)
	}
	if n := l.reads.Load(); n != 2 {
		t.Fatalf("%d lecturas; se esperaban 2 (al llegar y al avanzar el HW)", n)
	}
}

func TestFetch_ManyWaiters_AllWokenByOneAdvance(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	const waiters = 20
	var wg sync.WaitGroup
	errs := make(chan error, waiters)
	for range waiters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			recs, _, err := c.Fetch(ctx(t), topic, 0, 0, 1<<20, 10_000)
			if err == nil && len(recs) != 1 {
				err = fmt.Errorf("%d registros", len(recs))
			}
			errs <- err
		}()
	}
	time.Sleep(200 * time.Millisecond)
	start := time.Now()
	produce(t, l, "para todos")
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("tardaron %v en despertar", d)
	}
}

func TestFetch_InvalidOrUnknownRequests_ReturnTheirErrorCode(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l, openPartition(t)})
	produce(t, l, "a", "b")
	zero, one, missing := int32(0), int32(1), int32(2)
	cases := []struct {
		name string
		req  *pb.FetchRequest
		want pb.ErrorCode
	}{
		{"sin partición", &pb.FetchRequest{Topic: topic, MaxBytes: 100}, pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"max_bytes = 0", &pb.FetchRequest{Topic: topic, Partition: &zero}, pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"max_bytes negativo", &pb.FetchRequest{Topic: topic, Partition: &zero, MaxBytes: -1}, pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"max_wait_ms negativo", &pb.FetchRequest{Topic: topic, Partition: &zero, MaxBytes: 100, MaxWaitMs: -1}, pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"tema inexistente", &pb.FetchRequest{Topic: "nadie", Partition: &zero, MaxBytes: 100}, pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION},
		{"partición inexistente", &pb.FetchRequest{Topic: topic, Partition: &missing, MaxBytes: 100}, pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION},
		{"más allá del LEO", &pb.FetchRequest{Topic: topic, Partition: &zero, Offset: 3, MaxBytes: 100}, pb.ErrorCode_ERROR_CODE_OFFSET_OUT_OF_RANGE},
		{"offset negativo", &pb.FetchRequest{Topic: topic, Partition: &zero, Offset: -1, MaxBytes: 100}, pb.ErrorCode_ERROR_CODE_OFFSET_OUT_OF_RANGE},
		{"partición vacía, en el LEO", &pb.FetchRequest{Topic: topic, Partition: &one, MaxBytes: 100}, pb.ErrorCode_ERROR_CODE_NONE},
	}
	for _, tc := range cases {
		resp, err := c.Log.Fetch(ctx(t), tc.req)
		if err != nil || resp.GetError() != tc.want {
			t.Errorf("%s: %v (canal: %v); se esperaba %v", tc.name, resp.GetError(), err, tc.want)
		}
	}
}

// Si el cliente se va, la espera termina: no queda una goroutine esperando
// max_wait_ms por nadie.
func TestFetch_CallerCancelsDuringWait_ReturnsAtOnce(t *testing.T) {
	l := openPartition(t)
	svc := NewLogService(catalog{l})
	c, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	p := int32(0)
	start := time.Now()
	_, err := svc.Fetch(c, &pb.FetchRequest{Topic: topic, Partition: &p, MaxBytes: 100, MaxWaitMs: 10_000})
	if status.Code(err) != codes.Canceled || time.Since(start) > 2*time.Second {
		t.Fatalf("err %v tras %v", err, time.Since(start))
	}
}

// Si la partición se cierra (el nodo se apaga), la espera termina con
// Unavailable: es un fallo del servidor, no un error del contrato.
func TestFetch_LogClosedDuringWait_ReturnsUnavailable(t *testing.T) {
	l := openPartition(t)
	c := serve(t, catalog{l})
	time.AfterFunc(100*time.Millisecond, func() { l.Close() })
	start := time.Now()
	_, _, err := c.Fetch(ctx(t), topic, 0, 0, 1<<20, 10_000)
	if status.Code(err) != codes.Unavailable || time.Since(start) > 2*time.Second {
		t.Fatalf("err %v tras %v", err, time.Since(start))
	}
	var ce *client.Error
	if errors.As(err, &ce) {
		t.Fatalf("un cierre no es un error de dominio: %v", err)
	}
}

// Pedir más de lo que cabe en un mensaje gRPC no deja al consumidor parado: la
// respuesta trae los lotes que caben y se sigue leyendo desde ahí.
func TestFetch_MaxBytesAboveTheMessageLimit_StillAdvances(t *testing.T) {
	l := openPartition(t)
	for range 6 {
		produce(t, l, strings.Repeat("x", 1<<20))
	}
	c := serve(t, catalog{l})
	for offset := int64(0); offset < 6; {
		recs, _, err := c.Fetch(ctx(t), topic, 0, offset, math.MaxInt32, 0)
		if err != nil || len(recs) == 0 {
			t.Fatalf("desde %d: %d registros, %v", offset, len(recs), err)
		}
		offset = recs[len(recs)-1].Offset + 1
	}
}
