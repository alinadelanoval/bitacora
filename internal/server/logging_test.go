package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/auth"
	"github.com/alinadelanoval/bitacora/pkg/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// logBuffer guarda las líneas JSON que escribe slog, para leerlas después.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// lines devuelve las líneas anotadas con msg, decodificadas.
func (b *logBuffer) lines(t *testing.T, msg string) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(b.buf.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("línea de log no JSON %q: %v", line, err)
		}
		if m["msg"] == msg {
			out = append(out, m)
		}
	}
	return out
}

func serveLogged(t *testing.T, parts catalog) (*client.Client, *logBuffer) {
	t.Helper()
	logs := &logBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return serveWith(t, parts, grpc.UnaryInterceptor(Logging(logger, "n2"))), logs
}

// Criterio del issue: request_id, nodo, tema y partición en los logs.
func TestLogging_Produce_LineHasRequestIDNodeTopicAndPartition(t *testing.T) {
	c, logs := serveLogged(t, catalog{openPartition(t), openPartition(t)})
	p := int32(1)
	var header metadata.MD
	callCtx := metadata.AppendToOutgoingContext(ctx(t), RequestIDHeader, "prod-42")
	if _, err := c.Log.Produce(callCtx, &pb.ProduceRequest{Topic: topic, Partition: &p, Acks: pb.Acks_ACKS_ALL,
		TimeoutMs: 5000, RecordBatch: encode(t, "x")}, grpc.Header(&header)); err != nil {
		t.Fatal(err)
	}
	if got := header.Get(RequestIDHeader); len(got) != 1 || got[0] != "prod-42" {
		t.Fatalf("cabecera de la respuesta: %v", got)
	}
	lines := logs.lines(t, "rpc")
	if len(lines) != 1 {
		t.Fatalf("%d líneas", len(lines))
	}
	l := lines[0]
	want := map[string]any{"request_id": "prod-42", "node": "n2", "topic": topic, "partition": float64(1),
		"method": "/bitacora.v1.Log/Produce", "level": "DEBUG"}
	for k, v := range want {
		if l[k] != v {
			t.Errorf("%s = %v; se esperaba %v (línea %v)", k, l[k], v, l)
		}
	}
	if _, ok := l["duration"]; !ok {
		t.Errorf("sin duración: %v", l)
	}
}

// Sin request_id del cliente, el servidor crea uno y lo devuelve; una
// partición ausente no se anota como 0, y un error de dominio sube a Info.
func TestLogging_WithoutRequestIDOrPartition_GeneratesIDAndOmitsPartition(t *testing.T) {
	c, logs := serveLogged(t, catalog{openPartition(t)})
	var header metadata.MD
	resp, err := c.Log.Fetch(ctx(t), &pb.FetchRequest{Topic: topic, MaxBytes: 100}, grpc.Header(&header))
	if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_INVALID_REQUEST {
		t.Fatalf("%v %v", resp.GetError(), err)
	}
	id := header.Get(RequestIDHeader)
	if len(id) != 1 || !regexp.MustCompile(`^[0-9a-f]{16}$`).MatchString(id[0]) {
		t.Fatalf("request_id generado: %v", id)
	}
	l := logs.lines(t, "rpc")[0]
	if l["request_id"] != id[0] || l["topic"] != topic || l["level"] != "INFO" ||
		l["error_code"] != "ERROR_CODE_INVALID_REQUEST" {
		t.Fatalf("línea %v", l)
	}
	if _, ok := l["partition"]; ok {
		t.Fatalf("anotó una partición que la petición no traía: %v", l)
	}
}

// Dos llamadas sin request_id reciben identificadores distintos.
func TestLogging_TwoCalls_DistinctGeneratedIDs(t *testing.T) {
	c, logs := serveLogged(t, catalog{openPartition(t)})
	for range 2 {
		if _, _, err := c.Fetch(ctx(t), topic, 0, 0, 100, 0); err != nil {
			t.Fatal(err)
		}
	}
	lines := logs.lines(t, "rpc")
	if len(lines) != 2 || lines[0]["request_id"] == lines[1]["request_id"] {
		t.Fatalf("líneas %v", lines)
	}
}

// Con el interceptor de internal/auth delante, la línea lleva el principal
// que hizo la llamada.
func TestLogging_AfterAuthorizer_LineHasThePrincipal(t *testing.T) {
	const token = "t-informes-0b1c"
	path := filepath.Join(t.TempDir(), "tokens.json")
	data := fmt.Sprintf(`{"principals":[{"name":"svc-informes","role":"consumer","token_sha256":%q}]}`, auth.HashToken(token))
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	tokens, err := auth.LoadTokens(path, "token-de-cluster-de-la-prueba")
	if err != nil {
		t.Fatal(err)
	}
	logs := &logBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	authz := auth.NewAuthorizer(tokens, logger)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(authz.Unary(), Logging(logger, "n3")))
	pb.RegisterLogServer(srv, NewLogService(catalog{openPartition(t)}))
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	c, err := client.Dial(lis.Addr().String(), client.WithToken(token))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })

	if _, _, err := c.Fetch(ctx(t), topic, 0, 0, 100, 0); err != nil {
		t.Fatal(err)
	}
	lines := logs.lines(t, "rpc")
	if len(lines) != 1 || lines[0]["principal"] != "svc-informes" || lines[0]["node"] != "n3" {
		t.Fatalf("líneas %v", lines)
	}
	if strings.Contains(logs.buf.String(), token) {
		t.Fatal("el log contiene el token")
	}
}
