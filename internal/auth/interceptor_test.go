package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	raftv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/raft/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Tokens de prueba de cada principal.
const (
	producerToken = "t-produce-1f2e"
	consumerToken = "t-consume-9a8b"
	adminToken    = "t-admin-77c1"
)

// Servicios falsos que cuentan sus llamadas: si una llamada rechazada no llega
// al servicio, el estado que protege no cambia.

type fakeLog struct {
	pb.UnimplementedLogServer
	produced atomic.Int64
	seen     chan Principal
}

func (f *fakeLog) Produce(ctx context.Context, _ *pb.ProduceRequest) (*pb.ProduceResponse, error) {
	f.produced.Add(1)
	p, _ := FromContext(ctx)
	f.seen <- p
	return &pb.ProduceResponse{BaseOffset: 7}, nil
}

type fakeAdmin struct {
	pb.UnimplementedAdminServer
	created atomic.Int64
}

func (f *fakeAdmin) CreateTopic(_ context.Context, req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	if req.GetTopic() == "existe" {
		return &pb.CreateTopicResponse{Error: pb.ErrorCode_ERROR_CODE_TOPIC_ALREADY_EXISTS}, nil
	}
	f.created.Add(1)
	return &pb.CreateTopicResponse{}, nil
}

type fakeController struct {
	controllerv1.UnimplementedControllerServer
	registered atomic.Int64
}

func (f *fakeController) RegisterBroker(context.Context, *controllerv1.RegisterBrokerRequest) (*controllerv1.RegisterBrokerResponse, error) {
	f.registered.Add(1)
	return &controllerv1.RegisterBrokerResponse{}, nil
}

func (f *fakeController) ClusterStatus(context.Context, *controllerv1.ClusterStatusRequest) (*controllerv1.ClusterStatusResponse, error) {
	return &controllerv1.ClusterStatusResponse{NodeId: "n1"}, nil
}

type fakeRaft struct {
	raftv1.UnimplementedRaftServer
	appended atomic.Int64
}

func (f *fakeRaft) AppendEntries(context.Context, *raftv1.AppendEntriesRequest) (*raftv1.AppendEntriesResponse, error) {
	f.appended.Add(1)
	return &raftv1.AppendEntriesResponse{}, nil
}

type fakeReplication struct {
	pb.UnimplementedReplicationServer
	streams atomic.Int64
}

func (f *fakeReplication) ReplicaFetch(s grpc.BidiStreamingServer[pb.ReplicaFetchRequest, pb.ReplicaFetchResponse]) error {
	f.streams.Add(1)
	return s.Send(&pb.ReplicaFetchResponse{HighWatermark: 3})
}

// auditLog guarda los eventos de auditoría como JSON.
type auditLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (a *auditLog) Write(p []byte) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.buf.Write(p)
}

func (a *auditLog) String() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.buf.String()
}

func (a *auditLog) events(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(a.String()), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("evento no JSON %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

type fixture struct {
	addr  string
	auth  *Authorizer
	audit *auditLog
	log   *fakeLog
	admin *fakeAdmin
	ctrl  *fakeController
	raft  *fakeRaft
	repl  *fakeReplication
}

func start(t *testing.T) *fixture {
	t.Helper()
	path := writeTokens(t, entry("svc-pedidos", "producer", producerToken),
		entry("svc-informes", "consumer", consumerToken), entry("operadora", "admin", adminToken))
	tokens, err := LoadTokens(path, clusterToken)
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{audit: &auditLog{}, log: &fakeLog{seen: make(chan Principal, 10)}, admin: &fakeAdmin{},
		ctrl: &fakeController{}, raft: &fakeRaft{}, repl: &fakeReplication{}}
	f.auth = NewAuthorizer(tokens, slog.New(slog.NewJSONHandler(f.audit, nil)))
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(f.auth.Unary()), grpc.ChainStreamInterceptor(f.auth.Stream()))
	pb.RegisterLogServer(srv, f.log)
	pb.RegisterAdminServer(srv, f.admin)
	pb.RegisterReplicationServer(srv, f.repl)
	controllerv1.RegisterControllerServer(srv, f.ctrl)
	raftv1.RegisterRaftServer(srv, f.raft)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	f.addr = lis.Addr().String()
	return f
}

// conn abre una conexión que envía token en cada llamada (ninguno si es vacío).
func (f *fixture) conn(t *testing.T, token string) *grpc.ClientConn {
	t.Helper()
	c, err := grpc.NewClient(f.addr, grpc.WithTransportCredentials(insecure.NewCredentials()), WithToken(token))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func callCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func produceReq() *pb.ProduceRequest {
	return &pb.ProduceRequest{Topic: "pedidos", Partition: new(int32), Acks: pb.Acks_ACKS_ALL, TimeoutMs: 1000}
}

// assertNoSecrets comprueba que la auditoría no contiene ningún token ni su hash.
func assertNoSecrets(t *testing.T, audit string) {
	t.Helper()
	for _, s := range []string{producerToken, consumerToken, adminToken, clusterToken} {
		if strings.Contains(audit, s) || strings.Contains(audit, HashToken(s)) {
			t.Fatalf("la auditoría contiene un token o su hash: %s", audit)
		}
	}
}

// F20: un token de consumidor intenta Produce y CreateTopic. Recibe
// PERMISSION_DENIED, el estado no cambia y queda un evento de auditoría por
// cada intento, sin secretos.
func TestAuthorizer_ConsumerToken_ProduceAndCreateTopicDeniedWithoutEffect(t *testing.T) {
	f := start(t)
	c := f.conn(t, consumerToken)
	ctx := metadata.AppendToOutgoingContext(callCtx(t), "x-request-id", "f20-1")

	resp, err := pb.NewLogClient(c).Produce(ctx, produceReq())
	if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED || resp.GetBaseOffset() != 0 {
		t.Fatalf("Produce: %v base %d (canal: %v)", resp.GetError(), resp.GetBaseOffset(), err)
	}
	cresp, err := pb.NewAdminClient(c).CreateTopic(ctx, &pb.CreateTopicRequest{RequestId: "r1", Topic: "nuevo", Partitions: 1})
	if err != nil || cresp.GetError() != pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("CreateTopic: %v (canal: %v)", cresp.GetError(), err)
	}
	if f.log.produced.Load() != 0 || f.admin.created.Load() != 0 {
		t.Fatalf("una llamada rechazada llegó al servicio: %d Produce, %d CreateTopic",
			f.log.produced.Load(), f.admin.created.Load())
	}

	events := f.audit.events(t)
	if len(events) != 2 || f.auth.Denied() != 2 {
		t.Fatalf("%d eventos, %d rechazos; se esperaban 2: %v", len(events), f.auth.Denied(), events)
	}
	for i, method := range []string{"/bitacora.v1.Log/Produce", "/bitacora.v1.Admin/CreateTopic"} {
		e := events[i]
		want := map[string]any{"msg": "auditoría", "event": "denied", "reason": reasonRole, "method": method,
			"principal": "svc-informes", "role": "consumer", "request_id": "f20-1", "level": "WARN"}
		for k, v := range want {
			if e[k] != v {
				t.Errorf("evento %d: %s = %v; se esperaba %v", i, k, e[k], v)
			}
		}
		if e["peer"] == nil {
			t.Errorf("evento %d sin la dirección de quien llama", i)
		}
	}
	assertNoSecrets(t, f.audit.String())
}

func TestAuthorizer_MissingMalformedOrUnknownToken_DeniedWithItsReason(t *testing.T) {
	f := start(t)
	plain := f.conn(t, "")
	cases := []struct {
		name   string
		values []string
		reason string
	}{
		{"sin token", nil, reasonMissing},
		{"otro esquema", []string{"Basic " + producerToken}, reasonMalformed},
		{"Bearer vacío", []string{"Bearer "}, reasonMalformed},
		{"sin esquema", []string{producerToken}, reasonMalformed},
		{"dos tokens", []string{"Bearer " + consumerToken, "Bearer " + producerToken}, reasonMalformed},
		{"token desconocido", []string{"Bearer no-existe"}, reasonUnknown},
		{"hash en vez de token", []string{"Bearer " + HashToken(producerToken)}, reasonUnknown},
	}
	for _, c := range cases {
		ctx := callCtx(t)
		for _, v := range c.values {
			ctx = metadata.AppendToOutgoingContext(ctx, MetadataKey, v)
		}
		resp, err := pb.NewLogClient(plain).Produce(ctx, produceReq())
		if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED {
			t.Errorf("%s: %v (canal: %v)", c.name, resp.GetError(), err)
		}
	}
	events := f.audit.events(t)
	if len(events) != len(cases) || f.log.produced.Load() != 0 {
		t.Fatalf("%d eventos, %d Produce", len(events), f.log.produced.Load())
	}
	for i, c := range cases {
		if events[i]["reason"] != c.reason || events[i]["principal"] != "" {
			t.Errorf("%s: evento %v; se esperaba el motivo %q y ningún principal", c.name, events[i], c.reason)
		}
	}
	assertNoSecrets(t, f.audit.String())
}

func TestAuthorizer_AllowedCall_ReachesTheServiceWithItsPrincipal(t *testing.T) {
	f := start(t)
	resp, err := pb.NewLogClient(f.conn(t, producerToken)).Produce(callCtx(t), produceReq())
	if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE || resp.GetBaseOffset() != 7 {
		t.Fatalf("%v base %d (canal: %v)", resp.GetError(), resp.GetBaseOffset(), err)
	}
	if p := <-f.log.seen; p != (Principal{"svc-pedidos", RoleProducer}) {
		t.Fatalf("el servicio vio el principal %+v", p)
	}
	if events := f.audit.events(t); len(events) != 0 {
		t.Fatalf("una escritura permitida no es una acción administrativa: %v", events)
	}
}

// Las acciones administrativas quedan en la auditoría aunque se permitan,
// con su resultado.
func TestAuthorizer_AdminMutation_AuditedWithItsResult(t *testing.T) {
	f := start(t)
	admin := pb.NewAdminClient(f.conn(t, adminToken))
	for _, topic := range []string{"nuevo", "existe"} {
		if _, err := admin.CreateTopic(callCtx(t), &pb.CreateTopicRequest{RequestId: "r-" + topic, Topic: topic, Partitions: 1}); err != nil {
			t.Fatal(err)
		}
	}
	events := f.audit.events(t)
	if len(events) != 2 || f.admin.created.Load() != 1 {
		t.Fatalf("%d eventos, %d temas creados: %v", len(events), f.admin.created.Load(), events)
	}
	for i, result := range []string{"ok", "ERROR_CODE_TOPIC_ALREADY_EXISTS"} {
		e := events[i]
		if e["event"] != "allowed" || e["result"] != result || e["principal"] != "operadora" || e["level"] != "INFO" {
			t.Errorf("evento %d: %v; se esperaba allowed con resultado %s", i, e, result)
		}
	}
	assertNoSecrets(t, f.audit.String())
}

// Las llamadas entre nodos solo las acepta el token de clúster, y el token de
// clúster no sirve para la API pública.
func TestAuthorizer_ClusterTokenAndClientTokens_EachOnlyOnItsSide(t *testing.T) {
	f := start(t)
	node, admin := f.conn(t, clusterToken), f.conn(t, adminToken)

	// Un cliente, aunque sea admin, no puede hablar Raft ni registrarse como nodo.
	_, err := raftv1.NewRaftClient(admin).AppendEntries(callCtx(t), &raftv1.AppendEntriesRequest{})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("AppendEntries con token de admin: %v", err)
	}
	reg, err := controllerv1.NewControllerClient(admin).RegisterBroker(callCtx(t), &controllerv1.RegisterBrokerRequest{})
	if err != nil || reg.GetError() != pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("RegisterBroker con token de admin: %v (canal: %v)", reg.GetError(), err)
	}
	if f.raft.appended.Load() != 0 || f.ctrl.registered.Load() != 0 {
		t.Fatal("una llamada interna con token de cliente llegó al servicio")
	}
	// El nodo sí.
	if _, err := raftv1.NewRaftClient(node).AppendEntries(callCtx(t), &raftv1.AppendEntriesRequest{}); err != nil {
		t.Fatalf("AppendEntries con token de clúster: %v", err)
	}
	if reg, err := controllerv1.NewControllerClient(node).RegisterBroker(callCtx(t), &controllerv1.RegisterBrokerRequest{}); err != nil || reg.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("RegisterBroker con token de clúster: %v %v", reg.GetError(), err)
	}
	// El token de clúster no publica.
	if resp, err := pb.NewLogClient(node).Produce(callCtx(t), produceReq()); err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("Produce con token de clúster: %v (canal: %v)", resp.GetError(), err)
	}
	// La consulta de estado es también de la administración.
	if st, err := controllerv1.NewControllerClient(admin).ClusterStatus(callCtx(t), &controllerv1.ClusterStatusRequest{}); err != nil || st.GetNodeId() != "n1" {
		t.Fatalf("ClusterStatus con token de admin: %v %v", st, err)
	}
	assertNoSecrets(t, f.audit.String())
}

// El stream de replicación pasa por el interceptor de stream.
func TestAuthorizer_ReplicaFetchStream_OnlyWithClusterToken(t *testing.T) {
	f := start(t)
	for _, c := range []struct {
		token string
		ok    bool
	}{{consumerToken, false}, {"", false}, {clusterToken, true}} {
		stream, err := pb.NewReplicationClient(f.conn(t, c.token)).ReplicaFetch(callCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := stream.Recv()
		switch {
		case c.ok && (err != nil || resp.GetHighWatermark() != 3):
			t.Errorf("token de clúster: %v %v", resp, err)
		case !c.ok && status.Code(err) != codes.PermissionDenied:
			t.Errorf("token %q: %v; se esperaba PermissionDenied", c.token, err)
		}
		if err == nil {
			if _, err := stream.Recv(); err != io.EOF {
				t.Errorf("fin del stream: %v", err)
			}
		}
	}
	if n := f.repl.streams.Load(); n != 1 {
		t.Fatalf("%d streams llegaron al servicio; solo debía llegar el del nodo", n)
	}
}
