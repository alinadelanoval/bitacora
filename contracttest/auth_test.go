package contracttest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/pkg/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

// Variables con los tokens de cada rol del contrato. Si la implementación
// autentica, se definen las tres y la suite entera llama con ellas.
const (
	envTokenProducer = "BITACORA_TOKEN_PRODUCER"
	envTokenConsumer = "BITACORA_TOKEN_CONSUMER"
	envTokenAdmin    = "BITACORA_TOKEN_ADMIN"
)

// authorization es el metadato gRPC que lleva el token (docs/confianza.md).
const authorization = "authorization"

const errDenied = pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED

// roleTokens son los tokens de los tres roles de cliente.
type roleTokens struct {
	producer, consumer, admin string
}

// tokensFromEnv lee los tokens de las variables. Sin ninguna, la
// implementación no autentica (nil); con solo algunas, es un error.
func tokensFromEnv() (*roleTokens, error) {
	r := &roleTokens{os.Getenv(envTokenProducer), os.Getenv(envTokenConsumer), os.Getenv(envTokenAdmin)}
	switch {
	case r.producer == "" && r.consumer == "" && r.admin == "":
		return nil, nil
	case r.producer == "" || r.consumer == "" || r.admin == "":
		return nil, errors.New(envTokenProducer + ", " + envTokenConsumer + " y " + envTokenAdmin + " van juntas")
	}
	return r, nil
}

// forMethod elige el token del rol que el contrato asigna a la operación
// («Administración y autenticación»): publicar es del productor; leer y
// operar con grupos, del consumidor; consultar y modificar temas y
// particiones, del administrador.
func (r *roleTokens) forMethod(method string) string {
	switch {
	case method == "/bitacora.v1.Log/Produce", method == "/bitacora.v1.Admin/InitProducerId":
		return r.producer
	case strings.HasPrefix(method, "/bitacora.v1.Log/"), strings.HasPrefix(method, "/bitacora.v1.Groups/"):
		return r.consumer
	default:
		return r.admin
	}
}

// unary añade a cada llamada el token del rol que le corresponde.
func (r *roleTokens) unary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
	invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	ctx = metadata.AppendToOutgoingContext(ctx, authorization, "Bearer "+r.forMethod(method))
	return invoker(ctx, method, req, reply, cc, opts...)
}

// caller es quien llama en las pruebas de rechazo: el valor del metadato
// authorization que envía, o ninguno si está vacío.
type caller struct {
	name   string
	header string
}

// intruders son las credenciales que ningún rol reconoce.
func intruders() []caller {
	b := make([]byte, 32)
	rand.Read(b)
	return []caller{
		{"sin token", ""},
		{"esquema distinto de Bearer", "Basic " + hex.EncodeToString(b[:8])},
		{"Bearer vacío", "Bearer "},
		{"token desconocido", "Bearer " + hex.EncodeToString(b)},
	}
}

// as devuelve el que llama con el token de un rol.
func (e *env) as(role string) caller {
	tokens := map[string]string{"producer": e.tokens.producer, "consumer": e.tokens.consumer, "admin": e.tokens.admin}
	return caller{"rol " + role, "Bearer " + tokens[role]}
}

// requireAuth marca la prueba como «no aplica» contra una implementación
// básica. El perfil completo autentica: sin tokens, la prueba falla.
func (e *env) requireAuth() {
	e.t.Helper()
	e.requireComplete()
	if e.tokens == nil {
		e.t.Fatalf("el perfil completo autentica: defina %s, %s y %s", envTokenProducer, envTokenConsumer, envTokenAdmin)
	}
}

// connectAs abre una conexión con addr que envía la credencial de c en cada
// llamada, en lugar de los tokens de la suite.
func (e *env) connectAs(addr string, c caller) *client.Client {
	e.t.Helper()
	header := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if c.header != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, authorization, c.header)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	conn, err := client.Dial(addr, grpc.WithUnaryInterceptor(header))
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { conn.Close() })
	return conn
}

type errorResponse interface {
	proto.Message
	GetError() pb.ErrorCode
}

// expectDenied comprueba que la respuesta es PERMISSION_DENIED y que ni ella
// ni el estado gRPC repiten un token. Los mensajes de error nunca muestran el
// token.
func (e *env) expectDenied(op string, c caller, resp errorResponse, err error) {
	e.t.Helper()
	text := status.Convert(err).Message()
	if err == nil {
		text = prototext.Format(resp)
	}
	secrets := []string{e.tokens.producer, e.tokens.consumer, e.tokens.admin}
	if token, ok := strings.CutPrefix(c.header, "Bearer "); ok && token != "" {
		secrets = append(secrets, token)
	}
	for _, s := range secrets {
		if strings.Contains(text, s) {
			e.t.Errorf("%s con %s: la respuesta repite un token", op, c.name)
		}
	}
	switch {
	case err != nil:
		e.t.Errorf("%s con %s: estado gRPC %v; se esperaba la respuesta con %v", op, c.name, status.Code(err), errDenied)
	case resp.GetError() != errDenied:
		e.t.Errorf("%s con %s: %v; se esperaba %v", op, c.name, resp.GetError(), errDenied)
	}
}

// addrFor es la dirección a la que la suite envía las operaciones de la partición.
func (e *env) addrFor(topic string, partition int32) string {
	if addr := e.leaderAddr(topic, partition); addr != "" {
		return addr
	}
	return e.endpoint
}

// Comprobación 10 (completo): sin credenciales válidas o con un rol que no
// publica, Produce no escribe; sin un rol que lee, Fetch no entrega datos, y
// sin uno que lee o consulta particiones, ListOffsets no da posiciones.
func TestAuth_LogOperationsWithoutTheirRole_DeniedWithoutWritingOrReading(t *testing.T) {
	e := connect(t)
	e.requireAuth()
	topic := e.topic(1, 3)
	e.produce(topic, 0, "antes")
	addr := e.addrFor(topic, 0)
	batch, _ := record.Encode([]record.Record{{TimestampMs: 1, Value: []byte("intruso")}}, record.NoProducer)
	zero := int32(0)

	for _, c := range append(intruders(), e.as("consumer"), e.as("admin")) {
		resp, err := e.connectAs(addr, c).Log.Produce(e.ctx(), &pb.ProduceRequest{Topic: topic, Partition: &zero,
			Acks: pb.Acks_ACKS_ALL, TimeoutMs: 5000, RecordBatch: batch})
		e.expectDenied("Produce", c, resp, err)
	}
	if got := e.readAll(topic, 0, 0); len(got) != 1 || string(got[0].Value) != "antes" {
		t.Fatalf("la partición tiene %d registros después de los Produce rechazados; se esperaba 1", len(got))
	}

	for _, c := range append(intruders(), e.as("producer"), e.as("admin")) {
		conn := e.connectAs(addr, c)
		fetch, err := conn.Log.Fetch(e.ctx(), &pb.FetchRequest{Topic: topic, Partition: &zero, MaxBytes: 1 << 20})
		e.expectDenied("Fetch", c, fetch, err)
		if len(fetch.GetRecordBatches()) > 0 || fetch.GetHighWatermark() > 0 {
			t.Errorf("Fetch con %s entregó datos de la partición", c.name)
		}
		if c.name == "rol admin" {
			continue // ListOffsets da posiciones, no registros: también es del rol admin
		}
		list, err := conn.Log.ListOffsets(e.ctx(), &pb.ListOffsetsRequest{TopicPartition: tp(topic, 0),
			Position: pb.OffsetPosition_OFFSET_POSITION_LATEST})
		e.expectDenied("ListOffsets", c, list, err)
	}
}

// Comprobación 10 (completo): sin el rol de administración, CreateTopic no
// crea el tema; sin el de productor, InitProducerId no asigna identidad; sin
// credenciales válidas, GetMetadata no responde.
func TestAuth_AdminOperationsWithoutTheirRole_DeniedWithoutCreating(t *testing.T) {
	e := connect(t)
	e.requireAuth()
	topic := name("ct-denegado")

	for _, c := range append(intruders(), e.as("producer"), e.as("consumer")) {
		resp, err := e.connectAs(e.endpoint, c).Admin.CreateTopic(e.ctx(), &pb.CreateTopicRequest{
			RequestId: name("req"), Topic: topic, Partitions: 1, ReplicationFactor: 3})
		e.expectDenied("CreateTopic", c, resp, err)
	}
	meta, err := e.c.Admin.GetMetadata(e.ctx(), &pb.GetMetadataRequest{Topics: []string{topic}})
	if err != nil || meta.GetError() != pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION {
		t.Fatalf("GetMetadata del tema que no se debía crear: %v %v", err, meta.GetError())
	}

	for _, c := range append(intruders(), e.as("consumer"), e.as("admin")) {
		resp, err := e.connectAs(e.endpoint, c).Admin.InitProducerId(e.ctx(),
			&pb.InitProducerIdRequest{RequestId: name("req")})
		e.expectDenied("InitProducerId", c, resp, err)
		if resp.GetProducerId() != 0 {
			t.Errorf("InitProducerId con %s asignó el productor %d", c.name, resp.GetProducerId())
		}
	}

	for _, c := range intruders() {
		resp, err := e.connectAs(e.endpoint, c).Admin.GetMetadata(e.ctx(), &pb.GetMetadataRequest{})
		e.expectDenied("GetMetadata", c, resp, err)
		if len(resp.GetTopics()) > 0 || len(resp.GetNodes()) > 0 {
			t.Errorf("GetMetadata con %s entregó metadatos", c.name)
		}
	}
}

// Comprobación 10 (completo): sin el rol de consumidor, un miembro no entra
// en el grupo ni confirma progreso; sin el de administración, nadie reinicia
// el progreso. El grupo no cambia: ni su época ni su progreso confirmado.
func TestAuth_GroupOperationsWithoutTheirRole_DeniedWithoutChangingTheGroup(t *testing.T) {
	e := connect(t)
	e.requireAuth()
	topic := e.topic(1, 3)
	e.produce(topic, 0, "a", "b", "c")
	group := name("g")
	m := newMember(e, group, "m1", topic)
	if m.join().GetError() != errNone {
		t.Fatalf("Heartbeat de entrada: %v", m.last.GetError())
	}
	converge(t, topic, 1, m)
	if code := m.commit(m.epoch, 0, 2); code != errNone {
		t.Fatalf("CommitOffsets: %v", code)
	}
	groupEpoch := m.last.GetGroupEpoch()

	for _, c := range append(intruders(), e.as("producer"), e.as("admin")) {
		conn := e.connectAs(e.endpoint, c)
		join, err := conn.Groups.Heartbeat(e.ctx(), &pb.HeartbeatRequest{GroupId: group, MemberId: "intruso",
			Topics: []string{topic}})
		e.expectDenied("Heartbeat", c, join, err)
		commit, err := conn.Groups.CommitOffsets(e.ctx(), &pb.CommitOffsetsRequest{GroupId: group, MemberId: m.id,
			MemberEpoch: m.epoch, Offsets: []*pb.OffsetCommit{{TopicPartition: tp(topic, 0), NextOffset: 3}}})
		e.expectDenied("CommitOffsets", c, commit, err)
		fetched, err := conn.Groups.FetchCommittedOffsets(e.ctx(), &pb.FetchCommittedOffsetsRequest{GroupId: group,
			TopicPartitions: []*pb.TopicPartition{tp(topic, 0)}})
		e.expectDenied("FetchCommittedOffsets", c, fetched, err)
		if len(fetched.GetOffsets()) > 0 {
			t.Errorf("FetchCommittedOffsets con %s entregó el progreso del grupo", c.name)
		}
	}
	for _, c := range append(intruders(), e.as("producer"), e.as("consumer")) {
		resp, err := e.connectAs(e.endpoint, c).Admin.ResetGroupOffsets(e.ctx(), &pb.ResetGroupOffsetsRequest{
			RequestId: name("req"), GroupId: group,
			Offsets: []*pb.OffsetCommit{{TopicPartition: tp(topic, 0), NextOffset: 0}}})
		e.expectDenied("ResetGroupOffsets", c, resp, err)
	}

	if m.beat().GetError() != errNone {
		t.Fatalf("latido del miembro después de los rechazos: %v", m.last.GetError())
	}
	if got := m.last.GetGroupEpoch(); got != groupEpoch {
		t.Errorf("época del grupo %d después de los rechazos; era %d: entró un miembro rechazado", got, groupEpoch)
	}
	if got := e.committed(group, topic, 0); got[0] != 2 {
		t.Errorf("progreso confirmado %v después de los rechazos; se esperaba 2", got)
	}
}
