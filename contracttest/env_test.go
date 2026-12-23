package contracttest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/pkg/client"
	"google.golang.org/grpc"
)

const (
	profileBasic    = "basic"
	profileComplete = "complete"
	// createTimeout: crear un tema puede arrancar procesos (una réplica por copia en el prototipo).
	createTimeout = 60 * time.Second
	callTimeout   = 15 * time.Second
)

// env es la conexión de una prueba al endpoint bajo prueba.
type env struct {
	t        *testing.T
	c        *client.Client
	endpoint string
	profile  string
	tokens   *roleTokens // nil si la implementación no autentica

	mu     sync.Mutex
	byAddr map[string]*client.Client // conexiones con los líderes, por dirección
}

// connect conecta con el primer endpoint de BITACORA_ENDPOINTS o salta la prueba.
func connect(t *testing.T) *env {
	t.Helper()
	endpoints := os.Getenv("BITACORA_ENDPOINTS")
	if endpoints == "" {
		t.Skip("BITACORA_ENDPOINTS sin definir: no hay implementación contra la que probar")
	}
	profile := os.Getenv("BITACORA_PROFILE")
	if profile == "" {
		profile = profileBasic
	}
	if profile != profileBasic && profile != profileComplete {
		t.Fatalf("BITACORA_PROFILE = %q; se esperaba %q o %q", profile, profileBasic, profileComplete)
	}
	tokens, err := tokensFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, endpoint: strings.Split(endpoints, ",")[0], profile: profile, tokens: tokens,
		byAddr: map[string]*client.Client{}}
	c, err := client.Dial(e.endpoint, e.dialOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	e.c = c
	return e
}

// dialOptions son las opciones de cada conexión de la suite: con
// autenticación, el token del rol que el contrato asigna a cada operación.
func (e *env) dialOptions() []grpc.DialOption {
	if e.tokens == nil {
		return nil
	}
	return []grpc.DialOption{grpc.WithChainUnaryInterceptor(e.tokens.unary)}
}

// on devuelve la conexión con el líder de la partición, según los metadatos
// del endpoint principal. Si la implementación no anuncia nodos (un solo
// endpoint atiende todas las particiones), si el tema o la partición no
// existen o si el líder no figura entre los nodos, devuelve la conexión
// principal. Elige adónde va la petición, no qué se espera de ella.
func (e *env) on(topic string, partition int32) *client.Client {
	addr := e.leaderAddr(topic, partition)
	if addr == "" {
		return e.c
	}
	return e.dial(addr)
}

// leaderAddr devuelve la dirección del líder de la partición que anuncia
// GetMetadata, o "" en los casos en que on usa la conexión principal.
func (e *env) leaderAddr(topic string, partition int32) string {
	resp, err := e.c.Admin.GetMetadata(e.ctx(), &pb.GetMetadataRequest{Topics: []string{topic}})
	if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
		return ""
	}
	var leader string
	for _, tm := range resp.GetTopics() {
		for _, p := range tm.GetPartitions() {
			if p.GetPartition() == partition {
				leader = p.GetLeaderId()
			}
		}
	}
	for _, n := range resp.GetNodes() {
		if n.GetNodeId() == leader && leader != "" {
			return n.GetAddress()
		}
	}
	return ""
}

// dial devuelve una conexión con addr, reutilizando la de una llamada anterior.
func (e *env) dial(addr string) *client.Client {
	e.mu.Lock()
	defer e.mu.Unlock()
	if c, ok := e.byAddr[addr]; ok {
		return c
	}
	c, err := client.Dial(addr, e.dialOptions()...)
	if err != nil {
		e.t.Errorf("conectar con el líder en %s: %v", addr, err)
		return e.c
	}
	e.byAddr[addr] = c
	e.t.Cleanup(func() { c.Close() })
	return c
}

// requireComplete marca la prueba como «no aplica» contra una implementación básica.
func (e *env) requireComplete() {
	e.t.Helper()
	if e.profile != profileComplete {
		e.t.Skip("no aplica: regla del perfil completo y la implementación declara el básico")
	}
}

func (e *env) ctx() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	e.t.Cleanup(cancel)
	return ctx
}

// name devuelve un nombre de tema o de grupo que ninguna otra ejecución usa.
func name(prefix string) string {
	b := make([]byte, 6)
	rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

// topic crea un tema nuevo y devuelve su nombre.
func (e *env) topic(partitions, replicationFactor int32) string {
	e.t.Helper()
	topic := name("ct")
	ctx, cancel := context.WithTimeout(context.Background(), createTimeout)
	defer cancel()
	if _, err := e.c.CreateTopic(ctx, name("req"), topic, partitions, replicationFactor); err != nil {
		e.t.Fatalf("CreateTopic: %v", err)
	}
	e.waitUsable(topic, partitions)
	return topic
}

// waitUsable espera a que cada partición del tema atienda lecturas en su
// líder. Crear un tema es asíncrono en los líderes (docs/contract.md,
// «Operaciones», CreateTopic): justo después, el líder puede no haber abierto
// aún su réplica y responder UNKNOWN_TOPIC_OR_PARTITION o NOT_LEADER, como en
// Kafka. La espera solo decide cuándo empieza la prueba; no cambia lo que se
// comprueba. Donde el tema es utilizable al crearse, como en el prototipo,
// termina en la primera lectura.
func (e *env) waitUsable(topic string, partitions int32) {
	e.t.Helper()
	deadline := time.Now().Add(createTimeout)
	for p := range partitions {
		for {
			_, _, err := e.on(topic, p).Fetch(e.ctx(), topic, p, 0, 1, 0)
			if err == nil {
				break
			}
			if code := client.Code(err); code != pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION &&
				code != pb.ErrorCode_ERROR_CODE_NOT_LEADER {
				e.t.Fatalf("partición %d de %s recién creada: %v", p, topic, err)
			}
			if time.Now().After(deadline) {
				e.t.Fatalf("la partición %d de %s no es utilizable %v después de crearla: %v", p, topic, createTimeout, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// produce escribe registros con ACKS_ALL y devuelve el offset del primero.
func (e *env) produce(topic string, partition int32, values ...string) int64 {
	e.t.Helper()
	recs := make([]record.Record, len(values))
	now := time.Now().UnixMilli()
	for i, v := range values {
		recs[i] = record.Record{TimestampMs: now, Value: []byte(v)}
	}
	base, err := e.on(topic, partition).Produce(e.ctx(), topic, partition, pb.Acks_ACKS_ALL, 10_000, recs)
	if err != nil {
		e.t.Fatalf("Produce: %v", err)
	}
	return base
}

// readAll lee la partición desde offset hasta el high watermark.
func (e *env) readAll(topic string, partition int32, offset int64) []record.Record {
	e.t.Helper()
	var out []record.Record
	for {
		recs, hw, err := e.on(topic, partition).Fetch(e.ctx(), topic, partition, offset, 1<<20, 0)
		if err != nil {
			e.t.Fatalf("Fetch(%d): %v", offset, err)
		}
		out = append(out, recs...)
		if len(recs) == 0 || recs[len(recs)-1].Offset+1 >= hw {
			return out
		}
		offset = recs[len(recs)-1].Offset + 1
	}
}

// eventually repite cond hasta que se cumple o vence el plazo.
func eventually(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("la condición no se cumplió en %v", timeout)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func tp(topic string, partition int32) *pb.TopicPartition {
	return &pb.TopicPartition{Topic: topic, Partition: partition}
}
