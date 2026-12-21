package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
)

// longSession: las sesiones no caducan durante la prueba, así que los nodos
// disponibles no necesitan enviar heartbeats.
func longSession() Config {
	cfg := testConfig()
	cfg.SessionTimeout = time.Minute
	return cfg
}

// makeAvailable registra los nodos y los deja disponibles.
func makeAvailable(t *testing.T, c *member, nodes ...string) {
	t.Helper()
	for _, n := range nodes {
		epoch, err := c.c.Register(t.Context(), n, "a-"+n, "i-"+n)
		if err != nil {
			t.Fatalf("Register(%s): %v", n, err)
		}
		if _, err := c.c.Heartbeat(t.Context(), n, epoch, epoch); err != nil {
			t.Fatalf("Heartbeat(%s): %v", n, err)
		}
		eventually(t, n+" disponible", func() bool { return !broker(t, c, n).Fenced })
	}
}

func leaders(t metadata.Topic) []string {
	var out []string
	for _, p := range t.Partitions {
		out = append(out, p.Leader)
	}
	return out
}

func TestControllerCreateTopic_FiveNodes_LeadersOnTheRingAcrossTopics(t *testing.T) {
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	makeAvailable(t, c, "n1", "n2", "n3", "n4", "n5")

	a, _, err := c.c.CreateTopic(t.Context(), "r1", "a", 3, 3)
	if err != nil {
		t.Fatalf("CreateTopic(a): %v", err)
	}
	b, _, err := c.c.CreateTopic(t.Context(), "r2", "b", 4, 3)
	if err != nil {
		t.Fatalf("CreateTopic(b): %v", err)
	}
	// El segundo tema sigue el anillo donde acabó el primero.
	if got, want := leaders(a), []string{"n1", "n2", "n3"}; !reflect.DeepEqual(got, want) {
		t.Errorf("líderes de a = %v; quiero %v", got, want)
	}
	if got, want := leaders(b), []string{"n4", "n5", "n1", "n2"}; !reflect.DeepEqual(got, want) {
		t.Errorf("líderes de b = %v; quiero %v", got, want)
	}
	p := b.Partitions[1]
	if want := []string{"n5", "n1", "n2"}; !reflect.DeepEqual(p.Replicas, want) || !reflect.DeepEqual(p.ISR, want) || p.LeaderEpoch != 0 {
		t.Errorf("b/1 = %+v; quiero réplicas e ISR %v y época 0", p, want)
	}
}

// Un reintento cuya respuesta se perdió devuelve el tema sin escribir nada;
// otra petición con el mismo nombre choca con él.
func TestControllerCreateTopic_RetryAndOtherRequest_FollowRequestID(t *testing.T) {
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	makeAvailable(t, c, "n1", "n2", "n3")
	first, _, err := c.c.CreateTopic(t.Context(), "r1", "pedidos", 2, 3)
	if err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	index := c.log.Current().Index()

	again, _, err := c.c.CreateTopic(t.Context(), "r1", "pedidos", 2, 3)
	if err != nil || !reflect.DeepEqual(again, first) {
		t.Fatalf("reintento = %+v, %v; quiero el mismo tema", again, err)
	}
	if got := c.log.Current().Index(); got != index {
		t.Errorf("el reintento escribió en el log: índice %d → %d", index, got)
	}
	if _, _, err := c.c.CreateTopic(t.Context(), "r2", "pedidos", 2, 3); !errors.Is(err, ErrTopicExists) {
		t.Errorf("otra petición: %v; quiero ErrTopicExists", err)
	}
	if _, _, err := c.c.CreateTopic(t.Context(), "r1", "pedidos", 3, 3); !errors.Is(err, ErrTopicExists) {
		t.Errorf("mismo request_id con otros parámetros: %v; quiero ErrTopicExists", err)
	}
}

// Dos peticiones con el mismo nombre a la vez: las dos pasan la comprobación
// previa, pero la máquina de estados solo crea la primera.
func TestControllerCreateTopic_ConcurrentSameName_OnlyOneCreates(t *testing.T) {
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	makeAvailable(t, c, "n1", "n2", "n3")
	errs := make(chan error, 2)
	for i := range 2 {
		go func() {
			_, _, err := c.c.CreateTopic(t.Context(), fmt.Sprintf("r%d", i), "t", 1, 1)
			errs <- err
		}()
	}
	created, exists := 0, 0
	for range 2 {
		switch err := <-errs; {
		case err == nil:
			created++
		case errors.Is(err, ErrTopicExists):
			exists++
		default:
			t.Fatalf("error inesperado: %v", err)
		}
	}
	if created != 1 || exists != 1 {
		t.Errorf("creados %d, ya existentes %d; quiero 1 y 1", created, exists)
	}
}

func TestControllerCreateTopic_ReplicationFactorAboveAvailable_Rejected(t *testing.T) {
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	makeAvailable(t, c, "n1", "n2", "n3", "n4")
	// n5 registrado pero cercado: no cuenta como disponible.
	if _, err := c.c.Register(t.Context(), "n5", "a-n5", "i-n5"); err != nil {
		t.Fatal(err)
	}
	for _, rf := range []int32{5, 0, -1} {
		if _, _, err := c.c.CreateTopic(t.Context(), "r", "t", 1, rf); !errors.Is(err, ErrInvalidReplicationFactor) {
			t.Errorf("rf %d: %v; quiero ErrInvalidReplicationFactor", rf, err)
		}
	}
	if _, _, err := c.c.CreateTopic(t.Context(), "r", "t", 1, 4); err != nil {
		t.Errorf("rf 4 con 4 disponibles: %v", err)
	}
}

func TestControllerCreateTopic_InvalidNameOrPartitions_InvalidRequest(t *testing.T) {
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	makeAvailable(t, c, "n1")
	long := string(make([]byte, 250))
	for _, tc := range []struct {
		topic      string
		partitions int32
	}{{"a/../b", 1}, {"..", 1}, {".", 1}, {"", 1}, {"tema con espacios", 1}, {long, 1}, {"ok", 0}} {
		if _, _, err := c.c.CreateTopic(t.Context(), "r", tc.topic, tc.partitions, 1); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%q, %d particiones: %v; quiero ErrInvalidRequest", tc.topic, tc.partitions, err)
		}
	}
}

func TestControllerCreateTopic_OnFollower_NotController(t *testing.T) {
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	f := g.other(c)
	// Una seguidora conoce al líder cuando recibe su primer AppendEntries.
	eventually(t, "la seguidora conoce al líder", func() bool { return f.node.Status().Leader == raft.NodeID(c.id) })
	var nc *metadata.NotControllerError
	if _, _, err := f.c.CreateTopic(t.Context(), "r", "t", 1, 1); !errors.As(err, &nc) || nc.Leader != c.id {
		t.Errorf("err = %v; quiero NotControllerError con %s", err, c.id)
	}
}

// Desde cualquier nodo, el reenviador llega al controlador; el reintento por
// otro nodo con el mismo request_id devuelve el mismo tema.
func TestForwarderCreateTopic_FromAnyNode_ReachesController(t *testing.T) {
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	makeAvailable(t, c, "n1", "n2", "n3")
	peers := map[string]string{}
	for _, m := range g.members {
		peers[m.id] = m.addr
	}
	req := &bitacorav1.CreateTopicRequest{RequestId: "r1", Topic: "pedidos", Partitions: 3, ReplicationFactor: 2}
	var first *bitacorav1.TopicMetadata
	for _, m := range g.members {
		f := NewForwarder(m.id, NewGRPCServer(m.c, m.log, m.node.Status), peers, m.node.Status)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		resp, applied, err := f.CreateTopic(ctx, req)
		cancel()
		f.Close()
		if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE || applied == 0 {
			t.Fatalf("desde %s: %v, %v, índice %d", m.id, resp, err, applied)
		}
		if first == nil {
			first = resp.GetMetadata()
		} else if !reflect.DeepEqual(resp.GetMetadata().GetPartitions()[0].GetReplicaIds(), first.GetPartitions()[0].GetReplicaIds()) {
			t.Errorf("desde %s, otro tema: %v; quiero %v", m.id, resp.GetMetadata(), first)
		}
	}
	other := &bitacorav1.CreateTopicRequest{RequestId: "r2", Topic: "pedidos", Partitions: 3, ReplicationFactor: 2}
	f := NewForwarder(g.other(c).id, nil, peers, g.other(c).node.Status)
	defer f.Close()
	resp, _, err := f.CreateTopic(t.Context(), other)
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_TOPIC_ALREADY_EXISTS {
		t.Errorf("otra petición: %v, %v; quiero TOPIC_ALREADY_EXISTS", resp, err)
	}
}

func TestGRPCServer_CreateTopicOnFollower_NotControllerWithControllerID(t *testing.T) {
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	resp, err := call(t, g.other(c).addr).CreateTopic(t.Context(), &controllerv1.CreateTopicRequest{
		Request: &bitacorav1.CreateTopicRequest{RequestId: "r", Topic: "t", Partitions: 1, ReplicationFactor: 1},
	})
	if err != nil || resp.GetResponse().GetError() != bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER || resp.GetControllerId() != c.id {
		t.Errorf("respuesta = %v, %v; quiero NOT_CONTROLLER con %s", resp, err, c.id)
	}
}
