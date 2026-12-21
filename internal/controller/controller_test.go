package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	grpcmd "google.golang.org/grpc/metadata"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
)

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

const waitTimeout = 10 * time.Second

// eventually espera hasta que cond se cumpla o pase waitTimeout.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("no se cumplió en %v: %s", waitTimeout, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// testConfig son plazos cortos para las pruebas: sesión de 300 ms revisada
// cada 20 ms.
func testConfig() Config {
	return Config{SessionTimeout: 300 * time.Millisecond, CheckInterval: 20 * time.Millisecond, ProposeTimeout: time.Second}
}

// member es un nodo del grupo de prueba: Raft, metadatos, controlador y su
// servicio gRPC en una dirección de 127.0.0.1.
type member struct {
	id   string
	node *raft.Node
	fsm  *metadata.FSM
	log  *metadata.Log
	c    *Controller
	addr string // dirección del servicio Controller
}

type group struct {
	net     *raft.MemNetwork
	members []*member
}

// startGroup arranca size nodos sobre una red en memoria, con Log.Run,
// Controller.Run y el servicio gRPC de cada uno, y los detiene al acabar.
func startGroup(t *testing.T, size int, cfg Config) *group {
	t.Helper()
	g := &group{net: raft.NewMemNetwork()}
	var ids []raft.NodeID
	for i := 1; i <= size; i++ {
		ids = append(ids, raft.NodeID(fmt.Sprintf("n%d", i)))
	}
	ctx, cancel := context.WithCancel(context.Background())
	var stops []func()
	for _, id := range ids {
		var peers []raft.NodeID
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		rc := raft.DefaultConfig(id, peers, t.TempDir())
		// El plazo de elección deja margen a una máquina cargada: con 100 ms,
		// una pausa del planificador o del recolector en la integración
		// continua bastaba para que el líder se retirara a mitad de una prueba
		// y la siguiente llamada al controlador devolviera NotController.
		rc.ElectionTimeout = 300 * time.Millisecond
		rc.HeartbeatInterval = 10 * time.Millisecond
		rc.RPCTimeout = 20 * time.Millisecond
		rc.Logger = discardLogger
		fsm := metadata.NewFSM()
		node, err := raft.NewNode(rc, fsm, g.net.Transport(id), raft.NewStateStore(rc.Dir))
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		g.net.Register(id, node)
		ml := metadata.NewLog(node, fsm, discardLogger)
		c := New(cfg, ml, node.Status, discardLogger)

		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen: %v", err)
		}
		srv := grpc.NewServer()
		NewGRPCServer(c, ml, node.Status).Register(srv)
		go srv.Serve(lis)

		m := &member{id: string(id), node: node, fsm: fsm, log: ml, c: c, addr: lis.Addr().String()}
		g.members = append(g.members, m)
		node.Start()
		done := make(chan struct{}, 2)
		go func() { ml.Run(ctx); done <- struct{}{} }()
		go func() { c.Run(ctx); done <- struct{}{} }()
		stops = append(stops, func() { <-done; <-done; srv.Stop(); node.Stop() })
	}
	t.Cleanup(func() {
		cancel()
		for _, s := range stops {
			s()
		}
	})
	return g
}

// controller espera a que haya un controlador activo y lo devuelve.
func (g *group) controller(t *testing.T) *member {
	t.Helper()
	var c *member
	eventually(t, "un controlador activo", func() bool {
		for _, m := range g.members {
			if m.log.IsController() {
				c = m
				return true
			}
		}
		return false
	})
	return c
}

// other devuelve un miembro distinto de m.
// askFollower repite ask, con el controlador de ese momento y un seguidor suyo,
// hasta que devuelve true. Un seguidor no siempre sabe quién es el líder: no lo
// sabe antes de su primer latido, y lo olvida si, con la máquina cargada, vence
// su plazo de elección. Comprobarlo antes de preguntar no basta, porque puede
// olvidarlo entre las dos cosas.
func (g *group) askFollower(t *testing.T, what string, ask func(f, c *member) bool) {
	t.Helper()
	eventually(t, what, func() bool {
		for _, c := range g.members {
			if c.log.IsController() {
				return ask(g.other(c), c)
			}
		}
		return false
	})
}

func (g *group) other(m *member) *member {
	for _, o := range g.members {
		if o != m {
			return o
		}
	}
	return nil
}

func broker(t *testing.T, m *member, node string) metadata.Broker {
	t.Helper()
	b, ok := m.log.Current().Broker(node)
	if !ok {
		t.Fatalf("%s no tiene la fila de %s", m.id, node)
	}
	return b
}

func TestControllerRegister_NewNode_FencedWithEntryIndexAsEpoch(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)

	epoch, err := c.c.Register(t.Context(), "n4", "127.0.0.1:9204", "b7e2")
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	b := broker(t, c, "n4")
	if b.Epoch != epoch || !b.Fenced || b.Addr != "127.0.0.1:9204" {
		t.Errorf("fila = %+v; quiero epoch %d, cercada y su dirección", b, epoch)
	}
}

func TestControllerRegister_SameIncarnationAgain_SameEpochWithoutWriting(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)
	first, err := c.c.Register(t.Context(), "n4", "a:4", "b7e2")
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	index := c.log.Current().Index()

	again, err := c.c.Register(t.Context(), "n4", "a:4", "b7e2")
	if err != nil || again != first {
		t.Fatalf("reintento = %d, %v; quiero %d, nil", again, err, first)
	}
	if got := c.log.Current().Index(); got != index {
		t.Errorf("el reintento escribió en el log: índice %d → %d", index, got)
	}
}

func TestControllerRegister_OtherIncarnationWithLiveSession_Rejected(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)
	epoch, err := c.c.Register(t.Context(), "n4", "a:4", "b7e2")
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if _, err := c.c.Heartbeat(t.Context(), "n4", epoch, epoch); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	eventually(t, "n4 disponible", func() bool { return !broker(t, c, "n4").Fenced })

	if _, err := c.c.Register(t.Context(), "n4", "a:4", "4c91"); !errors.Is(err, ErrDuplicateRegistration) {
		t.Fatalf("err = %v; quiero ErrDuplicateRegistration", err)
	}
}

func TestControllerRegister_OtherIncarnationAfterSessionExpired_NewEpoch(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)
	old, _ := c.c.Register(t.Context(), "n4", "a:4", "b7e2")
	c.c.Heartbeat(t.Context(), "n4", old, old)
	eventually(t, "n4 cercado por falta de heartbeats", func() bool {
		b := broker(t, c, "n4")
		return b.Fenced && c.log.Current().Index() > old+1
	})

	epoch, err := c.c.Register(t.Context(), "n4", "a:4b", "4c91")
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if epoch <= old {
		t.Errorf("epoch nuevo %d; quiero mayor que %d", epoch, old)
	}
	if b := broker(t, c, "n4"); b.Incarnation != "4c91" || !b.Fenced {
		t.Errorf("fila = %+v; quiero la encarnación 4c91, cercada", b)
	}
}

func TestControllerRegister_OnFollower_NotControllerWithLeader(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	g.askFollower(t, "NotControllerError con el líder", func(f, c *member) bool {
		_, err := f.c.Register(t.Context(), "n4", "a:4", "b7e2")
		var nc *metadata.NotControllerError
		return errors.As(err, &nc) && nc.Leader == c.id
	})
}

func TestControllerHeartbeat_AppliedBelowEpoch_StaysFenced(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)
	epoch, _ := c.c.Register(t.Context(), "n4", "a:4", "b7e2")

	fenced, err := c.c.Heartbeat(t.Context(), "n4", epoch, epoch-1)
	if err != nil || !fenced {
		t.Fatalf("Heartbeat = %v, %v; quiero cercado", fenced, err)
	}
	if !broker(t, c, "n4").Fenced {
		t.Error("se quitó el cercado antes de aplicar hasta su registro")
	}
}

func TestControllerHeartbeat_AppliedReachesEpoch_Unfenced(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)
	epoch, _ := c.c.Register(t.Context(), "n4", "a:4", "b7e2")

	fenced, err := c.c.Heartbeat(t.Context(), "n4", epoch, epoch)
	if err != nil || fenced {
		t.Fatalf("Heartbeat = %v, %v; quiero disponible", fenced, err)
	}
	for _, m := range g.members {
		eventually(t, m.id+" ve a n4 disponible", func() bool {
			b, ok := m.log.Current().Broker("n4")
			return ok && !b.Fenced
		})
	}
}

func TestControllerHeartbeat_StaleEpoch_ErrStaleBroker(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)
	epoch, _ := c.c.Register(t.Context(), "n4", "a:4", "b7e2")
	if _, err := c.c.Heartbeat(t.Context(), "n4", epoch-1, epoch); !errors.Is(err, ErrStaleBroker) {
		t.Fatalf("err = %v; quiero ErrStaleBroker", err)
	}
	if _, err := c.c.Heartbeat(t.Context(), "n9", 1, 1); !errors.Is(err, ErrStaleBroker) {
		t.Fatalf("nodo sin registrar: err = %v; quiero ErrStaleBroker", err)
	}
}

func TestControllerRun_NoHeartbeats_FencedAfterSessionTimeout(t *testing.T) {
	cfg := testConfig()
	g := startGroup(t, 3, cfg)
	c := g.controller(t)
	epoch, _ := c.c.Register(t.Context(), "n4", "a:4", "b7e2")
	c.c.Heartbeat(t.Context(), "n4", epoch, epoch)
	last := time.Now()
	eventually(t, "n4 disponible", func() bool { return !broker(t, c, "n4").Fenced })

	eventually(t, "n4 cercado", func() bool { return broker(t, c, "n4").Fenced })
	if silent := time.Since(last); silent < cfg.SessionTimeout {
		t.Errorf("cercado tras %v sin heartbeats; quiero al menos %v", silent, cfg.SessionTimeout)
	}
}

func TestControllerRun_HeartbeatsKeepComing_NeverFenced(t *testing.T) {
	cfg := testConfig()
	g := startGroup(t, 3, cfg)
	c := g.controller(t)
	epoch, _ := c.c.Register(t.Context(), "n4", "a:4", "b7e2")
	c.c.Heartbeat(t.Context(), "n4", epoch, epoch)
	for range 18 { // tres plazos de sesión, con un heartbeat cada sexto de plazo
		time.Sleep(cfg.SessionTimeout / 6)
		if _, err := c.c.Heartbeat(t.Context(), "n4", epoch, epoch); err != nil {
			t.Fatalf("Heartbeat: %v", err)
		}
	}
	if broker(t, c, "n4").Fenced {
		t.Error("cercado aunque enviaba heartbeats")
	}
}

func TestController_NewController_GraceBeforeFencing(t *testing.T) {
	cfg := testConfig()
	cfg.SessionTimeout = time.Second
	g := startGroup(t, 3, cfg)
	old := g.controller(t)
	epoch, _ := old.c.Register(t.Context(), "n4", "a:4", "b7e2")
	old.c.Heartbeat(t.Context(), "n4", epoch, epoch)
	eventually(t, "n4 disponible", func() bool { return !broker(t, old, "n4").Fenced })

	// n4 deja de enviar heartbeats y el controlador queda aislado: el nuevo
	// no sabe cuándo fue el último y debe dar un plazo completo.
	g.net.Isolate(raft.NodeID(old.id))
	var next *member
	eventually(t, "otro controlador activo", func() bool {
		for _, m := range g.members {
			if m != old && m.log.IsController() {
				next = m
				return true
			}
		}
		return false
	})
	active := time.Now()
	eventually(t, "el nuevo controlador cerca a n4", func() bool { return broker(t, next, "n4").Fenced })
	if waited := time.Since(active); waited < cfg.SessionTimeout*9/10 {
		t.Errorf("cercado %v después de activarse; quiero tras la gracia de %v", waited, cfg.SessionTimeout)
	}
}

// call abre un cliente gRPC hacia addr.
func call(t *testing.T, addr string) controllerv1.ControllerClient {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return controllerv1.NewControllerClient(conn)
}

func TestGRPCServer_RegisterOnFollower_NotControllerWithAddressInTrailer(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	g.askFollower(t, "NOT_CONTROLLER con el identificador y la dirección del controlador", func(f, c *member) bool {
		addr := "127.0.0.1:9201"
		if _, err := c.c.Register(t.Context(), c.id, addr, "x"); err != nil {
			return false
		}
		var trailer grpcmd.MD
		resp, err := call(t, f.addr).RegisterBroker(t.Context(),
			&controllerv1.RegisterBrokerRequest{NodeId: "n4", ClientAddr: "a:4", IncarnationId: "b7e2"},
			grpc.Trailer(&trailer))
		return err == nil && resp.GetError() == bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER &&
			resp.GetControllerId() == c.id && slices.Equal(trailer.Get(ControllerTrailer), []string{addr})
	})
}

func TestGRPCServer_ClusterStatus_AnyNodeAnswersFromItsImage(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)
	epoch, _ := c.c.Register(t.Context(), "n4", "a:4", "b7e2")
	f := g.other(c)
	eventually(t, "el seguidor aplica el registro", func() bool {
		_, ok := f.log.Current().Broker("n4")
		return ok
	})

	resp, err := call(t, f.addr).ClusterStatus(t.Context(), &controllerv1.ClusterStatusRequest{})
	if err != nil {
		t.Fatalf("ClusterStatus: %v", err)
	}
	if resp.GetNodeId() != f.id || resp.GetIsController() || resp.GetLeaderId() != c.id || resp.GetTerm() == 0 {
		t.Errorf("respuesta = %v; quiero %s, no controlador, líder %s", resp, f.id, c.id)
	}
	if len(resp.GetBrokers()) != 1 || resp.GetBrokers()[0].GetBrokerEpoch() != epoch || !resp.GetBrokers()[0].GetFenced() {
		t.Errorf("nodos = %v; quiero n4 con epoch %d, cercado", resp.GetBrokers(), epoch)
	}
}
