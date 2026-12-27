package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// AgentConfig configura el agente con el que un nodo se registra y mantiene
// su sesión.
type AgentConfig struct {
	// Node es el identificador del nodo y Addr, su dirección para clientes.
	Node string
	Addr string
	// Peers son las direcciones del servicio Controller de los nodos del
	// grupo de metadatos, incluido este, por identificador.
	Peers map[string]string
	// Applied devuelve el índice hasta el que este nodo ha aplicado sus
	// metadatos.
	Applied func() uint64
	// Interval es cada cuánto se envía un heartbeat.
	Interval time.Duration
	// RPCTimeout es lo que se espera cada respuesta.
	RPCTimeout time.Duration
	// Logger recibe los cambios de registro y de cercado. Si es nil, se usa
	// slog.Default.
	Logger *slog.Logger
	// DialOptions se añaden a cada conexión con el servicio Controller;
	// bitacorad pasa ahí el token de clúster.
	DialOptions []grpc.DialOption
}

// DefaultAgentConfig devuelve la configuración del agente con heartbeats
// cada segundo.
func DefaultAgentConfig(node, addr string, peers map[string]string, applied func() uint64) AgentConfig {
	return AgentConfig{
		Node: node, Addr: addr, Peers: peers, Applied: applied,
		Interval: time.Second, RPCTimeout: time.Second,
	}
}

// Agent registra este nodo en el controlador activo y le envía un heartbeat
// cada Interval. Si el nodo al que llama no es el controlador, sigue la
// redirección; si no responde, prueba con el siguiente. Si el controlador ya
// no reconoce su epoch, se registra otra vez con la misma encarnación.
type Agent struct {
	cfg         AgentConfig
	logger      *slog.Logger
	incarnation string
	order       []string // identificadores de Peers, ordenados
	clients     map[string]controllerv1.ControllerClient
	conns       []*grpc.ClientConn

	target int // índice en order del nodo al que se llama
	epoch  atomic.Uint64
	fenced atomic.Bool
}

// NewAgent crea el agente con una encarnación nueva, elegida al azar. No
// abre conexiones hasta la primera llamada.
func NewAgent(cfg AgentConfig) (*Agent, error) {
	if cfg.Node == "" || cfg.Addr == "" || len(cfg.Peers) == 0 || cfg.Applied == nil {
		return nil, errors.New("controller: AgentConfig incompleta")
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("controller: encarnación: %w", err)
	}
	a := &Agent{
		cfg: cfg, logger: cfg.Logger, incarnation: hex.EncodeToString(raw[:]),
		order:   slices.Sorted(maps.Keys(cfg.Peers)),
		clients: make(map[string]controllerv1.ControllerClient, len(cfg.Peers)),
	}
	if a.logger == nil {
		a.logger = slog.Default()
	}
	for _, id := range a.order {
		conn, err := grpc.NewClient("passthrough:///"+cfg.Peers[id], append([]grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDisableRetry(),
			grpc.WithDisableServiceConfig(),
		}, cfg.DialOptions...)...)
		if err != nil {
			a.close()
			return nil, fmt.Errorf("controller: cliente gRPC para %s: %w", id, err)
		}
		a.conns = append(a.conns, conn)
		a.clients[id] = controllerv1.NewControllerClient(conn)
	}
	return a, nil
}

// Incarnation devuelve el identificador de esta encarnación.
func (a *Agent) Incarnation() string { return a.incarnation }

// Epoch devuelve el epoch recibido al registrarse; 0 si aún no lo está.
func (a *Agent) Epoch() uint64 { return a.epoch.Load() }

// Fenced indica si el controlador dijo, en la última respuesta, que este
// nodo está cercado. Antes de registrarse se considera cercado.
func (a *Agent) Fenced() bool { return a.epoch.Load() == 0 || a.fenced.Load() }

// Run registra el nodo y envía heartbeats hasta que se cancela ctx. Al
// terminar cierra las conexiones.
func (a *Agent) Run(ctx context.Context) {
	defer a.close()
	t := time.NewTicker(a.cfg.Interval)
	defer t.Stop()
	for {
		a.step(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// step hace un registro o un heartbeat. Si la respuesta manda a otro nodo o
// pide registrarse otra vez, lo repite enseguida, como mucho una vez por
// nodo del grupo.
func (a *Agent) step(ctx context.Context) {
	for range len(a.order) + 1 {
		if ctx.Err() != nil {
			return
		}
		var again bool
		if a.epoch.Load() == 0 {
			again = a.register(ctx)
		} else {
			again = a.heartbeat(ctx)
		}
		if !again {
			return
		}
	}
}

// register envía RegisterBroker al nodo actual. Devuelve si hay que
// repetir enseguida.
func (a *Agent) register(ctx context.Context) bool {
	id := a.order[a.target]
	rctx, cancel := context.WithTimeout(ctx, a.cfg.RPCTimeout)
	defer cancel()
	resp, err := a.clients[id].RegisterBroker(rctx, &controllerv1.RegisterBrokerRequest{
		NodeId: a.cfg.Node, ClientAddr: a.cfg.Addr, IncarnationId: a.incarnation,
	})
	if err != nil {
		a.next()
		return true
	}
	switch resp.GetError() {
	case bitacorav1.ErrorCode_ERROR_CODE_NONE:
		a.epoch.Store(resp.GetBrokerEpoch())
		a.fenced.Store(true)
		a.logger.Info("nodo registrado en el controlador", "event", "registered", "node", a.cfg.Node,
			"controller", id, "broker_epoch", resp.GetBrokerEpoch(), "incarnation", a.incarnation)
		return false
	case bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER:
		return a.follow(resp.GetControllerId())
	default:
		// Registro incierto, o la encarnación anterior aún tiene sesión: se
		// reintenta en el siguiente ciclo con la misma encarnación.
		a.logger.Warn("registro rechazado; se reintentará", "node", a.cfg.Node,
			"controller", id, "error", resp.GetError().String())
		return false
	}
}

// heartbeat envía BrokerHeartbeat al nodo actual. Devuelve si hay que
// repetir enseguida.
func (a *Agent) heartbeat(ctx context.Context) bool {
	id := a.order[a.target]
	rctx, cancel := context.WithTimeout(ctx, a.cfg.RPCTimeout)
	defer cancel()
	epoch := a.epoch.Load()
	resp, err := a.clients[id].BrokerHeartbeat(rctx, &controllerv1.BrokerHeartbeatRequest{
		NodeId: a.cfg.Node, BrokerEpoch: epoch, AppliedIndex: a.cfg.Applied(),
	})
	if err != nil {
		a.next()
		return true
	}
	switch resp.GetError() {
	case bitacorav1.ErrorCode_ERROR_CODE_NONE:
		if old := a.fenced.Swap(resp.GetFenced()); old != resp.GetFenced() {
			msg, event := "nodo disponible", "available"
			if resp.GetFenced() {
				msg, event = "nodo cercado", "fenced"
			}
			a.logger.Info(msg, "event", event, "node", a.cfg.Node, "broker_epoch", epoch)
		}
		return false
	case bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER:
		return a.follow(resp.GetControllerId())
	case bitacorav1.ErrorCode_ERROR_CODE_UNKNOWN_MEMBER:
		a.logger.Info("el controlador no reconoce el epoch; nuevo registro", "node", a.cfg.Node, "broker_epoch", epoch)
		a.epoch.Store(0)
		return true
	default:
		return false
	}
}

// follow pasa a llamar al controlador id, si es del grupo, o al siguiente
// nodo si no se conoce. Devuelve si hay que repetir enseguida.
func (a *Agent) follow(id string) bool {
	if i := slices.Index(a.order, id); i >= 0 && i != a.target {
		a.target = i
		return true
	}
	a.next()
	return id == "" // sin controlador conocido: probar otro nodo
}

// next pasa al siguiente nodo del grupo.
func (a *Agent) next() { a.target = (a.target + 1) % len(a.order) }

func (a *Agent) close() {
	for _, c := range a.conns {
		c.Close()
	}
}
