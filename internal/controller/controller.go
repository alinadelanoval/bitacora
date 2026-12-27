// Package controller contiene el controlador de metadatos: el registro de
// los nodos, sus sesiones con heartbeats y el cercado de los que dejan de
// enviarlos, más el servicio gRPC interno que lo expone y el agente con el
// que cada nodo se registra y mantiene su sesión.
//
// Las sesiones no se replican: solo existen en la memoria del controlador
// activo. Un controlador nuevo empieza con la tabla vacía y concede a todos
// los nodos disponibles un periodo de gracia igual al plazo de sesión antes
// de cercar a ninguno.
package controller

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
)

// ErrInvalidRequest indica que a la petición le falta un campo obligatorio.
var ErrInvalidRequest = errors.New("controller: petición incompleta")

// ErrDuplicateRegistration indica que otra encarnación del mismo nodo sigue
// con su sesión válida: puede haber dos procesos con el mismo identificador.
// Se resuelve solo cuando la sesión de la encarnación anterior caduca.
var ErrDuplicateRegistration = errors.New("controller: otra encarnación del nodo mantiene su sesión")

// ErrStaleBroker indica que el nodo no está registrado con el epoch que
// envía: es de una encarnación anterior o no se ha registrado. Debe
// registrarse otra vez.
var ErrStaleBroker = errors.New("controller: nodo no registrado con ese epoch")

// Config son los plazos del controlador.
type Config struct {
	// SessionTimeout es lo que puede pasar un nodo sin enviar heartbeats
	// antes de que se le cerque. También es la duración de la gracia que
	// concede un controlador nuevo.
	SessionTimeout time.Duration
	// CheckInterval es cada cuánto se revisan las sesiones.
	CheckInterval time.Duration
	// ProposeTimeout es lo que espera el controlador a que se aplique cada
	// comando que propone por su cuenta.
	ProposeTimeout time.Duration
}

// DefaultConfig devuelve los plazos del clúster: sesión de 6 s, revisada
// cada 500 ms, con heartbeats cada segundo (DefaultAgentConfig).
func DefaultConfig() Config {
	return Config{
		SessionTimeout: 6 * time.Second,
		CheckInterval:  500 * time.Millisecond,
		ProposeTimeout: 2 * time.Second,
	}
}

// session es lo que el controlador sabe del último heartbeat de un nodo. La
// hora es del reloj monótono de este proceso.
type session struct {
	epoch uint64
	last  time.Time
}

// Controller registra nodos, renueva sus sesiones y cerca a los que dejan de
// enviar heartbeats. Solo actúa mientras ml dice que este nodo es el
// controlador activo; en los demás nodos sus métodos devuelven
// *metadata.NotControllerError. Es seguro desde varias goroutines.
type Controller struct {
	cfg    Config
	ml     metadata.MetadataLog
	status func() raft.Status
	logger *slog.Logger

	mu         sync.Mutex
	activeTerm uint64             // término en que se llenó la tabla; 0 si no es controlador
	sessions   map[string]session // por nodo; solo válida en activeTerm
}

// New devuelve el controlador que actúa sobre ml. status da el estado del
// nodo Raft de este proceso.
func New(cfg Config, ml metadata.MetadataLog, status func() raft.Status, logger *slog.Logger) *Controller {
	if logger == nil {
		logger = slog.Default()
	}
	return &Controller{cfg: cfg, ml: ml, status: status, logger: logger, sessions: make(map[string]session)}
}

// syncLocked comprueba si este nodo es el controlador activo y, si acaba de
// serlo en un término nuevo, llena la tabla de sesiones: cada nodo
// disponible cuenta como visto ahora, lo que le concede un plazo de sesión
// completo de gracia. Devuelve si es el controlador activo. c.mu debe estar
// tomado.
func (c *Controller) syncLocked(now time.Time) bool {
	st := c.status()
	if !c.ml.IsController() {
		if c.activeTerm != 0 {
			c.activeTerm = 0
			c.sessions = make(map[string]session)
		}
		return false
	}
	if c.activeTerm == st.Term {
		return true
	}
	c.activeTerm = st.Term
	c.sessions = make(map[string]session)
	img := c.ml.Current()
	for _, b := range img.Brokers() {
		if !b.Fenced {
			c.sessions[b.Node] = session{epoch: b.Epoch, last: now}
		}
	}
	c.logger.Info("tabla de sesiones nueva; periodo de gracia", "event", "controller_sessions_reset",
		"term", st.Term, "brokers", len(c.sessions), "grace_ms", c.cfg.SessionTimeout.Milliseconds())
	return true
}

// notController devuelve el error de un nodo que no es el controlador activo.
func (c *Controller) notController() error {
	return metadata.NotControllerFor(c.status(), c.ml.Current())
}

// Register da de alta la encarnación incarnation del nodo node, que atiende a
// los clientes en addr, y devuelve su epoch. Si esa encarnación ya está
// registrada, devuelve el mismo epoch sin escribir nada. Una encarnación
// nueva empieza cercada.
//
// Devuelve ErrInvalidRequest, ErrDuplicateRegistration,
// *metadata.NotControllerError o metadata.ErrResultUnknown; en este último
// caso, reintentar con la misma encarnación es seguro.
func (c *Controller) Register(ctx context.Context, node, addr, incarnation string) (uint64, error) {
	if node == "" || addr == "" || incarnation == "" {
		return 0, ErrInvalidRequest
	}
	now := time.Now()
	c.mu.Lock()
	if !c.syncLocked(now) {
		c.mu.Unlock()
		return 0, c.notController()
	}
	if old, ok := c.ml.Current().Broker(node); ok {
		if old.Incarnation == incarnation {
			c.mu.Unlock()
			return old.Epoch, nil
		}
		s, has := c.sessions[node]
		if !old.Fenced && has && s.epoch == old.Epoch && now.Sub(s.last) <= c.cfg.SessionTimeout {
			c.mu.Unlock()
			return 0, ErrDuplicateRegistration
		}
	}
	c.mu.Unlock()

	err := c.ml.Propose(ctx, metadata.RegisterBroker{Node: node, Addr: addr, Incarnation: incarnation})
	if err != nil {
		return 0, err
	}
	b, ok := c.ml.Current().Broker(node)
	if !ok || b.Incarnation != incarnation {
		// Otra encarnación se registró a la vez y quedó después en el log.
		return 0, ErrDuplicateRegistration
	}
	c.mu.Lock()
	c.sessions[node] = session{epoch: b.Epoch, last: time.Now()}
	c.mu.Unlock()
	c.logger.Info("nodo registrado", "event", "broker_registered", "broker", node, "broker_epoch", b.Epoch, "client_addr", addr)
	return b.Epoch, nil
}

// Heartbeat renueva la sesión del nodo node con epoch epoch y devuelve si
// está cercado. Si está cercado y ya ha aplicado sus metadatos hasta su
// propio registro (applied >= epoch), le quita el cercado.
//
// Devuelve ErrStaleBroker si el nodo no está registrado con ese epoch, o
// *metadata.NotControllerError.
func (c *Controller) Heartbeat(ctx context.Context, node string, epoch, applied uint64) (bool, error) {
	now := time.Now()
	c.mu.Lock()
	if !c.syncLocked(now) {
		c.mu.Unlock()
		return false, c.notController()
	}
	b, ok := c.ml.Current().Broker(node)
	if !ok || b.Epoch != epoch {
		c.mu.Unlock()
		return false, ErrStaleBroker
	}
	c.sessions[node] = session{epoch: epoch, last: now}
	c.mu.Unlock()

	if !b.Fenced || applied < epoch {
		return b.Fenced, nil
	}
	err := c.ml.Propose(ctx, metadata.UnfenceBroker{Node: node, Epoch: epoch})
	var nc *metadata.NotControllerError
	switch {
	case err == nil:
		c.logger.Info("nodo disponible", "event", "broker_unfenced", "broker", node, "broker_epoch", epoch, "applied_index", applied)
		return false, nil
	case errors.As(err, &nc):
		return false, err
	default:
		// Sigue cercado; el siguiente heartbeat lo vuelve a intentar.
		c.logger.Warn("no se pudo quitar el cercado", "broker", node, "broker_epoch", epoch, "err", err)
		return true, nil
	}
}

// Run revisa cada CheckInterval las sesiones, para cercar a los nodos
// disponibles que llevan más de SessionTimeout sin enviar heartbeats, y las
// particiones, para que ninguna dependa de un nodo cercado (repair). Bloquea
// hasta que se cancela ctx.
func (c *Controller) Run(ctx context.Context) {
	t := time.NewTicker(c.cfg.CheckInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.check(ctx)
			c.repair(ctx)
		}
	}
}

// check propone FenceBroker para cada nodo disponible cuya sesión ha
// caducado.
func (c *Controller) check(ctx context.Context) {
	now := time.Now()
	type expired struct {
		b      metadata.Broker
		silent time.Duration
	}
	var fence []expired
	c.mu.Lock()
	if !c.syncLocked(now) {
		c.mu.Unlock()
		return
	}
	for _, b := range c.ml.Current().Brokers() {
		if b.Fenced {
			continue
		}
		s, ok := c.sessions[b.Node]
		if !ok || s.epoch != b.Epoch {
			// Un registro que este controlador no ha visto: cuenta desde ahora.
			c.sessions[b.Node] = session{epoch: b.Epoch, last: now}
			continue
		}
		if silent := now.Sub(s.last); silent > c.cfg.SessionTimeout {
			fence = append(fence, expired{b, silent})
		}
	}
	c.mu.Unlock()

	for _, e := range fence {
		pctx, cancel := context.WithTimeout(ctx, c.cfg.ProposeTimeout)
		err := c.ml.Propose(pctx, metadata.FenceBroker{Node: e.b.Node, Epoch: e.b.Epoch})
		cancel()
		if err != nil {
			c.logger.Warn("no se pudo cercar", "broker", e.b.Node, "broker_epoch", e.b.Epoch, "err", err)
			continue
		}
		c.logger.Info("nodo cercado por falta de heartbeats", "event", "broker_fenced", "broker", e.b.Node,
			"broker_epoch", e.b.Epoch, "silent_ms", e.silent.Milliseconds())
	}
}
