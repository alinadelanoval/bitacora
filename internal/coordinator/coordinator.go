// Package coordinator coordina los grupos de consumidores en el controlador
// activo: atiende sus latidos, expulsa a quien deja de enviarlos y guarda el
// progreso que confirman.
//
// Las reglas son de internal/group y el estado vive en los metadatos
// replicados, así que un controlador nuevo continúa donde estaba el anterior.
// Los latidos no se replican: solo lo que cambian. Un controlador nuevo concede
// a todos los miembros un plazo de sesión completo antes de expulsar a ninguno.
package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alinadelanoval/bitacora/internal/controller"
	"github.com/alinadelanoval/bitacora/internal/group"
	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
)

// ErrInvalidRequest indica que a la petición le falta un campo o que uno no es
// válido.
var ErrInvalidRequest = errors.New("coordinator: petición no válida")

// Épocas de miembro con un significado especial en un latido.
const (
	EpochLeave int32 = -1 // salir del grupo
	EpochJoin  int32 = 0  // entrar, o volver a entrar sin particiones
)

// groupIDMax es la longitud máxima de un identificador de grupo
// (docs/contract.md, «Nombres»).
const groupIDMax = 64

// Config son los plazos de los grupos.
type Config struct {
	// HeartbeatInterval es cada cuánto debe latir un miembro; se le comunica
	// en cada respuesta.
	HeartbeatInterval time.Duration
	// SessionTimeout es lo que puede pasar un miembro sin latir antes de salir
	// del grupo.
	SessionTimeout time.Duration
	// RebalanceTimeout es lo que puede tardar un miembro en dejar las
	// particiones que se le piden antes de salir del grupo.
	RebalanceTimeout time.Duration
	// CheckInterval es cada cuánto se revisan los plazos.
	CheckInterval time.Duration
	// ProposeTimeout es lo que se espera a que se aplique una expulsión.
	ProposeTimeout time.Duration
}

// DefaultConfig devuelve latidos cada 3 s, 10 s de sesión, de modo que un
// miembro puede perder dos latidos sin salir, y 15 s para dejar particiones.
func DefaultConfig() Config {
	return Config{
		HeartbeatInterval: 3 * time.Second,
		SessionTimeout:    10 * time.Second,
		RebalanceTimeout:  15 * time.Second,
		CheckInterval:     500 * time.Millisecond,
		ProposeTimeout:    2 * time.Second,
	}
}

// Assignment es la respuesta a un latido.
type Assignment struct {
	MemberEpoch int32
	GroupEpoch  int32
	Usable      []group.Partition // las que el miembro puede usar ya
	Pending     []group.Partition // las que le tocan y otro aún no ha dejado
}

// Coordinator atiende a los grupos. Solo actúa mientras este nodo es el
// controlador activo; en los demás, sus métodos devuelven
// *metadata.NotControllerError. Es seguro desde varias goroutines.
type Coordinator struct {
	cfg    Config
	ml     metadata.MetadataLog
	status func() raft.Status
	logger *slog.Logger
	now    func() time.Time

	mu     sync.Mutex
	term   uint64 // término al que pertenecen groups; 0 si no es controlador
	groups map[string]*sessions

	expelled atomic.Int64 // miembros expulsados por plazo, para Expelled
}

// sessions son los plazos de los miembros de un grupo. Quien la tiene, por
// haber enviado a lock, es el único que decide sobre la membresía del grupo:
// así, un latido y una expulsión no se cruzan.
type sessions struct {
	lock    chan struct{}
	members map[string]session
}

type session struct {
	last        time.Time         // último latido
	revoking    []group.Partition // lo que se le ha pedido dejar
	revokeSince time.Time         // desde cuándo
}

// New devuelve el coordinador que guarda los grupos en ml. status da el estado
// del nodo Raft de este proceso.
func New(cfg Config, ml metadata.MetadataLog, status func() raft.Status, logger *slog.Logger) *Coordinator {
	if logger == nil {
		logger = slog.Default()
	}
	return &Coordinator{cfg: cfg, ml: ml, status: status, logger: logger, now: time.Now}
}

// Expelled es el número de miembros que este coordinador ha expulsado por
// vencer su sesión o su plazo de reequilibrio desde que se creó.
func (c *Coordinator) Expelled() int64 { return c.expelled.Load() }

// HeartbeatInterval devuelve cada cuánto debe latir un miembro.
func (c *Coordinator) HeartbeatInterval() time.Duration { return c.cfg.HeartbeatInterval }

// Heartbeat atiende un latido del miembro member del grupo id y devuelve su
// asignación. Según epoch, el miembro entra (EpochJoin), sale (EpochLeave) o
// late con su época vigente. owned son todas las particiones que tiene; topics,
// los temas a los que se suscribe, obligatorio al entrar.
//
// Devuelve ErrInvalidRequest, group.ErrUnknownMember, group.ErrStaleEpoch,
// *metadata.NotControllerError o metadata.ErrResultUnknown.
func (c *Coordinator) Heartbeat(ctx context.Context, id, member string, epoch int32, topics []string,
	owned []group.Partition) (Assignment, error) {
	switch {
	case !validGroupID(id):
		return Assignment{}, fmt.Errorf("%w: grupo %q", ErrInvalidRequest, id)
	case member == "" || epoch < EpochLeave || epoch == EpochJoin && len(topics) == 0:
		return Assignment{}, fmt.Errorf("%w: miembro %q, época %d, %d temas", ErrInvalidRequest, member, epoch, len(topics))
	}
	for _, t := range topics {
		if !controller.ValidTopicName(t) {
			return Assignment{}, fmt.Errorf("%w: tema %q", ErrInvalidRequest, t)
		}
	}
	s, err := c.acquire(ctx, id)
	if err != nil {
		return Assignment{}, err
	}
	defer s.release()

	var counts group.Counts
	st, err := c.update(ctx, id, func(img *metadata.Image, st group.State) (group.State, error) {
		counts = countsOf(img)
		switch epoch {
		case EpochLeave:
			return st.Remove(member), nil
		case EpochJoin:
			return st.Enter(member, topics, counts), nil
		}
		return st.Beat(member, epoch, topics, owned, counts)
	})
	if err != nil {
		return Assignment{}, err
	}
	if epoch == EpochLeave {
		delete(s.members, member)
		return Assignment{MemberEpoch: EpochLeave, GroupEpoch: st.Epoch}, nil
	}
	m, _ := st.Member(member)
	s.seen(m, c.now())
	usable, pending := st.Assignment(member, counts)
	return Assignment{MemberEpoch: m.Epoch, GroupEpoch: st.Epoch, Usable: usable, Pending: pending}, nil
}

// seen anota un latido de m. El plazo para dejar particiones empieza cuando se
// le piden, no en cada latido.
func (s *sessions) seen(m group.Member, now time.Time) {
	old := s.members[m.ID]
	next := session{last: now, revoking: m.Revoking, revokeSince: now}
	if slices.Equal(old.revoking, m.Revoking) {
		next.revokeSince = old.revokeSince
	}
	s.members[m.ID] = next
}

// update aplica change a la membresía del grupo id y la guarda si cambia.
// change puede llamarse más de una vez, siempre con el estado más reciente.
// Quien llama tiene el grupo.
func (c *Coordinator) update(ctx context.Context, id string,
	change func(*metadata.Image, group.State) (group.State, error)) (next group.State, err error) {
	var old group.State
	err = c.retryStale(func() error {
		img := c.ml.Current()
		g := img.Group(id)
		old = g.State
		var err error
		if next, err = change(img, old); err != nil || next.Equal(old) {
			return err
		}
		return c.ml.Propose(ctx, metadata.GroupChange{Group: id, Revision: g.Revision, State: next})
	})
	if err == nil {
		c.logChanges(id, old, next)
	}
	return next, err
}

// retryStale ejecuta try mientras este nodo sea el controlador y otro comando
// del mismo grupo se le adelante en el log.
func (c *Coordinator) retryStale(try func() error) error {
	for {
		if !c.ml.IsController() {
			return c.notController()
		}
		if err := try(); !errors.Is(err, metadata.ErrStaleGroup) {
			return err
		}
	}
}

// logChanges anota las transiciones entre dos estados de un grupo.
func (c *Coordinator) logChanges(id string, old, next group.State) {
	log := c.logger.With("group", id, "generation", next.Epoch)
	for _, m := range next.Members {
		prev, ok := old.Member(m.ID)
		if !ok {
			log.Info("miembro nuevo", "event", "member_joined", "member", m.ID, "topics", m.Topics)
		}
		if len(m.Revoking) > 0 && !slices.Equal(prev.Revoking, m.Revoking) {
			log.Info("particiones por dejar", "event", "member_revoking", "member", m.ID, "partitions", m.Revoking)
		}
		if !slices.Equal(prev.Current, m.Current) {
			log.Info("asignación cambiada", "event", "assignment_changed", "member", m.ID, "member_epoch", m.Epoch, "partitions", m.Current)
		}
	}
	for _, m := range old.Members {
		if _, ok := next.Member(m.ID); !ok {
			log.Info("miembro fuera del grupo", "event", "member_left", "member", m.ID, "partitions", m.Current)
		}
	}
}

// acquire da el uso exclusivo de los plazos del grupo id, que hay que devolver
// con release. Si este nodo acaba de pasar a ser el controlador, los plazos de
// un término anterior se olvidan.
func (c *Coordinator) acquire(ctx context.Context, id string) (*sessions, error) {
	c.mu.Lock()
	if !c.ml.IsController() {
		c.mu.Unlock()
		return nil, c.notController()
	}
	if term := c.status().Term; c.term != term {
		c.term, c.groups = term, map[string]*sessions{}
	}
	s := c.groups[id]
	if s == nil {
		s = &sessions{lock: make(chan struct{}, 1), members: map[string]session{}}
		c.groups[id] = s
	}
	c.mu.Unlock()
	select {
	case s.lock <- struct{}{}:
		return s, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *sessions) release() { <-s.lock }

func (c *Coordinator) notController() error {
	return metadata.NotControllerFor(c.status(), c.ml.Current())
}

// countsOf da las particiones de cada tema de img.
func countsOf(img *metadata.Image) group.Counts {
	return func(topic string) int32 {
		t, _ := img.Topic(topic)
		return int32(len(t.Partitions))
	}
}

// validGroupID indica si id es un identificador de grupo admitido: los mismos
// caracteres que un nombre de tema, hasta 64.
func validGroupID(id string) bool { return len(id) <= groupIDMax && controller.ValidTopicName(id) }
