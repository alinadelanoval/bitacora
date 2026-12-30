package metadata

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/alinadelanoval/bitacora/internal/raft"
)

// MetadataLog es lo que el resto del nodo usa de los metadatos: leer la
// imagen, enterarse de que cambia, proponer comandos y saber si este nodo es
// el controlador activo.
type MetadataLog interface {
	// Current devuelve la última imagen aplicada en este nodo. No bloquea.
	Current() *Image
	// Watch devuelve un canal que avisa de que hay una imagen nueva; los
	// avisos sin leer se funden en uno. Se cierra al cancelar ctx.
	Watch(ctx context.Context) <-chan struct{}
	// Propose escribe cmd en el log y vuelve cuando está aplicado en este
	// nodo.
	Propose(ctx context.Context, cmd Command) error
	// IsController indica si este nodo es el controlador activo.
	IsController() bool
}

// ErrResultUnknown indica que un comando llegó al log del controlador pero
// no se sabe si se aplicará: puede acabar aplicado o descartado. Es el mismo
// error que devuelve raft.Node.Propose.
var ErrResultUnknown = raft.ErrResultUnknown

// ErrCommandTooLarge indica que un comando no cabe en un mensaje entre nodos.
// No se ha escrito nada, y repetirlo daría lo mismo.
var ErrCommandTooLarge = raft.ErrCommandTooLarge

// NotControllerError indica que este nodo no es el controlador activo y no
// ha escrito el comando. Reintentar en el controlador es seguro.
type NotControllerError struct {
	Leader string // controlador conocido; vacío si no se conoce
	Addr   string // su dirección para clientes; vacía si no se conoce
}

func (e *NotControllerError) Error() string {
	if e.Leader == "" {
		return "metadata: el nodo no es el controlador y no conoce ninguno"
	}
	return fmt.Sprintf("metadata: el nodo no es el controlador; controlador: %s (%s)", e.Leader, e.Addr)
}

// barrierTimeout es lo que espera un controlador nuevo a que se aplique su
// barrera antes de volver a intentarlo.
const barrierTimeout = 2 * time.Second

// Log implementa MetadataLog sobre un nodo Raft cuya máquina de estados es
// fsm.
//
// Un nodo pasa a ser el controlador activo cuando es líder y ha aplicado una
// barrera propuesta en su término: desde ese momento su imagen incluye todo
// lo confirmado por los líderes anteriores.
type Log struct {
	node   *raft.Node
	fsm    *FSM
	logger *slog.Logger

	controllerTerm atomic.Uint64 // término con la barrera aplicada; 0 si no hay
}

var _ MetadataLog = (*Log)(nil)

// NewLog devuelve el MetadataLog de node, cuya máquina de estados debe ser
// fsm. Hasta que se llama a Run, IsController devuelve false.
func NewLog(node *raft.Node, fsm *FSM, logger *slog.Logger) *Log {
	if logger == nil {
		logger = slog.Default()
	}
	return &Log{node: node, fsm: fsm, logger: logger}
}

// Current devuelve la última imagen aplicada en este nodo.
func (l *Log) Current() *Image { return l.fsm.Current() }

// Watch avisa de cada imagen nueva, como FSM.Watch.
func (l *Log) Watch(ctx context.Context) <-chan struct{} { return l.fsm.Watch(ctx) }

// IsController indica si este nodo es el controlador activo: líder del
// término en el que aplicó su barrera.
func (l *Log) IsController() bool {
	term := l.controllerTerm.Load()
	if term == 0 {
		return false
	}
	st := l.node.Status()
	return st.Role == raft.Leader && st.Term == term
}

// Propose escribe cmd en el log y vuelve cuando está aplicado en este nodo.
// Devuelve:
//   - nil si se aplicó;
//   - *NotControllerError si este nodo no es el controlador activo, sin
//     haber escrito nada;
//   - el error con el que la máquina de estados lo rechazó, como
//     ErrUnknownBroker o ErrStaleEpoch;
//   - ErrCommandTooLarge si el comando no cabe en un mensaje entre nodos;
//   - ErrResultUnknown si el comando llegó al log y no se sabe si se
//     aplicará; reintentarlo sin más podría aplicarlo dos veces.
//
// Es segura desde varias goroutines.
func (l *Log) Propose(ctx context.Context, cmd Command) error {
	if !l.IsController() {
		return l.notController()
	}
	b, err := Encode(cmd)
	if err != nil {
		return err
	}
	res, err := l.node.Propose(ctx, b)
	var nl *raft.NotLeaderError
	switch {
	case errors.As(err, &nl):
		return l.notController()
	case err != nil:
		return err
	}
	if rejected, ok := res.Response.(error); ok {
		return rejected
	}
	return nil
}

// notController construye el error para quien llamó a un nodo que no es el
// controlador activo.
func (l *Log) notController() error {
	return NotControllerFor(l.node.Status(), l.Current())
}

// NotControllerFor devuelve el error que da un nodo con estado st e imagen
// img cuando no es el controlador activo: el líder que conoce y, si ese
// líder se ha registrado, su dirección para clientes. Si no conoce líder, o
// el líder es el propio nodo y aún no ha aplicado su barrera, el error va
// vacío: no hay otro nodo al que mandar al cliente.
func NotControllerFor(st raft.Status, img *Image) *NotControllerError {
	if st.Leader == "" || st.Leader == st.ID {
		return &NotControllerError{}
	}
	e := &NotControllerError{Leader: string(st.Leader)}
	if b, ok := img.Broker(e.Leader); ok {
		e.Addr = b.Addr
	}
	return e
}

// Run sigue los cambios de liderazgo del nodo y, cada vez que este pasa a
// ser líder, propone una barrera y espera a que se aplique antes de actuar
// como controlador. Bloquea hasta que se cancela ctx o el nodo se detiene;
// debe llamarse una sola vez.
func (l *Log) Run(ctx context.Context) {
	changes := l.node.LeaderChanges()
	for {
		select {
		case <-ctx.Done():
			l.step(0)
			return
		case <-l.node.Done():
			l.step(0)
			return
		case ch := <-changes:
			l.step(0)
			if ch.IsLeader {
				l.establish(ctx, ch.Term)
			}
		}
	}
}

// establish propone la barrera del término term hasta que se aplica o el
// nodo deja de ser líder de ese término.
func (l *Log) establish(ctx context.Context, term uint64) {
	barrier, err := Encode(Barrier{})
	if err != nil {
		panic(err) // Barrier siempre se codifica
	}
	for {
		bctx, cancel := context.WithTimeout(ctx, barrierTimeout)
		_, err := l.node.Propose(bctx, barrier)
		cancel()
		if st := l.node.Status(); st.Role != raft.Leader || st.Term != term || ctx.Err() != nil {
			return
		}
		if err == nil {
			l.step(term)
			return
		}
		if errors.Is(err, raft.ErrStopped) {
			return
		}
		l.logger.Warn("barrera del controlador sin aplicar; se reintenta",
			"node", string(l.node.Status().ID), "term", term, "err", err)
	}
}

// step fija el término en el que este nodo es el controlador activo (0 si no
// lo es) y registra el cambio.
func (l *Log) step(term uint64) {
	old := l.controllerTerm.Swap(term)
	if old == term {
		return
	}
	if term != 0 {
		l.logger.Info("controlador activo", "event", "controller_started", "term", term,
			"applied_index", l.Current().Index())
	} else {
		l.logger.Info("deja de ser el controlador activo", "event", "controller_stopped", "term", old)
	}
}
