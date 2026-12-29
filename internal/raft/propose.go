package raft

import (
	"context"
	"errors"
	"fmt"
)

// Result es el resultado de un comando propuesto: el índice que ocupó en el
// log y lo que devolvió la FSM al aplicarlo.
type Result struct {
	Index    uint64
	Response any
}

// NotLeaderError indica que el nodo no es el líder y no ha añadido el comando
// a su log. Reintentar en el líder es seguro.
type NotLeaderError struct {
	Leader NodeID // líder conocido; vacío si el nodo no conoce ninguno
}

func (e *NotLeaderError) Error() string {
	if e.Leader == "" {
		return "raft: el nodo no es el líder y no conoce ninguno"
	}
	return fmt.Sprintf("raft: el nodo no es el líder; líder conocido: %s", e.Leader)
}

// ErrResultUnknown indica que el comando llegó al log del líder pero no se
// sabe si se aplicará: el nodo dejó de ser líder, se detuvo o venció el plazo
// antes de aplicarlo. Puede acabar aplicado o descartado; reintentarlo sin
// más podría aplicarlo dos veces.
var ErrResultUnknown = errors.New("raft: resultado desconocido")

// ErrCommandTooLarge indica que el comando ocupa más de lo que cabe en un
// mensaje entre nodos. No se ha añadido a ningún log, y repetirlo daría lo
// mismo.
var ErrCommandTooLarge = errors.New("raft: comando demasiado grande")

// LeaderChange es un aviso de cambio de liderazgo.
type LeaderChange struct {
	Term     uint64
	Leader   NodeID // líder conocido en Term; vacío si no se conoce
	IsLeader bool   // true si el líder es este nodo
}

// proposeRequest es una propuesta en el buzón del nodo.
type proposeRequest struct {
	cmd []byte
}

// proposeAccepted es la respuesta del nodo a una propuesta que ha añadido a
// su log: el índice y el canal por el que llegará el resultado.
type proposeAccepted struct {
	index uint64
	done  <-chan proposeResult
}

// Propose propone el comando cmd y espera a que se aplique en este nodo.
// Devuelve el índice que ocupó y lo que devolvió la FSM. Es seguro llamarlo
// desde varias goroutines.
//
// Un comando que no cabe en MaxAppendBytes se rechaza con ErrCommandTooLarge.
// Si el nodo no es el líder devuelve *NotLeaderError, y el comando no se ha
// añadido a ningún log. Si el nodo deja de ser líder o se detiene, o vence
// ctx, después de añadir el comando y antes de aplicarlo, devuelve
// ErrResultUnknown: el comando puede aplicarse o no. Si ctx vence antes de
// que el nodo reciba la propuesta, devuelve el error de ctx.
func (n *Node) Propose(ctx context.Context, cmd []byte) (Result, error) {
	select {
	case <-n.stopCh:
		// Sin esta comprobación, el select de abajo podría dejar la propuesta
		// en el buzón de un nodo ya detenido.
		return Result{}, ErrStopped
	default:
	}
	if size := entrySize(Entry{Command: cmd}); size > n.cfg.MaxAppendBytes {
		return Result{}, fmt.Errorf("%w: %d bytes, con un máximo de %d", ErrCommandTooLarge, size, n.cfg.MaxAppendBytes)
	}
	m := inboxMsg{req: proposeRequest{cmd: cmd}, resp: make(chan inboxResp, 1)}
	select {
	case n.inbox <- m:
	case <-ctx.Done():
		return Result{}, ctx.Err()
	case <-n.stopCh:
		return Result{}, ErrStopped
	}

	var r inboxResp
	select {
	case r = <-m.resp:
	case <-ctx.Done():
		return Result{}, ErrResultUnknown
	case <-n.stopCh:
		// Un error de almacenamiento al atender esta propuesta cierra stopCh
		// antes de que la goroutine principal escriba la respuesta. Cuando esa
		// goroutine termina, la respuesta ya está en el canal si llegó a
		// atenderla; si no está, el resultado es desconocido.
		select {
		case <-n.doneCh:
		case <-ctx.Done():
			return Result{}, ErrResultUnknown
		}
		select {
		case r = <-m.resp:
		default:
			return Result{}, ErrResultUnknown
		}
	}
	if r.err != nil {
		return Result{}, r.err
	}
	acc := r.resp.(proposeAccepted)

	select {
	case r := <-acc.done:
		if r.err != nil {
			return Result{Index: acc.index}, r.err
		}
		return Result{Index: acc.index, Response: r.resp}, nil
	case <-ctx.Done():
		return Result{Index: acc.index}, ErrResultUnknown
	case <-n.stopCh:
		return Result{Index: acc.index}, ErrResultUnknown
	}
}

// LeaderChanges devuelve el canal de avisos de cambio de liderazgo. Guarda
// solo el último aviso sin leer: si llegan varios antes de leerlo, se pierden
// los intermedios y queda el más reciente, para que el nodo no espere nunca a
// quien lee. El término de cada aviso permite notar los saltos.
func (n *Node) LeaderChanges() <-chan LeaderChange {
	return n.leaderCh
}

// handlePropose añade el comando al log si el nodo es líder y lo envía a los
// seguidores sin esperar al siguiente latido.
func (n *Node) handlePropose(req proposeRequest) (proposeAccepted, error) {
	if n.role != Leader || n.lead == nil {
		return proposeAccepted{}, &NotLeaderError{Leader: n.leader}
	}
	// El canal se registra antes de añadir la entrada: en un grupo de un solo
	// nodo, añadirla ya la confirma.
	index := n.raftLog.LastIndex() + 1
	done := make(chan proposeResult, 1)
	n.pending[index] = done
	if _, err := n.appendLocal(EntryCommand, req.cmd); err != nil {
		delete(n.pending, index)
		return proposeAccepted{}, err
	}
	n.replicateAll()
	return proposeAccepted{index: index, done: done}, nil
}

// failPending responde ErrResultUnknown a todas las propuestas que esperan.
// Se llama al dejar de ser líder: sus entradas pueden confirmarse con el
// líder siguiente o desaparecer, y este nodo ya no lo sabrá.
func (n *Node) failPending() {
	for index, done := range n.pending {
		done <- proposeResult{err: ErrResultUnknown}
		delete(n.pending, index)
	}
}

// notifyLeader deja en el canal de avisos el liderazgo actual si ha cambiado
// desde el último aviso. Si hay un aviso sin leer, lo sustituye.
func (n *Node) notifyLeader() {
	cur := LeaderChange{Term: n.state.CurrentTerm, Leader: n.leader, IsLeader: n.role == Leader}
	last := n.lastNotice
	if cur.Leader == last.Leader && cur.IsLeader == last.IsLeader && (cur.Leader == "" || cur.Term == last.Term) {
		return
	}
	n.lastNotice = cur
	// Solo esta goroutine escribe en el canal: tras vaciarlo, el envío cabe.
	select {
	case <-n.leaderCh:
	default:
	}
	n.leaderCh <- cur
}
