package raft

import (
	"context"
	"fmt"
	"time"
)

// leaderState es el estado que un nodo solo tiene mientras es líder de un
// término. Lo crea runLeader al empezar y se descarta al dejar de ser líder.
type leaderState struct {
	ctx      context.Context
	progress map[NodeID]*followerProgress
	// results recibe la respuesta de cada AppendEntries enviado en este
	// término. Como cada seguidor tiene como mucho un envío sin respuesta, con
	// un hueco por seguidor ningún envío espera al escribir.
	results chan appendResult
}

// followerProgress es lo que el líder sabe de la replicación en un seguidor.
type followerProgress struct {
	next        uint64    // siguiente entrada que se le enviará
	match       uint64    // última entrada que se sabe que tiene igual que el líder
	inflight    bool      // hay un AppendEntries enviado sin respuesta
	lastContact time.Time // última respuesta recibida en este término, con reloj monotónico
}

// appendResult es el resultado de un AppendEntries enviado a peer: lo que se
// envió y lo que respondió.
type appendResult struct {
	peer  NodeID
	prev  uint64 // PrevLogIndex del envío
	count uint64 // número de entradas enviadas
	resp  AppendEntriesResponse
	err   error
}

// runLeader ejecuta el papel de líder: añade la entrada vacía del término,
// replica el log a los seguidores en cada intervalo de latido y en cuanto hay
// entradas nuevas, y confirma lo que tiene una mayoría. Vuelve cuando el nodo
// deja de ser líder o se detiene. Deja de serlo al ver un término mayor o si
// pasa un plazo de elección sin respuesta de una mayoría.
func (n *Node) runLeader(ctx context.Context) {
	now := time.Now()
	n.lead = &leaderState{
		ctx:      ctx,
		progress: make(map[NodeID]*followerProgress, len(n.cfg.Peers)),
		results:  make(chan appendResult, len(n.cfg.Peers)),
	}
	defer func() { n.lead = nil }()
	next := n.raftLog.LastIndex() + 1
	for _, peer := range n.cfg.Peers {
		// Contar desde ahora el último contacto da a cada seguidor un plazo
		// completo para responder antes de comprobar la mayoría.
		n.lead.progress[peer] = &followerProgress{next: next, lastContact: now}
	}

	// La entrada vacía permite confirmar en este término las entradas
	// heredadas de líderes anteriores aunque no llegue ninguna propuesta.
	if _, err := n.appendLocal(EntryNoop, nil); err != nil {
		n.setRole(Follower)
		return
	}
	n.replicateAll()

	ticker := time.NewTicker(n.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for n.role == Leader {
		select {
		case m := <-n.inbox:
			n.handle(m)
		case r := <-n.lead.results:
			n.handleAppendResult(r)
		case <-ticker.C:
			if !n.hasQuorumContact() {
				// Sin mayoría no puede confirmar nada: retirarse permite a
				// quien espera reintentar en otro nodo.
				n.log.Info("sin respuesta de una mayoría durante un plazo de elección; deja de ser líder",
					"term", n.state.CurrentTerm)
				n.leader = ""
				n.setRole(Follower)
				return
			}
			n.replicateAll()
		case <-n.stopCh:
			return
		}
	}
}

// appendLocal añade al log del líder una entrada del término actual y
// devuelve su índice.
func (n *Node) appendLocal(typ EntryType, cmd []byte) (uint64, error) {
	e := Entry{Index: n.raftLog.LastIndex() + 1, Term: n.state.CurrentTerm, Type: typ, Command: cmd}
	if err := n.raftLog.Append(e); err != nil {
		return 0, n.fatal(fmt.Errorf("añadir la entrada %d al log: %w", e.Index, err))
	}
	n.advanceCommit() // en un grupo de un solo nodo, la entrada ya tiene mayoría
	n.publish()
	return e.Index, nil
}

// replicateAll envía un AppendEntries a cada seguidor que no tenga uno sin
// responder. Sirve a la vez de latido y de replicación.
func (n *Node) replicateAll() {
	for _, peer := range n.cfg.Peers {
		n.sendAppend(peer)
	}
}

// sendAppend envía a peer, si no tiene un envío sin responder, las entradas
// desde su nextIndex (hasta MaxAppendEntries y MaxAppendBytes) y el índice confirmado del
// líder. La respuesta llega por n.lead.results.
func (n *Node) sendAppend(peer NodeID) {
	p := n.lead.progress[peer]
	if p.inflight {
		return
	}
	last := n.raftLog.LastIndex()
	prev := p.next - 1
	prevTerm, _ := n.raftLog.Term(prev) // prev <= last: el líder nunca borra de su log
	req := AppendEntriesRequest{
		Term:         n.state.CurrentTerm,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: prev,
		PrevLogTerm:  prevTerm,
		LeaderCommit: n.commitIndex,
	}
	if hi := min(last, prev+uint64(n.cfg.MaxAppendEntries)); hi > prev {
		req.Entries = fitEntries(n.raftLog.Entries(prev+1, hi), n.cfg.MaxAppendBytes)
	}
	p.inflight = true
	ctx, results := n.lead.ctx, n.lead.results
	go func() {
		rctx, cancel := context.WithTimeout(ctx, n.cfg.RPCTimeout)
		defer cancel()
		resp, err := n.trans.AppendEntries(rctx, peer, req)
		results <- appendResult{peer: peer, prev: prev, count: uint64(len(req.Entries)), resp: resp, err: err}
	}()
}

// handleAppendResult procesa la respuesta de un seguidor: actualiza su
// progreso, confirma lo que ya tiene mayoría y, si al seguidor le faltan
// entradas o rechazó el envío, le envía otro sin esperar al siguiente latido.
func (n *Node) handleAppendResult(r appendResult) {
	p := n.lead.progress[r.peer]
	p.inflight = false
	if r.err != nil {
		return // se reintenta en el siguiente latido
	}
	if n.stepDownIfNewer(r.resp.Term) {
		return
	}
	p.lastContact = time.Now()
	if r.resp.Success {
		p.match = max(p.match, r.prev+r.count)
		p.next = p.match + 1
		n.advanceCommit()
		if p.next <= n.raftLog.LastIndex() {
			n.sendAppend(r.peer)
		}
		return
	}
	p.next = nextAfterReject(r.prev+1, r.resp.LastLog)
	n.sendAppend(r.peer)
}

// advanceCommit confirma las entradas que ya tiene una mayoría del grupo, si
// son del término actual.
func (n *Node) advanceCommit() {
	match := make([]uint64, 0, len(n.cfg.Peers)+1)
	match = append(match, n.raftLog.LastIndex())
	for _, p := range n.lead.progress {
		match = append(match, p.match)
	}
	n.commitTo(commitIndexFor(match, n.quorum, n.commitIndex, n.state.CurrentTerm, n.raftLog))
}

// hasQuorumContact indica si una mayoría del grupo, contando al líder, ha
// respondido en el último plazo de elección. Cualquier respuesta del término
// actual cuenta, también un rechazo: demuestra que el seguidor está vivo y
// reconoce a este líder.
func (n *Node) hasQuorumContact() bool {
	now := time.Now()
	count := 1
	for _, p := range n.lead.progress {
		if now.Sub(p.lastContact) < n.cfg.ElectionTimeout {
			count++
		}
	}
	return count >= n.quorum
}
