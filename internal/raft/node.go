package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
)

// Role es el papel de un nodo en el grupo.
type Role int

const (
	Follower  Role = iota // sigue al líder y vota
	Candidate             // busca votos para ser líder
	Leader                // envía latidos y mantiene su autoridad
)

// String devuelve el nombre del papel, para los logs.
func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("Role(%d)", int(r))
}

// Status es una instantánea del estado visible de un nodo.
type Status struct {
	ID     NodeID
	Role   Role
	Term   uint64
	Leader NodeID // líder conocido en Term; vacío si no se conoce

	LastIndex   uint64 // última entrada del log
	CommitIndex uint64 // última entrada que el nodo sabe confirmada
	LastApplied uint64 // última entrada entregada a la FSM
}

// ErrStopped indica que el nodo está detenido y no atiende mensajes.
var ErrStopped = errors.New("raft: nodo detenido")

// ErrStorage indica que el nodo se detuvo porque no pudo escribir su log o su
// estado. Tras un error así no se sabe qué llegó al disco, y seguir podría
// responder por entradas o votos que se perderían en un reinicio; el proceso
// debe terminar y volver a arrancar desde lo que haya en disco.
var ErrStorage = errors.New("raft: error de almacenamiento")

// Option ajusta un Node al crearlo con NewNode.
type Option func(*Node)

// WithLog hace que el nodo guarde su log en l en lugar de en memoria. El nodo
// no cierra l: quien lo abrió lo cierra después de Stop.
func WithLog(l *FileLog) Option {
	return func(n *Node) { n.raftLog = l }
}

// Node es un miembro del grupo Raft. Elige líder con pre-voto y voto; como
// líder, replica su log a los demás nodos y confirma las entradas que tiene una
// mayoría.
//
// Todo el estado del algoritmo pertenece a una única goroutine, la del bucle
// principal. Los mensajes que llegan por el Transport se le entregan por un
// canal y se atienden de uno en uno, por lo que ninguna decisión ve un estado
// a medio cambiar. Los métodos públicos son seguros para varias goroutines.
type Node struct {
	cfg    Config
	fsm    FSM
	trans  Transport
	store  *StateStore
	log    *slog.Logger
	quorum int // votos necesarios: mayoría del grupo, contando al propio nodo

	inbox       chan inboxMsg
	stopCh      chan struct{}
	doneCh      chan struct{}
	applierDone chan struct{}
	stopped     sync.Once

	applyQ   *applyQueue       // entradas confirmadas camino del aplicador
	leaderCh chan LeaderChange // avisos de liderazgo, con hueco para uno

	// Estado del algoritmo. Solo lo lee y escribe la goroutine de run.
	role          Role
	state         PersistentState
	leader        NodeID
	leaderContact time.Time // último mensaje válido del líder actual, con reloj monotónico
	raftLog       logStore
	commitIndex   uint64                        // última entrada confirmada que conoce el nodo
	lead          *leaderState                  // estado del líder; nil si el nodo no lo es
	pending       map[uint64]chan proposeResult // propuestas de este líder que esperan, por índice
	lastNotice    LeaderChange                  // último aviso de liderazgo enviado

	// electionTimeout elige el siguiente plazo de elección. Las pruebas lo
	// sustituyen para forzar plazos iguales.
	electionTimeout func() time.Duration

	mu       sync.Mutex // protege status y fatalErr
	status   Status
	fatalErr error // error de almacenamiento que detuvo el nodo; nil si no lo hay
}

// inboxMsg es un mensaje recibido, junto con el canal por el que se devuelve
// la respuesta. req es un RequestVoteRequest, un PreVoteRequest, un
// AppendEntriesRequest o un proposeRequest.
type inboxMsg struct {
	req  any
	resp chan inboxResp
}

// inboxResp es la respuesta a un inboxMsg.
type inboxResp struct {
	resp any
	err  error
}

// NewNode crea un nodo con la configuración cfg, que aplica las entradas
// confirmadas a fsm, envía por trans y guarda su estado con store. Sin
// opciones, el log vive en memoria; con WithLog, en disco. Lee el estado
// guardado; el nodo no hace nada hasta Start.
func NewNode(cfg Config, fsm FSM, trans Transport, store *StateStore, opts ...Option) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if fsm == nil || trans == nil || store == nil {
		return nil, errors.New("raft: NewNode necesita una FSM, un Transport y un StateStore")
	}
	st, err := store.Load()
	if err != nil {
		return nil, err
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	n := &Node{
		cfg:         cfg,
		fsm:         fsm,
		trans:       trans,
		store:       store,
		log:         logger.With("node", string(cfg.ID)),
		quorum:      (len(cfg.Peers)+1)/2 + 1,
		inbox:       make(chan inboxMsg, 64),
		stopCh:      make(chan struct{}),
		doneCh:      make(chan struct{}),
		applierDone: make(chan struct{}),
		applyQ:      newApplyQueue(),
		leaderCh:    make(chan LeaderChange, 1),
		pending:     make(map[uint64]chan proposeResult),
		role:        Follower,
		state:       st,
		raftLog:     newMemLogStore(),
	}
	for _, opt := range opts {
		opt(n)
	}
	// Una entrada solo se añade en un término ya guardado, así que un log con
	// un término mayor que el guardado indica archivos de orígenes distintos.
	if last := n.raftLog.LastTerm(); last > st.CurrentTerm {
		return nil, fmt.Errorf("raft: el log llega al término %d y el estado guardado está en el %d", last, st.CurrentTerm)
	}
	n.electionTimeout = func() time.Duration {
		t := cfg.ElectionTimeout
		return t + rand.N(t)
	}
	n.publish()
	return n, nil
}

// Start lanza las goroutines del nodo: la que posee su estado y el
// aplicador. Se llama una sola vez.
func (n *Node) Start() {
	go n.run()
	go n.runApplier()
}

// Stop detiene el nodo y espera a que sus goroutines terminen. Los mensajes
// que lleguen después reciben ErrStopped. Es seguro llamarlo más de una vez.
func (n *Node) Stop() {
	n.stopped.Do(func() { close(n.stopCh) })
	<-n.doneCh
	<-n.applierDone
}

// Done devuelve un canal que se cierra cuando la goroutine principal del nodo
// termina, sea por Stop o por un error de almacenamiento.
func (n *Node) Done() <-chan struct{} {
	return n.doneCh
}

// Err devuelve el error de almacenamiento que detuvo el nodo, que cumple
// errors.Is(err, ErrStorage), o nil si el nodo no se detuvo por esa causa.
func (n *Node) Err() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.fatalErr
}

// Status devuelve el estado visible del nodo.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.status
}

// HandleRequestVote entrega una petición de voto a la goroutine del nodo y
// espera la respuesta.
func (n *Node) HandleRequestVote(ctx context.Context, req RequestVoteRequest) (RequestVoteResponse, error) {
	return deliver[RequestVoteResponse](ctx, n, req)
}

// HandlePreVote entrega un pre-voto a la goroutine del nodo y espera la
// respuesta.
func (n *Node) HandlePreVote(ctx context.Context, req PreVoteRequest) (PreVoteResponse, error) {
	return deliver[PreVoteResponse](ctx, n, req)
}

// HandleAppendEntries entrega un latido a la goroutine del nodo y espera la
// respuesta.
func (n *Node) HandleAppendEntries(ctx context.Context, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	return deliver[AppendEntriesResponse](ctx, n, req)
}

// deliver pone req en el buzón del nodo y espera la respuesta, hasta que ctx
// venza o el nodo se detenga.
func deliver[Resp any](ctx context.Context, n *Node, req any) (Resp, error) {
	var zero Resp
	m := inboxMsg{req: req, resp: make(chan inboxResp, 1)}
	select {
	case n.inbox <- m:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-n.stopCh:
		return zero, ErrStopped
	}
	select {
	case r := <-m.resp:
		if r.err != nil {
			return zero, r.err
		}
		return r.resp.(Resp), nil
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-n.stopCh:
		return zero, ErrStopped
	}
}

// run es el bucle principal: ejecuta el bucle del papel actual hasta que el
// nodo se detiene.
func (n *Node) run() {
	defer close(n.doneCh)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // corta los envíos en curso al detenerse
	for {
		select {
		case <-n.stopCh:
			return
		default:
		}
		switch n.role {
		case Follower:
			n.runFollower()
		case Candidate:
			n.runCandidate(ctx)
		case Leader:
			n.runLeader(ctx)
		}
	}
}

// runFollower atiende mensajes hasta que vence el plazo de elección sin
// recibir un latido del líder actual ni conceder un voto.
func (n *Node) runFollower() {
	timer := time.NewTimer(n.electionTimeout())
	defer timer.Stop()
	for n.role == Follower {
		select {
		case m := <-n.inbox:
			if n.handle(m) {
				timer.Reset(n.electionTimeout())
			}
		case <-timer.C:
			n.log.Info("plazo de elección vencido", "term", n.state.CurrentTerm, "leader", string(n.leader))
			n.leader = ""
			n.setRole(Candidate)
		case <-n.stopCh:
			return
		}
	}
}

// runCandidate hace una ronda de pre-voto y, si una mayoría concedería el
// voto, una elección. Si vence el plazo sin resultado, vuelve a empezar con
// otra ronda de pre-voto. Con el pre-voto desactivado, empieza directamente
// por la elección.
func (n *Node) runCandidate(ctx context.Context) {
	timer := time.NewTimer(n.electionTimeout())
	defer timer.Stop()

	granted := 1 // el propio nodo
	var preVotes <-chan PreVoteResponse
	var votes <-chan RequestVoteResponse
	if n.cfg.PreVote && granted < n.quorum {
		preVotes = n.requestPreVotes(ctx)
	} else {
		// Sin pre-voto, o en un grupo de un solo nodo, la elección empieza ya.
		if votes = n.startElection(ctx); votes == nil {
			return
		}
	}

	for n.role == Candidate {
		select {
		case m := <-n.inbox:
			n.handle(m)
		case r := <-preVotes:
			if n.stepDownIfNewer(r.Term) {
				return
			}
			if r.Granted {
				granted++
			}
			if granted == n.quorum {
				// Pre-voto ganado: empieza la elección real.
				preVotes = nil
				votes = n.startElection(ctx)
				granted = 1
				if votes == nil {
					return
				}
			}
		case r := <-votes:
			if n.stepDownIfNewer(r.Term) {
				return
			}
			if r.VoteGranted {
				granted++
			}
			if granted == n.quorum {
				n.leader = n.cfg.ID
				n.setRole(Leader)
				return
			}
		case <-timer.C:
			return // otra ronda: run vuelve a llamar a runCandidate
		case <-n.stopCh:
			return
		}
	}
}

// requestPreVotes envía un pre-voto a cada par y devuelve el canal por el que
// llegan las respuestas. No cambia el estado del nodo.
func (n *Node) requestPreVotes(ctx context.Context) <-chan PreVoteResponse {
	req := PreVoteRequest{
		Term:         n.state.CurrentTerm + 1,
		CandidateID:  n.cfg.ID,
		LastLogIndex: n.raftLog.LastIndex(),
		LastLogTerm:  n.raftLog.LastTerm(),
	}
	out := make(chan PreVoteResponse, len(n.cfg.Peers))
	for _, peer := range n.cfg.Peers {
		go func() {
			rctx, cancel := context.WithTimeout(ctx, n.cfg.RPCTimeout)
			defer cancel()
			if resp, err := n.trans.PreVote(rctx, peer, req); err == nil {
				out <- resp
			}
		}()
	}
	return out
}

// startElection incrementa el término, se vota a sí mismo, guarda ambos en
// disco y pide el voto a cada par. Devuelve el canal por el que llegan los
// votos, o nil si no pudo guardar el estado.
func (n *Node) startElection(ctx context.Context) <-chan RequestVoteResponse {
	next := PersistentState{CurrentTerm: n.state.CurrentTerm + 1, VotedFor: n.cfg.ID}
	if err := n.persist(next); err != nil {
		n.setRole(Follower)
		return nil
	}
	n.log.Info("elección iniciada", "term", n.state.CurrentTerm)
	n.publish()
	if n.quorum == 1 {
		// Grupo de un solo nodo: su propio voto es la mayoría.
		n.leader = n.cfg.ID
		n.setRole(Leader)
		return nil
	}
	req := RequestVoteRequest{
		Term:         n.state.CurrentTerm,
		CandidateID:  n.cfg.ID,
		LastLogIndex: n.raftLog.LastIndex(),
		LastLogTerm:  n.raftLog.LastTerm(),
	}
	out := make(chan RequestVoteResponse, len(n.cfg.Peers))
	for _, peer := range n.cfg.Peers {
		go func() {
			rctx, cancel := context.WithTimeout(ctx, n.cfg.RPCTimeout)
			defer cancel()
			if resp, err := n.trans.RequestVote(rctx, peer, req); err == nil {
				out <- resp
			}
		}()
	}
	return out
}

// handle atiende un mensaje recibido y envía la respuesta. Devuelve true si el
// mensaje debe reiniciar el plazo de elección: un latido del líder actual o un
// voto concedido.
func (n *Node) handle(m inboxMsg) bool {
	var (
		resp  any
		err   error
		reset bool
	)
	switch req := m.req.(type) {
	case RequestVoteRequest:
		var r RequestVoteResponse
		r, err = n.handleRequestVote(req)
		resp, reset = r, err == nil && r.VoteGranted
	case PreVoteRequest:
		resp = n.handlePreVote(req)
	case AppendEntriesRequest:
		resp, reset, err = n.handleAppendEntries(req)
	case proposeRequest:
		resp, err = n.handlePropose(req)
	default:
		err = fmt.Errorf("raft: mensaje de tipo %T no admitido", m.req)
	}
	m.resp <- inboxResp{resp: resp, err: err}
	return reset
}

// handleRequestVote decide una petición de voto. Si el estado cambia, lo
// guarda antes de responder; si no puede guardarlo, no concede el voto.
func (n *Node) handleRequestVote(req RequestVoteRequest) (RequestVoteResponse, error) {
	cur := n.voterState()
	next, resp := decideVote(cur, req)
	if next.CurrentTerm != cur.CurrentTerm || next.VotedFor != cur.VotedFor {
		newTerm := next.CurrentTerm > cur.CurrentTerm
		if err := n.persist(PersistentState{CurrentTerm: next.CurrentTerm, VotedFor: next.VotedFor}); err != nil {
			return RequestVoteResponse{}, err
		}
		if newTerm {
			n.leader = ""
			n.setRole(Follower)
		}
		n.publish()
	}
	if resp.VoteGranted {
		n.log.Info("voto concedido", "term", resp.Term, "candidate", string(req.CandidateID))
	}
	return resp, nil
}

// handlePreVote decide un pre-voto sin cambiar el estado.
func (n *Node) handlePreVote(req PreVoteRequest) PreVoteResponse {
	heard := n.role == Leader ||
		(n.leader != "" && time.Since(n.leaderContact) < n.cfg.ElectionTimeout)
	return decidePreVote(n.voterState(), req, heard)
}

// handleAppendEntries atiende un AppendEntries. Uno de un término anterior se
// rechaza; uno del término actual o posterior reconoce al emisor como líder y
// se aplica al log. fromLeader indica si el mensaje venía del líder del
// término actual, aunque su log no coincidiera: en ese caso el plazo de
// elección vuelve a empezar.
func (n *Node) handleAppendEntries(req AppendEntriesRequest) (resp AppendEntriesResponse, fromLeader bool, err error) {
	if req.Term < n.state.CurrentTerm {
		return AppendEntriesResponse{Term: n.state.CurrentTerm, LastLog: n.raftLog.LastIndex()}, false, nil
	}
	if req.Term > n.state.CurrentTerm {
		if err := n.persist(PersistentState{CurrentTerm: req.Term}); err != nil {
			return AppendEntriesResponse{}, false, err
		}
	}
	if n.role != Follower {
		n.setRole(Follower)
	}
	if n.leader != req.LeaderID {
		n.leader = req.LeaderID
		n.log.Info("líder reconocido", "term", req.Term, "leader", string(req.LeaderID))
	}
	n.leaderContact = time.Now()

	commit, ok, err := acceptEntries(n.raftLog, n.commitIndex, req)
	if err != nil {
		return AppendEntriesResponse{}, true, n.fatal(fmt.Errorf("aplicar AppendEntries del término %d: %w", req.Term, err))
	}
	n.commitTo(commit)
	n.publish()
	return AppendEntriesResponse{Term: n.state.CurrentTerm, Success: ok, LastLog: n.raftLog.LastIndex()}, true, nil
}

// commitTo sube el índice confirmado del nodo hasta index. No hace nada si
// index no es mayor que el actual.
func (n *Node) commitTo(index uint64) {
	if index <= n.commitIndex {
		return
	}
	entries := n.raftLog.Entries(n.commitIndex+1, index)
	items := make([]applyItem, len(entries))
	for i, e := range entries {
		items[i].entry = e
		if done, ok := n.pending[e.Index]; ok {
			items[i].done = done
			delete(n.pending, e.Index)
		}
	}
	n.commitIndex = index
	n.applyQ.push(items)
	n.publish()
}

// stepDownIfNewer adopta term y pasa a seguidor si term es mayor que el
// término actual. Devuelve true si lo hizo.
func (n *Node) stepDownIfNewer(term uint64) bool {
	if term <= n.state.CurrentTerm {
		return false
	}
	// Si no puede guardar el término, persist detiene el nodo; deja de
	// actuar como líder o candidato igualmente.
	_ = n.persist(PersistentState{CurrentTerm: term})
	n.leader = ""
	n.setRole(Follower)
	n.publish()
	return true
}

// persist guarda st en disco y, solo si lo consigue, lo adopta en memoria.
func (n *Node) persist(st PersistentState) error {
	if err := n.store.Save(st); err != nil {
		return n.fatal(fmt.Errorf("guardar el estado del término %d: %w", st.CurrentTerm, err))
	}
	n.state = st
	return nil
}

// fatal registra un error de almacenamiento, ordena detener el nodo y
// devuelve el error, envuelto en ErrStorage, para que quien atiende el mensaje
// en curso responda con él. Solo la llama la goroutine principal; los bucles
// de cada papel ven stopCh cerrado y terminan.
func (n *Node) fatal(err error) error {
	err = fmt.Errorf("%w: %w", ErrStorage, err)
	n.mu.Lock()
	if n.fatalErr == nil {
		n.fatalErr = err
	}
	n.mu.Unlock()
	n.log.Error("error de almacenamiento; el nodo se detiene", "term", n.state.CurrentTerm, "err", err)
	n.stopped.Do(func() { close(n.stopCh) })
	return err
}

// voterState reúne lo que necesitan las decisiones de voto.
func (n *Node) voterState() VoterState {
	return VoterState{
		CurrentTerm:  n.state.CurrentTerm,
		VotedFor:     n.state.VotedFor,
		LastLogIndex: n.raftLog.LastIndex(),
		LastLogTerm:  n.raftLog.LastTerm(),
	}
}

// setRole cambia el papel del nodo y lo registra.
func (n *Node) setRole(r Role) {
	if n.role == r {
		return
	}
	n.log.Info("cambio de papel", "from", n.role.String(), "to", r.String(), "term", n.state.CurrentTerm)
	wasLeader := n.role == Leader
	n.role = r
	n.publish()
	// Las propuestas pendientes se responden después de publicar el papel
	// nuevo: quien recibe «resultado desconocido» y consulta Status ya no ve
	// a este nodo como líder.
	if wasLeader {
		n.failPending()
	}
}

// publish actualiza la instantánea que devuelve Status.
func (n *Node) publish() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.status = Status{
		ID: n.cfg.ID, Role: n.role, Term: n.state.CurrentTerm, Leader: n.leader,
		LastIndex: n.raftLog.LastIndex(), CommitIndex: n.commitIndex,
		LastApplied: n.status.LastApplied, // lo actualiza el aplicador
	}
	n.notifyLeader()
}
