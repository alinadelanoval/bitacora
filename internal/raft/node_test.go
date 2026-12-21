package raft

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// discardLogger descarta los logs de los nodos en las pruebas.
var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// fakePeer es un par simulado cuyas respuestas fija la prueba.
type fakePeer struct {
	term         uint64 // término con el que responde; 0 = el de la petición
	grantPreVote bool
	grantVote    bool
	voteRequests atomic.Int64
}

func (p *fakePeer) respTerm(reqTerm uint64) uint64 {
	if p.term != 0 {
		return p.term
	}
	return reqTerm
}

func (p *fakePeer) HandleRequestVote(_ context.Context, req RequestVoteRequest) (RequestVoteResponse, error) {
	p.voteRequests.Add(1)
	return RequestVoteResponse{Term: p.respTerm(req.Term), VoteGranted: p.grantVote}, nil
}

func (p *fakePeer) HandlePreVote(_ context.Context, req PreVoteRequest) (PreVoteResponse, error) {
	return PreVoteResponse{Term: p.respTerm(req.Term - 1), Granted: p.grantPreVote}, nil
}

func (p *fakePeer) HandleAppendEntries(_ context.Context, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	return AppendEntriesResponse{Term: p.respTerm(req.Term), Success: true}, nil
}

// recordFSM es una máquina de estados de prueba que guarda lo que aplica y
// devuelve el comando como respuesta.
type recordFSM struct {
	node  NodeID
	obs   *applyObserver // si no es nil, recibe cada aplicación
	delay time.Duration  // espera en cada Apply, para simular una máquina lenta

	mu      sync.Mutex
	applied []CommittedEntry
}

func (f *recordFSM) Apply(e CommittedEntry) any {
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	if f.obs != nil {
		f.obs.applied(f.node, e)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applied = append(f.applied, e)
	return string(e.Command)
}

// applyObserver comprueba, en el momento de cada aplicación, que ningún nodo
// aplica en un índice un comando distinto del que aplicó otro, y que cada
// nodo aplica una sola vez y en orden de índice. Guarda la primera violación.
type applyObserver struct {
	mu       sync.Mutex
	byIndex  map[uint64]appliedBy // primer comando aplicado en cada índice
	last     map[NodeID]uint64    // último índice aplicado por cada nodo
	violated string
}

type appliedBy struct {
	node NodeID
	cmd  string
}

func newApplyObserver() *applyObserver {
	return &applyObserver{byIndex: make(map[uint64]appliedBy), last: make(map[NodeID]uint64)}
}

func (o *applyObserver) applied(node NodeID, e CommittedEntry) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.violated != "" {
		return
	}
	if prev := o.last[node]; e.Index <= prev {
		o.violated = fmt.Sprintf("%s aplicó el índice %d después del %d", node, e.Index, prev)
		return
	}
	o.last[node] = e.Index
	cmd := string(e.Command)
	if first, ok := o.byIndex[e.Index]; ok && first.cmd != cmd {
		o.violated = fmt.Sprintf("índice %d: %s aplicó %q y %s aplicó %q", e.Index, first.node, first.cmd, node, cmd)
		return
	}
	o.byIndex[e.Index] = appliedBy{node: node, cmd: cmd}
}

func (o *applyObserver) violation() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.violated
}

// commands devuelve los comandos aplicados, en orden.
func (f *recordFSM) commands() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.applied))
	for i, e := range f.applied {
		out[i] = string(e.Command)
	}
	return out
}

// leaderWait es cuánto esperan las pruebas a que haya un líder o a que una
// entrada se confirme cuando eso no es lo que se mide. Con plazos de elección
// de 100 ms basta con mucho menos, pero con el detector de carreras y una
// máquina compartida un margen corto convierte la lentitud en fallos. La
// espera termina en cuanto se cumple la condición.
const leaderWait = 5 * time.Second

// testConfig devuelve una configuración con plazos cortos para las pruebas.
func testConfig(id NodeID, peers []NodeID, dir string) Config {
	cfg := DefaultConfig(id, peers, dir)
	cfg.ElectionTimeout = 100 * time.Millisecond
	cfg.HeartbeatInterval = 10 * time.Millisecond
	cfg.RPCTimeout = 20 * time.Millisecond
	cfg.Logger = discardLogger
	return cfg
}

// startNode crea y arranca el nodo id en net y lo detiene al acabar la prueba.
func startNode(t *testing.T, net *MemNetwork, cfg Config) *Node {
	t.Helper()
	node, err := NewNode(cfg, &recordFSM{}, net.Transport(cfg.ID), NewStateStore(cfg.Dir))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	net.Register(cfg.ID, node)
	node.Start()
	t.Cleanup(node.Stop)
	return node
}

// waitFor espera hasta que cond se cumpla o pase timeout.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("no se cumplió en %v: %s", timeout, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestNode_SingleNode_BecomesLeader(t *testing.T) {
	node := startNode(t, NewMemNetwork(), testConfig("n1", nil, t.TempDir()))
	waitFor(t, leaderWait, "n1 líder", func() bool { return node.Status().Role == Leader })
	if st := node.Status(); st.Term != 1 || st.Leader != "n1" {
		t.Errorf("estado = %+v; quiero término 1 y líder n1", st)
	}
}

func TestNode_NoHeartbeatsAndPreVoteGranted_BecomesLeader(t *testing.T) {
	net := NewMemNetwork()
	n2, n3 := &fakePeer{grantPreVote: true, grantVote: true}, &fakePeer{grantPreVote: true, grantVote: true}
	net.Register("n2", n2)
	net.Register("n3", n3)
	node := startNode(t, net, testConfig("n1", []NodeID{"n2", "n3"}, t.TempDir()))

	waitFor(t, leaderWait, "n1 líder", func() bool { return node.Status().Role == Leader })
	// El término puede ser mayor que 1: si los votos no llegan a tiempo, la
	// elección se repite en el término siguiente.
	if st := node.Status(); st.Term == 0 || st.Leader != "n1" {
		t.Errorf("estado = %+v; quiero un término mayor que 0 y líder n1", st)
	}
	if n2.voteRequests.Load()+n3.voteRequests.Load() == 0 {
		t.Error("n1 es líder sin haber pedido ningún voto")
	}
}

func TestNode_PreVoteDenied_NeverIncrementsTerm(t *testing.T) {
	net := NewMemNetwork()
	n2, n3 := &fakePeer{grantVote: true}, &fakePeer{grantVote: true}
	net.Register("n2", n2)
	net.Register("n3", n3)
	node := startNode(t, net, testConfig("n1", []NodeID{"n2", "n3"}, t.TempDir()))

	time.Sleep(600 * time.Millisecond) // varios plazos de elección
	if st := node.Status(); st.Term != 0 || st.Role == Leader {
		t.Errorf("estado = %+v; quiero término 0 y sin liderazgo", st)
	}
	if got := n2.voteRequests.Load() + n3.voteRequests.Load(); got != 0 {
		t.Errorf("se enviaron %d peticiones de voto; quiero 0", got)
	}
}

func TestNode_LeaderSeesHigherTerm_StepsDown(t *testing.T) {
	net := NewMemNetwork()
	n2, n3 := &fakePeer{grantPreVote: true, grantVote: true}, &fakePeer{grantPreVote: true, grantVote: true}
	net.Register("n2", n2)
	net.Register("n3", n3)
	node := startNode(t, net, testConfig("n1", []NodeID{"n2", "n3"}, t.TempDir()))
	waitFor(t, leaderWait, "n1 líder", func() bool { return node.Status().Role == Leader })

	resp, err := node.HandleAppendEntries(context.Background(), AppendEntriesRequest{Term: 7, LeaderID: "n2"})
	if err != nil || !resp.Success {
		t.Fatalf("latido de n2: %+v, %v", resp, err)
	}
	if st := node.Status(); st.Role != Follower || st.Term != 7 || st.Leader != "n2" {
		t.Errorf("estado = %+v; quiero seguidor de n2 en el término 7", st)
	}
}

func TestNode_StaleHeartbeat_IsRejected(t *testing.T) {
	net := NewMemNetwork()
	cfg := testConfig("n1", []NodeID{"n2", "n3"}, t.TempDir())
	if err := NewStateStore(cfg.Dir).Save(PersistentState{CurrentTerm: 4}); err != nil {
		t.Fatal(err)
	}
	cfg.ElectionTimeout = 10 * time.Second
	node := startNode(t, net, cfg)

	resp, err := node.HandleAppendEntries(context.Background(), AppendEntriesRequest{Term: 3, LeaderID: "n2"})
	if err != nil || resp != (AppendEntriesResponse{Term: 4}) {
		t.Errorf("respuesta = %+v, %v; quiero {Term:4 Success:false}, nil", resp, err)
	}
}

func TestNode_Restart_KeepsVoteOfTheTerm(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig("n1", []NodeID{"n2", "n3", "n4", "n5"}, dir)
	cfg.ElectionTimeout = 10 * time.Second // que no se presente durante la prueba
	ctx := context.Background()

	node := startNode(t, NewMemNetwork(), cfg)
	resp, err := node.HandleRequestVote(ctx, RequestVoteRequest{Term: 5, CandidateID: "n3"})
	if err != nil || !resp.VoteGranted {
		t.Fatalf("voto a n3: %+v, %v", resp, err)
	}
	node.Stop()

	restarted := startNode(t, NewMemNetwork(), cfg)
	if st := restarted.Status(); st.Term != 5 {
		t.Errorf("término tras reiniciar = %d; quiero 5", st.Term)
	}
	resp, err = restarted.HandleRequestVote(ctx, RequestVoteRequest{Term: 5, CandidateID: "n5"})
	if err != nil || resp.VoteGranted {
		t.Errorf("voto a n5 en el mismo término: %+v, %v; quiero denegado", resp, err)
	}
	resp, err = restarted.HandleRequestVote(ctx, RequestVoteRequest{Term: 5, CandidateID: "n3"})
	if err != nil || !resp.VoteGranted {
		t.Errorf("petición repetida de n3: %+v, %v; quiero concedido", resp, err)
	}
}

func TestNode_Stopped_ReturnsErrStopped(t *testing.T) {
	cfg := testConfig("n1", nil, t.TempDir())
	cfg.ElectionTimeout = 10 * time.Second
	node := startNode(t, NewMemNetwork(), cfg)
	node.Stop()
	if _, err := node.HandlePreVote(context.Background(), PreVoteRequest{Term: 1}); err != ErrStopped {
		t.Errorf("error = %v; quiero ErrStopped", err)
	}
}

func TestNode_AppendEntries_StoresEntriesAndCommit(t *testing.T) {
	cfg := testConfig("n2", []NodeID{"n1", "n3"}, t.TempDir())
	cfg.ElectionTimeout = 10 * time.Second
	node := startNode(t, NewMemNetwork(), cfg)
	ctx := context.Background()

	entries := []Entry{{Index: 1, Term: 1, Type: EntryNoop}, {Index: 2, Term: 1, Command: []byte("a")}}
	resp, err := node.HandleAppendEntries(ctx, AppendEntriesRequest{Term: 1, LeaderID: "n1", Entries: entries, LeaderCommit: 1})
	if err != nil || !resp.Success || resp.LastLog != 2 {
		t.Fatalf("respuesta = %+v, %v; quiero éxito con LastLog 2", resp, err)
	}
	if st := node.Status(); st.LastIndex != 2 || st.CommitIndex != 1 {
		t.Errorf("estado = %+v; quiero último índice 2 y confirmado 1", st)
	}

	// Un envío que no encaja con el log se rechaza y dice dónde acaba el log.
	resp, err = node.HandleAppendEntries(ctx, AppendEntriesRequest{Term: 1, LeaderID: "n1", PrevLogIndex: 7, PrevLogTerm: 1})
	if err != nil || resp.Success || resp.LastLog != 2 {
		t.Errorf("respuesta = %+v, %v; quiero rechazo con LastLog 2", resp, err)
	}
}

func TestNode_CandidateWithShorterLog_VoteDenied(t *testing.T) {
	cfg := testConfig("n2", []NodeID{"n1", "n3"}, t.TempDir())
	cfg.ElectionTimeout = 10 * time.Second
	node := startNode(t, NewMemNetwork(), cfg)
	ctx := context.Background()

	entries := []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2}}
	if _, err := node.HandleAppendEntries(ctx, AppendEntriesRequest{Term: 2, LeaderID: "n1", Entries: entries}); err != nil {
		t.Fatal(err)
	}
	resp, err := node.HandleRequestVote(ctx, RequestVoteRequest{Term: 3, CandidateID: "n3", LastLogIndex: 5, LastLogTerm: 1})
	if err != nil || resp.VoteGranted {
		t.Errorf("voto a un candidato con último término 1: %+v, %v; quiero denegado", resp, err)
	}
	resp, err = node.HandleRequestVote(ctx, RequestVoteRequest{Term: 3, CandidateID: "n3", LastLogIndex: 2, LastLogTerm: 2})
	if err != nil || !resp.VoteGranted {
		t.Errorf("voto a un candidato con el mismo log: %+v, %v; quiero concedido", resp, err)
	}
}
