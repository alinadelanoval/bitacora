package raft

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// cluster es un grupo de nodos sobre una red en memoria, con dos
// observadores: uno comprueba que nunca hay dos líderes en el mismo término y
// otro, que ningún par de nodos aplica comandos distintos en el mismo índice.
type cluster struct {
	t     *testing.T
	net   *MemNetwork
	ids   []NodeID
	dirs  map[NodeID]string
	cfg   func(id NodeID, peers []NodeID, dir string) Config
	mu    sync.Mutex
	nodes map[NodeID]*Node
	fsms  map[NodeID]*recordFSM
	obs   *applyObserver

	leaders  map[uint64]NodeID // líder observado en cada término
	violated string
	stop     chan struct{}
	done     chan struct{}
}

// newCluster arranca size nodos con la configuración que devuelve cfg.
func newCluster(t *testing.T, size int, cfg func(id NodeID, peers []NodeID, dir string) Config) *cluster {
	t.Helper()
	return newClusterWith(t, size, cfg, nil)
}

// newClusterWith es newCluster con una función que ajusta cada nodo antes de
// arrancarlo.
func newClusterWith(t *testing.T, size int, cfg func(id NodeID, peers []NodeID, dir string) Config, tweak func(*Node)) *cluster {
	t.Helper()
	c := &cluster{
		t: t, net: NewMemNetwork(), dirs: make(map[NodeID]string), cfg: cfg,
		nodes: make(map[NodeID]*Node), fsms: make(map[NodeID]*recordFSM), obs: newApplyObserver(), leaders: make(map[uint64]NodeID),
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	c.net.SetDelay(time.Millisecond, 5*time.Millisecond)
	for i := 1; i <= size; i++ {
		c.ids = append(c.ids, NodeID(fmt.Sprintf("n%d", i)))
	}
	for _, id := range c.ids {
		c.dirs[id] = t.TempDir()
	}
	for _, id := range c.ids {
		c.startNode(id, tweak)
	}
	go c.observe()
	t.Cleanup(c.shutdown)
	return c
}

// startNode crea y arranca el nodo id sobre su directorio. Si tweak no es
// nil, puede modificar el nodo antes de arrancarlo.
func (c *cluster) startNode(id NodeID, tweak func(*Node)) *Node {
	c.t.Helper()
	var peers []NodeID
	for _, p := range c.ids {
		if p != id {
			peers = append(peers, p)
		}
	}
	cfg := c.cfg(id, peers, c.dirs[id])
	fsm := &recordFSM{node: id, obs: c.obs}
	node, err := NewNode(cfg, fsm, c.net.Transport(id), NewStateStore(cfg.Dir))
	if err != nil {
		c.t.Fatalf("NewNode(%s): %v", id, err)
	}
	c.net.Register(id, node)
	if tweak != nil {
		tweak(node)
	}
	node.Start()
	c.mu.Lock()
	c.nodes[id] = node
	c.fsms[id] = fsm
	c.mu.Unlock()
	return node
}

func (c *cluster) node(id NodeID) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *cluster) statuses() []Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Status, 0, len(c.nodes))
	for _, id := range c.ids {
		out = append(out, c.nodes[id].Status())
	}
	return out
}

// observe registra el líder de cada término cada pocos milisegundos y anota
// si dos nodos distintos son líderes del mismo término.
func (c *cluster) observe() {
	defer close(c.done)
	for {
		select {
		case <-c.stop:
			return
		case <-time.After(time.Millisecond):
		}
		for _, st := range c.statuses() {
			if st.Role != Leader {
				continue
			}
			c.mu.Lock()
			if prev, ok := c.leaders[st.Term]; ok && prev != st.ID && c.violated == "" {
				c.violated = fmt.Sprintf("término %d: líderes %s y %s", st.Term, prev, st.ID)
			}
			c.leaders[st.Term] = st.ID
			c.mu.Unlock()
		}
	}
}

func (c *cluster) shutdown() {
	close(c.stop)
	<-c.done
	c.mu.Lock()
	nodes := make([]*Node, 0, len(c.nodes))
	for _, n := range c.nodes {
		nodes = append(nodes, n)
	}
	violated := c.violated
	c.mu.Unlock()
	for _, n := range nodes {
		n.Stop()
	}
	if violated != "" {
		c.t.Errorf("dos líderes en el mismo término: %s", violated)
	}
	if v := c.obs.violation(); v != "" {
		c.t.Errorf("aplicación incoherente: %s", v)
	}
}

// waitLeader espera hasta que todos los nodos de ids reconocen como líder, en
// el mismo término, a uno de ellos, y lo devuelve.
func (c *cluster) waitLeader(timeout time.Duration, ids ...NodeID) Status {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.ids
	}
	var leader Status
	waitFor(c.t, timeout, "un líder reconocido por "+fmt.Sprint(ids), func() bool {
		var first *Status
		for _, id := range ids {
			st := c.node(id).Status()
			if st.Leader == "" {
				return false
			}
			if first == nil {
				first = &st
			} else if st.Leader != first.Leader || st.Term != first.Term {
				return false
			}
		}
		if !slices.Contains(ids, first.Leader) {
			return false // todavía reconocen a un líder que no está en el grupo esperado
		}
		leader = c.node(first.Leader).Status()
		return leader.Role == Leader && leader.Term == first.Term
	})
	return leader
}

func (c *cluster) others(id NodeID) []NodeID {
	var out []NodeID
	for _, p := range c.ids {
		if p != id {
			out = append(out, p)
		}
	}
	return out
}

func TestCluster_Startup_ElectsOneLeaderWithinTwoSeconds(t *testing.T) {
	c := newCluster(t, 5, func(id NodeID, peers []NodeID, dir string) Config {
		cfg := DefaultConfig(id, peers, dir) // los plazos reales: [500 ms, 1000 ms) y 50 ms
		cfg.Logger = discardLogger
		return cfg
	})
	start := time.Now()
	leader := c.waitLeader(2 * time.Second)
	t.Logf("líder %s en el término %d tras %v", leader.ID, leader.Term, time.Since(start))
}

func TestCluster_LeaderIsolated_NewLeaderAndOldStepsDownOnReturn(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	old := c.waitLeader(leaderWait)

	c.net.Isolate(old.ID)
	next := c.waitLeader(2*time.Second, c.others(old.ID)...)
	if next.ID == old.ID || next.Term <= old.Term {
		t.Fatalf("nuevo líder %s en el término %d; quiero otro nodo con término mayor que %d", next.ID, next.Term, old.Term)
	}
	if st := c.node(old.ID).Status(); st.Role != Leader {
		t.Logf("el líder aislado ya no se considera líder: %+v", st)
	}

	c.net.Heal()
	waitFor(t, time.Second, "el líder antiguo pasa a seguidor", func() bool {
		st := c.node(old.ID).Status()
		return st.Role == Follower && st.Term >= next.Term
	})
}

func TestCluster_LeaderStopped_NewLeaderElected(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	old := c.waitLeader(leaderWait)
	c.node(old.ID).Stop()
	next := c.waitLeader(2*time.Second, c.others(old.ID)...)
	if next.Term <= old.Term {
		t.Errorf("término del nuevo líder = %d; quiero mayor que %d", next.Term, old.Term)
	}
}

func TestCluster_SameTimeouts_SplitVoteEndsWithLeader(t *testing.T) {
	// Un plazo igual no basta para empatar: los nodos arrancan uno tras otro y
	// la red tarda entre 1 y 5 ms, así que la petición de voto del primero
	// puede llegar a otro antes de que este se presente, y entonces gana el
	// término 1. Para que el empate sea seguro, los cinco empiezan aislados:
	// al vencer su primer plazo, igual en todos, cada uno se presenta en el
	// término 1 y se vota a sí mismo sin oír a nadie. Va sin pre-voto, porque
	// un nodo aislado nunca lo ganaría. Al reconectar, el término 1 ya no
	// puede tener líder; los plazos siguientes son aleatorios y deshacen el
	// empate.
	tieIsolated := func(n *Node) {
		n.trans.(*memTransport).net.Isolate(n.cfg.ID)
		first := true
		random := n.electionTimeout
		n.electionTimeout = func() time.Duration {
			if first {
				first = false
				return 50 * time.Millisecond
			}
			return random() // al menos 100 ms más: margen para reconectar
		}
	}
	noPreVote := func(id NodeID, peers []NodeID, dir string) Config {
		cfg := testConfig(id, peers, dir)
		cfg.PreVote = false
		return cfg
	}
	c := newClusterWith(t, 5, noPreVote, tieIsolated)
	// Basta con que los cinco se hayan presentado al menos una vez: aislados,
	// ninguno puede ganar, y el término 1 queda sin líder porque cada uno se
	// votó a sí mismo. No se exige que estén todos en el término 1 a la vez:
	// los nodos arrancan uno tras otro, y si arrancar tarda más que un plazo
	// de elección, el primero ya se ha vuelto a presentar en el término 2
	// cuando el último llega al 1.
	waitFor(t, 3*time.Second, "los cinco se presentan aislados", func() bool {
		for _, st := range c.statuses() {
			if st.Term < 1 || st.Role != Candidate {
				return false
			}
		}
		return true
	})
	c.net.Heal()

	leader := c.waitLeader(3 * time.Second)
	if leader.Term < 2 {
		t.Errorf("líder en el término %d; quiero al menos 2 tras el voto dividido", leader.Term)
	}
}

func TestCluster_IsolatedFollowerRejoins_LeaderAndTermUnchanged(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	leader := c.waitLeader(leaderWait)
	var follower NodeID
	for _, id := range c.others(leader.ID) {
		follower = id
		break
	}

	c.net.Isolate(follower)
	time.Sleep(1500 * time.Millisecond) // muchos plazos de elección aislado
	if st := c.node(follower).Status(); st.Term != leader.Term {
		t.Errorf("término del seguidor aislado = %d; quiero %d (sin pre-voto ganado no se presenta)", st.Term, leader.Term)
	}

	c.net.Heal()
	after := c.waitLeader(leaderWait)
	if after.ID != leader.ID || after.Term != leader.Term {
		t.Errorf("tras reconectar: líder %s en el término %d; quiero %s en el %d", after.ID, after.Term, leader.ID, leader.Term)
	}
}

func TestCluster_LossyNetwork_StillElectsLeader(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	c.net.SetDropRate(0.2)
	c.waitLeader(3 * time.Second)
}

func TestCluster_IsolatedFollowerRejoinsWithoutPreVote_ForcesNewTerm(t *testing.T) {
	// Contraste con la prueba anterior: sin pre-voto, el seguidor aislado
	// infla su término y, al volver, obliga al grupo a una elección.
	c := newCluster(t, 5, func(id NodeID, peers []NodeID, dir string) Config {
		cfg := testConfig(id, peers, dir)
		cfg.PreVote = false
		return cfg
	})
	leader := c.waitLeader(leaderWait)
	follower := c.others(leader.ID)[0]

	c.net.Isolate(follower)
	waitFor(t, 2*time.Second, "el seguidor aislado infla su término", func() bool {
		return c.node(follower).Status().Term >= leader.Term+3
	})
	c.net.Heal()
	waitFor(t, 2*time.Second, "el grupo pasa a un término mayor", func() bool {
		return c.node(leader.ID).Status().Term > leader.Term
	})
	c.waitLeader(2 * time.Second)
}

// waitCommit espera hasta que todos los nodos de ids tienen confirmado al
// menos el índice index.
func (c *cluster) waitCommit(timeout time.Duration, index uint64, ids ...NodeID) {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.ids
	}
	waitFor(c.t, timeout, fmt.Sprintf("índice %d confirmado en %v", index, ids), func() bool {
		for _, id := range ids {
			if c.node(id).Status().CommitIndex < index {
				return false
			}
		}
		return true
	})
}

func TestCluster_NewLeader_CommitsNoopOnAllNodes(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	leader := c.waitLeader(leaderWait)
	st := c.node(leader.ID).Status()
	if st.LastIndex == 0 {
		t.Fatalf("el líder no añadió su entrada vacía: %+v", st)
	}
	c.waitCommit(leaderWait, st.LastIndex)
}

func TestCluster_LeaderInMinority_StepsDownAfterElectionTimeout(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	leader := c.waitLeader(leaderWait)
	follower := c.others(leader.ID)[0]
	c.net.Partition([]NodeID{leader.ID, follower})

	start := time.Now()
	waitFor(t, time.Second, "el líder en minoría deja de serlo", func() bool {
		return c.node(leader.ID).Status().Role != Leader
	})
	took := time.Since(start)
	t.Logf("se retiró tras %v (plazo de elección de 100 ms)", took)
	if took < 90*time.Millisecond {
		t.Errorf("se retiró tras %v; quiero al menos un plazo de elección", took)
	}
	if st := c.node(leader.ID).Status(); st.Term != leader.Term {
		t.Errorf("término tras retirarse = %d; quiero el mismo, %d", st.Term, leader.Term)
	}
}
