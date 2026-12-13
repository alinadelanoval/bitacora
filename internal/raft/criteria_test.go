package raft

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// leaderNode devuelve el nodo que se considera líder del término más alto, o
// nil si no hay ninguno.
func (c *cluster) leaderNode() *Node {
	var best *Node
	var term uint64
	for _, id := range c.ids {
		n := c.node(id)
		if st := n.Status(); st.Role == Leader && st.Term >= term {
			best, term = n, st.Term
		}
	}
	return best
}

// waitApplied espera hasta que los nodos ids han aplicado al menos hasta
// index.
func (c *cluster) waitApplied(timeout time.Duration, index uint64, ids ...NodeID) {
	c.t.Helper()
	waitFor(c.t, timeout, fmt.Sprintf("índice %d aplicado en %v", index, ids), func() bool {
		for _, id := range ids {
			if c.node(id).Status().LastApplied < index {
				return false
			}
		}
		return true
	})
}

// proposeAll propone los comandos en orden al nodo id y falla si alguno no se
// aplica. Devuelve el índice del último.
func (c *cluster) proposeAll(id NodeID, cmds ...string) uint64 {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var last uint64
	for _, cmd := range cmds {
		res, err := c.node(id).Propose(ctx, []byte(cmd))
		if err != nil {
			c.t.Fatalf("Propose(%s) en %s: %v", cmd, id, err)
		}
		last = res.Index
	}
	return last
}

func cmds(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return out
}

func TestApplyObserver_DifferentCommandSameIndex_ReportsViolation(t *testing.T) {
	o := newApplyObserver()
	o.applied("n1", CommittedEntry{Index: 41, Command: []byte("crear pagos")})
	o.applied("n2", CommittedEntry{Index: 41, Command: []byte("borrar logs")})
	if v := o.violation(); !strings.Contains(v, "índice 41") {
		t.Errorf("violación = %q; quiero una sobre el índice 41", v)
	}
	o = newApplyObserver()
	o.applied("n1", CommittedEntry{Index: 5})
	o.applied("n1", CommittedEntry{Index: 5})
	if o.violation() == "" {
		t.Error("aplicar dos veces el mismo índice no se detectó")
	}
}

func TestCluster_HundredConcurrentCommands_AllNodesApplyOnceInSameOrder(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	leader := c.waitLeader(time.Second)

	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() { c.proposeAll(leader.ID, cmds(fmt.Sprintf("w%d", w), 25)...) })
	}
	wg.Wait()

	last := c.node(leader.ID).Status().LastIndex
	c.waitApplied(2*time.Second, last, c.ids...)
	want := c.fsms[leader.ID].commands()
	if len(want) != 100 {
		t.Fatalf("el líder aplicó %d comandos; quiero 100", len(want))
	}
	for _, id := range c.ids {
		if got := c.fsms[id].commands(); !slices.Equal(got, want) {
			t.Errorf("%s aplicó una secuencia distinta de la del líder", id)
		}
	}
}

func TestCluster_ThreeNodesIsolated_CommitsNothingNew(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	leader := c.waitLeader(time.Second)
	before := c.proposeAll(leader.ID, "antes")
	for _, id := range c.others(leader.ID)[:3] {
		c.net.Isolate(id)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := c.node(leader.ID).Propose(ctx, []byte("sin-mayoria"))
	if !errors.Is(err, ErrResultUnknown) {
		t.Errorf("error = %v; quiero ErrResultUnknown", err)
	}
	for _, id := range c.ids {
		if st := c.node(id).Status(); st.CommitIndex > before {
			t.Errorf("%s confirmó hasta %d sin mayoría; quiero como mucho %d", id, st.CommitIndex, before)
		}
	}
}

func TestCluster_LaggingFollower_CatchesUpWithLeaderLog(t *testing.T) {
	c := newCluster(t, 5, func(id NodeID, peers []NodeID, dir string) Config {
		cfg := testConfig(id, peers, dir)
		cfg.MaxAppendEntries = 8 // obliga a ponerse al día en varios envíos
		return cfg
	})
	leader := c.waitLeader(time.Second)
	lagging := c.others(leader.ID)[0]
	c.net.Isolate(lagging)

	last := c.proposeAll(leader.ID, cmds("c", 40)...)
	if st := c.node(lagging).Status(); st.LastIndex >= last {
		t.Fatalf("el seguidor aislado tiene ya hasta %d", st.LastIndex)
	}
	c.net.Heal()
	c.waitApplied(2*time.Second, last, lagging)
	if got, want := c.fsms[lagging].commands(), c.fsms[leader.ID].commands(); !slices.Equal(got, want) {
		t.Errorf("el seguidor aplicó %v; quiero %v", got, want)
	}
}

func TestCluster_OldLeaderWithUncommittedSuffix_ReplacedByNewLeaderLog(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	old := c.waitLeader(time.Second)
	c.proposeAll(old.ID, "comun")
	c.net.Isolate(old.ID)

	// El líder aislado añade entradas que nadie más tiene.
	var wg sync.WaitGroup
	for _, cmd := range cmds("huerfana", 3) {
		wg.Go(func() {
			if _, err := c.node(old.ID).Propose(context.Background(), []byte(cmd)); !errors.Is(err, ErrResultUnknown) {
				t.Errorf("Propose(%s) en el líder aislado: %v; quiero ErrResultUnknown", cmd, err)
			}
		})
	}
	next := c.waitLeader(2*time.Second, c.others(old.ID)...)
	last := c.proposeAll(next.ID, cmds("nueva", 5)...)

	c.net.Heal()
	wg.Wait()
	c.waitApplied(2*time.Second, last, old.ID)
	got := c.fsms[old.ID].commands()
	if want := c.fsms[next.ID].commands(); !slices.Equal(got, want) {
		t.Errorf("el líder antiguo aplicó %v; quiero %v", got, want)
	}
	if strings.Contains(strings.Join(got, " "), "huerfana") {
		t.Errorf("se aplicó una entrada que nunca tuvo mayoría: %v", got)
	}
}

func TestCluster_PartitionHealed_MajorityCommitsKept(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	old := c.waitLeader(time.Second)
	minority := []NodeID{old.ID, c.others(old.ID)[0]}
	majority := c.others(old.ID)[1:]
	c.net.Partition(minority)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.node(old.ID).Propose(ctx, []byte("minoria")); !errors.Is(err, ErrResultUnknown) {
		t.Errorf("Propose en la minoría: %v; quiero ErrResultUnknown", err)
	}
	if st := c.node(old.ID).Status(); st.Role == Leader {
		t.Errorf("el líder de la minoría sigue siéndolo: %+v", st)
	}
	next := c.waitLeader(2*time.Second, majority...)
	last := c.proposeAll(next.ID, cmds("mayoria", 5)...)

	c.net.Heal()
	c.waitApplied(2*time.Second, last, c.ids...)
	want := c.fsms[next.ID].commands()
	for _, id := range c.ids {
		if got := c.fsms[id].commands(); !slices.Equal(got, want) {
			t.Errorf("%s aplicó %v; quiero %v", id, got, want)
		}
	}
	if slices.Contains(want, "minoria") {
		t.Errorf("se aplicó el comando de la minoría: %v", want)
	}
}

func TestCluster_LeaderStoppedUnderLoad_NoCommittedCommandLost(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	first := c.waitLeader(time.Second)

	var (
		mu        sync.Mutex
		succeeded []string
		unknown   int
		wg        sync.WaitGroup
	)
	stop := make(chan struct{})
	var stopOnce sync.Once
	stopLoad := func() {
		stopOnce.Do(func() { close(stop) })
		wg.Wait()
	}
	// Si la prueba falla antes de parar la carga, las goroutines no deben
	// seguir proponiendo durante las pruebas siguientes.
	t.Cleanup(stopLoad)
	for w := range 3 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				node := c.leaderNode()
				if node == nil {
					time.Sleep(time.Millisecond)
					continue
				}
				cmd := fmt.Sprintf("w%d-%d", w, i)
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				_, err := node.Propose(ctx, []byte(cmd))
				cancel()
				var nle *NotLeaderError
				mu.Lock()
				switch {
				case err == nil:
					succeeded = append(succeeded, cmd)
				case errors.Is(err, ErrResultUnknown):
					unknown++
				case errors.As(err, &nle), errors.Is(err, ErrStopped):
					// no llegó a ningún log: se puede reintentar
				default:
					t.Errorf("Propose(%s): %v; quiero éxito, ErrResultUnknown o NotLeaderError", cmd, err)
				}
				mu.Unlock()
				if err != nil {
					// Sin pausa, reintentar contra un líder parado o
					// depuesto ocupa la CPU que necesita la elección.
					time.Sleep(time.Millisecond)
				}
			}
		})
	}

	time.Sleep(200 * time.Millisecond) // carga con el primer líder
	c.node(first.ID).Stop()
	survivors := c.others(first.ID)
	next := c.waitLeader(2*time.Second, survivors...)
	time.Sleep(200 * time.Millisecond) // carga con el nuevo líder
	stopLoad()

	c.waitApplied(2*time.Second, c.node(next.ID).Status().CommitIndex, survivors...)
	applied := c.fsms[next.ID].commands()
	for _, cmd := range succeeded {
		if !slices.Contains(applied, cmd) {
			t.Errorf("el comando confirmado %s no está en lo aplicado tras el cambio de líder", cmd)
		}
	}
	t.Logf("%d confirmados, %d con resultado desconocido, %d aplicados", len(succeeded), unknown, len(applied))
	if len(succeeded) == 0 {
		t.Error("ningún comando se confirmó durante la carga")
	}
}

func TestCluster_SlowStateMachine_LeaderKeepsTerm(t *testing.T) {
	// Cada Apply tarda más que el plazo de elección. Si aplicar bloqueara la
	// goroutine del nodo, los seguidores dejarían de recibir latidos y
	// empezarían una elección.
	slow := func(n *Node) { n.fsm.(*recordFSM).delay = 150 * time.Millisecond }
	c := newClusterWith(t, 5, testConfig, slow)
	leader := c.waitLeader(time.Second)
	last := c.proposeAll(leader.ID, "a", "b", "c")
	c.waitApplied(2*time.Second, last, c.ids...)
	if after := c.waitLeader(time.Second); after.ID != leader.ID || after.Term != leader.Term {
		t.Errorf("líder %s en el término %d; quiero %s en el %d", after.ID, after.Term, leader.ID, leader.Term)
	}
}
