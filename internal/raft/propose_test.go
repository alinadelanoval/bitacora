package raft

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestPropose_SingleNode_ReturnsFSMResponse(t *testing.T) {
	node := startNode(t, NewMemNetwork(), testConfig("n1", nil, t.TempDir()))
	waitFor(t, time.Second, "n1 líder", func() bool { return node.Status().Role == Leader })

	res, err := node.Propose(context.Background(), []byte("crear pagos"))
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	// La 1 es la entrada vacía del término.
	if res.Index != 2 || res.Response != "crear pagos" {
		t.Errorf("resultado = %+v; quiero índice 2 y respuesta «crear pagos»", res)
	}
	if st := node.Status(); st.LastApplied != 2 {
		t.Errorf("último aplicado = %d; quiero 2", st.LastApplied)
	}
}

func TestPropose_FiveNodes_AllApplyInSameOrder(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	leader := c.waitLeader(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var want []string
	for i := range 20 {
		cmd := fmt.Sprintf("c%d", i)
		res, err := c.node(leader.ID).Propose(ctx, []byte(cmd))
		if err != nil {
			t.Fatalf("Propose(%s): %v", cmd, err)
		}
		if res.Response != cmd {
			t.Fatalf("respuesta = %v; quiero %s", res.Response, cmd)
		}
		want = append(want, cmd)
	}
	last := c.node(leader.ID).Status().LastIndex
	waitFor(t, 2*time.Second, "los cinco aplican todo", func() bool {
		for _, id := range c.ids {
			if c.node(id).Status().LastApplied < last {
				return false
			}
		}
		return true
	})
	for _, id := range c.ids {
		if got := c.fsms[id].commands(); !slices.Equal(got, want) {
			t.Errorf("%s aplicó %v; quiero %v", id, got, want)
		}
	}
}

func TestPropose_OnFollower_ReturnsNotLeaderWithLeader(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	leader := c.waitLeader(time.Second)
	follower := c.others(leader.ID)[0]

	_, err := c.node(follower).Propose(context.Background(), []byte("x"))
	var nle *NotLeaderError
	if !errors.As(err, &nle) || nle.Leader != leader.ID {
		t.Errorf("error = %v; quiero NotLeaderError con líder %s", err, leader.ID)
	}
	if got := c.fsms[follower].commands(); len(got) != 0 {
		t.Errorf("el seguidor aplicó %v; quiero nada", got)
	}
}

func TestPropose_LeaderLosesLeadership_ReturnsResultUnknown(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	leader := c.waitLeader(time.Second)
	c.net.Isolate(leader.ID)

	errCh := make(chan error, 1)
	go func() {
		_, err := c.node(leader.ID).Propose(context.Background(), []byte("perdida"))
		errCh <- err
	}()
	c.waitLeader(2*time.Second, c.others(leader.ID)...)
	c.net.Heal() // el líder antiguo ve el término nuevo y deja de serlo

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrResultUnknown) {
			t.Errorf("error = %v; quiero ErrResultUnknown", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Propose no volvió tras perder el liderazgo")
	}
}

func TestPropose_ContextExpiresAfterAppend_ReturnsResultUnknown(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	leader := c.waitLeader(time.Second)
	for _, id := range c.others(leader.ID) {
		c.net.Isolate(id) // sin mayoría, la entrada no se confirma
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := c.node(leader.ID).Propose(ctx, []byte("x"))
	if !errors.Is(err, ErrResultUnknown) {
		t.Errorf("error = %v; quiero ErrResultUnknown", err)
	}
}

func TestLeaderChanges_NewLeader_NotifiesWithTerm(t *testing.T) {
	c := newCluster(t, 5, testConfig)
	leader := c.waitLeader(time.Second)
	for _, id := range c.ids {
		waitFor(t, time.Second, "aviso de "+string(id), func() bool {
			select {
			case ch := <-c.node(id).LeaderChanges():
				return ch.Term == leader.Term && ch.Leader == leader.ID && ch.IsLeader == (id == leader.ID)
			default:
				return false
			}
		})
	}
}
