package metadata

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/raft"
)

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

const waitTimeout = 5 * time.Second

// eventually espera hasta que cond se cumpla o pase waitTimeout.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("no se cumplió en %v: %s", waitTimeout, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func testConfig(id raft.NodeID, peers []raft.NodeID, dir string) raft.Config {
	cfg := raft.DefaultConfig(id, peers, dir)
	cfg.ElectionTimeout = 100 * time.Millisecond
	cfg.HeartbeatInterval = 10 * time.Millisecond
	cfg.RPCTimeout = 20 * time.Millisecond
	cfg.Logger = discardLogger
	return cfg
}

// member es un nodo del grupo de prueba con su máquina de estados y su
// MetadataLog en marcha.
type member struct {
	id   raft.NodeID
	node *raft.Node
	fsm  *FSM
	log  *Log
}

// startGroup arranca size nodos sobre una red en memoria, cada uno con su
// Log.Run, y los detiene al acabar la prueba.
func startGroup(t *testing.T, size int) []*member {
	t.Helper()
	net := raft.NewMemNetwork()
	var ids []raft.NodeID
	for i := 1; i <= size; i++ {
		ids = append(ids, raft.NodeID(fmt.Sprintf("n%d", i)))
	}
	var members []*member
	for _, id := range ids {
		var peers []raft.NodeID
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		fsm := NewFSM()
		node, err := raft.NewNode(testConfig(id, peers, t.TempDir()), fsm, net.Transport(id), raft.NewStateStore(t.TempDir()))
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		net.Register(id, node)
		members = append(members, &member{id: id, node: node, fsm: fsm, log: NewLog(node, fsm, discardLogger)})
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{}, size)
	for _, m := range members {
		m.node.Start()
		go func() { m.log.Run(ctx); done <- struct{}{} }()
	}
	t.Cleanup(func() {
		cancel()
		for range members {
			<-done
		}
		for _, m := range members {
			m.node.Stop()
		}
	})
	return members
}

// controller espera a que haya un controlador activo y lo devuelve.
func controller(t *testing.T, members []*member) *member {
	t.Helper()
	var c *member
	eventually(t, "un controlador activo", func() bool {
		for _, m := range members {
			if m.log.IsController() {
				c = m
				return true
			}
		}
		return false
	})
	return c
}

func TestLogIsController_AfterElection_OnlyTheLeaderAfterItsBarrier(t *testing.T) {
	members := startGroup(t, 3)
	c := controller(t, members)

	st := c.node.Status()
	if st.Role != raft.Leader {
		t.Fatalf("el controlador %s es %v; quiero líder", c.id, st.Role)
	}
	if c.fsm.Current().Index() == 0 {
		t.Error("el controlador está activo con la imagen vacía: no aplicó su barrera")
	}
	for _, m := range members {
		if m != c && m.log.IsController() {
			t.Errorf("%s también dice ser el controlador", m.id)
		}
	}
}

func TestLogPropose_OnController_AppliedOnEveryNode(t *testing.T) {
	members := startGroup(t, 3)
	c := controller(t, members)

	reg := RegisterBroker{Node: "n4", Addr: "127.0.0.1:9204", Incarnation: "b7e2"}
	if err := c.log.Propose(t.Context(), reg); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	// Propose vuelve con el comando aplicado en el controlador.
	want := mustBroker(t, c.log.Current(), "n4")
	if want.Epoch == 0 || !want.Fenced {
		t.Fatalf("fila en el controlador = %+v; quiero epoch > 0 y cercada", want)
	}
	for _, m := range members {
		eventually(t, fmt.Sprintf("%s aplica el registro", m.id), func() bool {
			got, ok := m.log.Current().Broker("n4")
			return ok && got == want
		})
	}
}

func TestLogPropose_OnFollower_NotControllerWithControllerAddress(t *testing.T) {
	members := startGroup(t, 3)
	c := controller(t, members)
	err := c.log.Propose(t.Context(), RegisterBroker{Node: string(c.id), Addr: "127.0.0.1:9201", Incarnation: "x"})
	if err != nil {
		t.Fatalf("registrar el controlador: %v", err)
	}
	var f *member
	for _, m := range members {
		if m != c {
			f = m
			break
		}
	}
	eventually(t, "el seguidor conoce al líder y su dirección", func() bool {
		_, ok := f.log.Current().Broker(string(c.id))
		return ok && f.node.Status().Leader == c.id
	})

	err = f.log.Propose(t.Context(), Barrier{})
	var nc *NotControllerError
	if !errors.As(err, &nc) {
		t.Fatalf("err = %v; quiero *NotControllerError", err)
	}
	if nc.Leader != string(c.id) || nc.Addr != "127.0.0.1:9201" {
		t.Errorf("NotControllerError = %+v; quiero %s en 127.0.0.1:9201", nc, c.id)
	}
}

func TestLogPropose_RejectedByStateMachine_ReturnsItsError(t *testing.T) {
	members := startGroup(t, 3)
	c := controller(t, members)
	err := c.log.Propose(t.Context(), FenceBroker{Node: "n9", Epoch: 1})
	if !errors.Is(err, ErrUnknownBroker) {
		t.Fatalf("err = %v; quiero ErrUnknownBroker", err)
	}
}

func TestLogPropose_NoController_NotControllerWithoutAddress(t *testing.T) {
	fsm := NewFSM()
	cfg := testConfig("n1", []raft.NodeID{"n2", "n3"}, t.TempDir())
	node, err := raft.NewNode(cfg, fsm, raft.NewMemNetwork().Transport("n1"), raft.NewStateStore(cfg.Dir))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	node.Start()
	t.Cleanup(node.Stop)
	l := NewLog(node, fsm, discardLogger)

	var nc *NotControllerError
	if err := l.Propose(t.Context(), Barrier{}); !errors.As(err, &nc) || *nc != (NotControllerError{}) {
		t.Fatalf("err = %v; quiero NotControllerError vacío", err)
	}
}

func TestLogWatch_ProposeOnController_ReaderOnFollowerSeesNewImage(t *testing.T) {
	members := startGroup(t, 3)
	c := controller(t, members)
	var f *member
	for _, m := range members {
		if m != c {
			f = m
			break
		}
	}
	notices := f.log.Watch(t.Context())
	if err := c.log.Propose(t.Context(), RegisterBroker{Node: "n4", Addr: "a:4", Incarnation: "b7e2"}); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	deadline := time.After(waitTimeout)
	for {
		select {
		case <-notices:
			if _, ok := f.log.Current().Broker("n4"); ok {
				return
			}
		case <-deadline:
			t.Fatal("el seguidor no recibió aviso de la imagen con n4")
		}
	}
}

func TestLog_RestartedNode_RebuildsImageFromItsLog(t *testing.T) {
	dir := t.TempDir()
	// start arranca n1, solo, sobre el log en disco de dir y espera a que sea
	// el controlador activo. Devuelve su Log y la función que lo detiene.
	start := func() (*Log, func()) {
		fl, err := raft.OpenFileLog(raft.LogPath(dir), discardLogger)
		if err != nil {
			t.Fatalf("OpenFileLog: %v", err)
		}
		fsm := NewFSM()
		node, err := raft.NewNode(testConfig("n1", nil, dir), fsm, raft.NewMemNetwork().Transport("n1"),
			raft.NewStateStore(dir), raft.WithLog(fl))
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		node.Start()
		l := NewLog(node, fsm, discardLogger)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { l.Run(ctx); close(done) }()
		eventually(t, "n1 controlador", l.IsController)
		return l, func() {
			cancel()
			<-done
			node.Stop()
			if err := fl.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}
	}

	l, stop := start()
	for _, cmd := range []Command{
		RegisterBroker{Node: "n4", Addr: "a:4", Incarnation: "b7e2"},
		RegisterBroker{Node: "n5", Addr: "a:5", Incarnation: "c3d4"},
	} {
		if err := l.Propose(t.Context(), cmd); err != nil {
			t.Fatalf("Propose(%#v): %v", cmd, err)
		}
	}
	n4 := mustBroker(t, l.Current(), "n4")
	if err := l.Propose(t.Context(), UnfenceBroker{Node: "n4", Epoch: n4.Epoch}); err != nil {
		t.Fatalf("Unfence: %v", err)
	}
	before := l.Current().Brokers()
	stop()

	// La imagen solo vive en memoria: el nodo nuevo la rehace con el log.
	l, stop = start()
	defer stop()
	if got := l.Current().Brokers(); !reflect.DeepEqual(got, before) {
		t.Errorf("tras reiniciar:\n%+v\nquiero:\n%+v", got, before)
	}
}
