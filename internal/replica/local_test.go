package replica

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
)

// fakeLog es un MetadataLog sobre una FSM real a la que la prueba aplica
// comandos directamente, sin Raft.
type fakeLog struct {
	*metadata.FSM
	index uint64
}

func (*fakeLog) Propose(context.Context, metadata.Command) error { return nil }
func (*fakeLog) IsController() bool                              { return false }

// apply aplica cmd en la siguiente entrada del log.
func (f *fakeLog) apply(t *testing.T, cmd metadata.Command) {
	t.Helper()
	b, err := metadata.Encode(cmd)
	if err != nil {
		t.Fatal(err)
	}
	f.index++
	if res := f.Apply(raft.CommittedEntry{Index: f.index, Term: 1, Command: b}); res != nil {
		t.Fatalf("Apply(%#v): %v", cmd, res)
	}
}

// cluster devuelve un log con n1…n5 registrados y el tema pedidos con
// p0 = n1, n2, n3; p1 = n2, n3, n4; p2 = n3, n4, n5; p3 = n4, n5, n1.
func cluster(t *testing.T) *fakeLog {
	t.Helper()
	f := &fakeLog{FSM: metadata.NewFSM()}
	for _, n := range []string{"n1", "n2", "n3", "n4", "n5"} {
		f.apply(t, metadata.RegisterBroker{Node: n, Addr: "a-" + n, Incarnation: "i-" + n})
	}
	f.apply(t, metadata.CreateTopic{RequestID: "r1", Topic: "pedidos", Partitions: []metadata.PartitionAssignment{
		{Replicas: []string{"n1", "n2", "n3"}}, {Replicas: []string{"n2", "n3", "n4"}},
		{Replicas: []string{"n3", "n4", "n5"}}, {Replicas: []string{"n4", "n5", "n1"}},
	}})
	return f
}

func newLocal(t *testing.T, node string, ml metadata.MetadataLog, dir string) *Local {
	t.Helper()
	l := NewLocal(LocalConfig{Node: node, Dir: dir}, ml)
	t.Cleanup(func() {
		if err := l.closeAll(); err != nil {
			t.Error(err)
		}
	})
	return l
}

func wantRole(t *testing.T, l *Local, p int32, role Role, epoch int32) {
	t.Helper()
	got, e, ok := l.Role("pedidos", p)
	if !ok || got != role || e != epoch {
		t.Fatalf("pedidos-%d: rol %v epoch %d abierta %v; se esperaba %v con epoch %d", p, got, e, ok, role, epoch)
	}
}

func TestLocalReconcile_TopicCreated_OpensOwnReplicasWithTheirRole(t *testing.T) {
	ml := cluster(t)
	l := newLocal(t, "n3", ml, t.TempDir())
	l.reconcile(context.Background(), ml.Current())

	wantRole(t, l, 0, Follower, 1)
	wantRole(t, l, 1, Follower, 1)
	wantRole(t, l, 2, Leader, 1)
	if _, _, ok := l.Role("pedidos", 3); ok {
		t.Fatal("pedidos-3 abierta en n3, que no es réplica")
	}
	if p, err := l.Get("pedidos", 2); err != nil || p.LeaderEpoch() != 1 {
		t.Fatalf("Get(pedidos-2) = %v, %v; se esperaba la réplica líder", p, err)
	}
	if _, err := l.Get("pedidos", 0); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Get(pedidos-0) = %v; se esperaba ErrNotLeader", err)
	}
	if _, err := l.Get("pedidos", 3); !errors.Is(err, ErrUnknownTopicOrPartition) {
		t.Fatalf("Get(pedidos-3) = %v; se esperaba ErrUnknownTopicOrPartition", err)
	}
	if l.Applied() != ml.Current().Index() {
		t.Fatalf("Applied = %d; se esperaba %d", l.Applied(), ml.Current().Index())
	}
}

func TestLocalReconcile_LeaderChange_SwapsRolesAndEpoch(t *testing.T) {
	ml := cluster(t)
	n1 := newLocal(t, "n1", ml, t.TempDir())
	n2 := newLocal(t, "n2", ml, t.TempDir())
	n1.reconcile(context.Background(), ml.Current())
	n2.reconcile(context.Background(), ml.Current())
	ml.apply(t, metadata.LeaderChange{Topic: "pedidos", Partition: 0, Leader: "n2", ISR: []string{"n1", "n2", "n3"}, LeaderEpoch: 1})
	n1.reconcile(context.Background(), ml.Current())
	n2.reconcile(context.Background(), ml.Current())

	wantRole(t, n1, 0, Follower, 2)
	wantRole(t, n2, 0, Leader, 2)
	p, err := n2.Get("pedidos", 0)
	if err != nil || p.LeaderEpoch() != 2 {
		t.Fatalf("Get en n2 = %v, %v; se esperaba la líder con epoch 2", p, err)
	}
	if _, err := n1.Get("pedidos", 0); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Get en n1 = %v; se esperaba ErrNotLeader", err)
	}
}

func TestLocalReconcile_ImagesSkipped_SameRoleNewEpochIsAChange(t *testing.T) {
	ml := cluster(t)
	l := newLocal(t, "n3", ml, t.TempDir())
	l.reconcile(context.Background(), ml.Current())
	old, _ := l.Get("pedidos", 2)

	// Dos cambios entre dos imágenes procesadas: n4 lidera con epoch 2 y n3
	// vuelve con epoch 3. El rol de n3 es el mismo antes y después.
	ml.apply(t, metadata.LeaderChange{Topic: "pedidos", Partition: 2, Leader: "n4", ISR: []string{"n3", "n4", "n5"}, LeaderEpoch: 1})
	ml.apply(t, metadata.LeaderChange{Topic: "pedidos", Partition: 2, Leader: "n3", ISR: []string{"n3", "n4", "n5"}, LeaderEpoch: 2})
	l.reconcile(context.Background(), ml.Current())

	wantRole(t, l, 2, Leader, 3)
	p, _ := l.Get("pedidos", 2)
	if p == old || p.LeaderEpoch() != 3 {
		t.Fatalf("la réplica sigue con epoch %d; se esperaba una réplica nueva con epoch 3", p.LeaderEpoch())
	}
	if p.Log() != old.Log() {
		t.Fatal("el cambio de epoch abrió otro log; debe reutilizar el mismo")
	}
}

func TestLocalReconcile_Cancelled_ImageNotMarkedApplied(t *testing.T) {
	ml := cluster(t)
	l := newLocal(t, "n3", ml, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	l.reconcile(ctx, ml.Current())
	if l.Applied() != 0 {
		t.Fatalf("Applied = %d tras una pasada cancelada; se esperaba 0", l.Applied())
	}
	l.reconcile(context.Background(), ml.Current())
	wantRole(t, l, 2, Leader, 1)
}

func TestLocalReconcile_OlderImage_Ignored(t *testing.T) {
	ml := cluster(t)
	l := newLocal(t, "n3", ml, t.TempDir())
	before := ml.Current()
	ml.apply(t, metadata.LeaderChange{Topic: "pedidos", Partition: 2, Leader: "n4", ISR: []string{"n3", "n4", "n5"}, LeaderEpoch: 1})
	l.reconcile(context.Background(), ml.Current())
	l.reconcile(context.Background(), before)

	wantRole(t, l, 2, Follower, 2)
}

func TestLocalRun_TopicCreatedAfterStart_OpenedAndClosedOnCancel(t *testing.T) {
	f := &fakeLog{FSM: metadata.NewFSM()}
	for _, n := range []string{"n1", "n2", "n3", "n4", "n5"} {
		f.apply(t, metadata.RegisterBroker{Node: n, Addr: "a-" + n, Incarnation: "i-" + n})
	}
	dir := t.TempDir()
	l := NewLocal(LocalConfig{Node: "n1", Dir: dir}, f)
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- l.Run(ctx) }()

	f.apply(t, metadata.CreateTopic{RequestID: "r1", Topic: "pedidos", Partitions: []metadata.PartitionAssignment{
		{Replicas: []string{"n1", "n2"}}}})
	eventually(t, func() bool { _, err := l.Get("pedidos", 0); return err == nil })

	p, _ := l.Get("pedidos", 0)
	if _, err := p.Append(context.Background(), batch(t, "a", "b")); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-errc; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := l.Get("pedidos", 0); !errors.Is(err, ErrUnknownTopicOrPartition) {
		t.Fatalf("tras parar, Get = %v; se esperaba ErrUnknownTopicOrPartition", err)
	}

	// Lo escrito sigue en disco: otro gestor sobre la misma carpeta lo ve.
	again := newLocal(t, "n1", f, dir)
	again.reconcile(context.Background(), f.Current())
	q, err := again.Get("pedidos", 0)
	if err != nil {
		t.Fatal(err)
	}
	if leo := q.Log().LogEndOffset(); leo != 2 {
		t.Fatalf("LEO tras reabrir %d; se esperaba 2", leo)
	}
}

func TestLocalGet_ConcurrentWithReconcile_NoRace(t *testing.T) {
	ml := cluster(t)
	l := newLocal(t, "n3", ml, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			_, _ = l.Get("pedidos", 2)
			_, _, _ = l.Role("pedidos", 1)
		}
	}()
	l.reconcile(ctx, ml.Current())
	for e := int32(0); e < 20; e++ {
		leader := "n3"
		if e%2 == 0 {
			leader = "n4"
		}
		ml.apply(t, metadata.LeaderChange{Topic: "pedidos", Partition: 2, Leader: leader, ISR: []string{"n3", "n4", "n5"}, LeaderEpoch: e + 1})
		l.reconcile(ctx, ml.Current())
	}
	cancel()
	<-done
	wantRole(t, l, 2, Leader, 21)
}

// eventually espera a que cond se cumpla, como mucho 2 s.
func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("la condición no se cumplió en 2 s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
