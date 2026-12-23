package replica

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

func wantDesired(t *testing.T, p *Partition, now time.Time, lag time.Duration, want ...string) {
	t.Helper()
	got, change := p.desiredISR(now, lag)
	switch {
	case want == nil && change:
		t.Fatalf("pide el ISR %v; no debía pedir nada", got)
	case want != nil && (!change || !sameMembers(got, want)):
		t.Fatalf("ISR deseado %v (cambio %v); se esperaba %v", got, change, want)
	}
}

func TestDesiredISR_LaggingFollowerLeaves_AfterLagTimeMax(t *testing.T) {
	p := openNotifying(t, 1)
	t0 := time.Unix(1000, 0)
	clock := t0
	p.now = func() time.Time { return clock }
	lag := 10 * time.Second

	wantDesired(t, p, t0, lag) // empieza a contar: nadie ha pedido nada aún
	clock = t0.Add(8 * time.Second)
	p.recordFetch("n2", 0, 0) // n2 al día en t0+8; n3 no pide nada
	wantDesired(t, p, t0.Add(10*time.Second), lag)
	wantDesired(t, p, t0.Add(10*time.Second+time.Millisecond), lag, "n1", "n2")
	// n2 sale también si deja de estar al día más de lag.
	wantDesired(t, p, t0.Add(18*time.Second+time.Millisecond), lag, "n1")
}

func TestDesiredISR_EveryFollowerLagging_TheLeaderNeverLeaves(t *testing.T) {
	p := openNotifying(t, 1)
	t0 := time.Unix(1000, 0)
	wantDesired(t, p, t0, time.Second)
	wantDesired(t, p, t0.Add(time.Hour), time.Second, "n1")
	if err := p.setISR([]string{"n1"}); err != nil {
		t.Fatal(err)
	}
	wantDesired(t, p, t0.Add(2*time.Hour), time.Second)
}

func TestDesiredISR_ReplicaOutsideTheISR_ReturnsWhenItReachesTheHighWatermark(t *testing.T) {
	p := openNotifying(t, 1)
	if err := p.setISR([]string{"n1", "n2"}); err != nil {
		t.Fatal(err)
	}
	called := 0
	p.cfg.CaughtUp = func() { called++ }
	if _, err := p.Append(context.Background(), batch(t, "a", "b", "c")); err != nil {
		t.Fatal(err)
	}
	fetchFrom(t, p, "n2", 3)
	wantHW(t, p, 3, "n2 lo tiene todo")
	now := time.Now()
	fetchFrom(t, p, "n3", 1)
	wantDesired(t, p, now, time.Hour)
	if called != 0 {
		t.Fatalf("avisó %d veces sin que n3 pudiera volver", called)
	}
	fetchFrom(t, p, "n3", 3)
	wantDesired(t, p, now, time.Hour, "n1", "n2", "n3")
	if called != 1 {
		t.Fatalf("avisó %d veces; se esperaba una", called)
	}
}

// Una réplica que alcanza el HW pero no el comienzo de la época puede tener
// registros de una líder anterior que esta no tiene: no vuelve hasta copiar
// lo de esta época.
func TestDesiredISR_ReplicaBelowTheEpochStart_DoesNotReturn(t *testing.T) {
	l, err := storage.Open(storage.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	for range 5 {
		if _, err := l.AppendAsLeader(context.Background(), batch(t, "x"), 1); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.SetHighWatermark(2); err != nil {
		t.Fatal(err)
	}
	p := NewReplicatedLeader(newNotifyingLog(l), LeaderConfig{Node: "n1", Epoch: 2,
		Replicas: []string{"n1", "n2", "n3"}, ISR: []string{"n1", "n2"}, MinISR: 2})
	now := time.Now()
	fetchFrom(t, p, "n3", 2)
	wantDesired(t, p, now, time.Hour)
	fetchFrom(t, p, "n3", 5)
	wantDesired(t, p, now, time.Hour, "n1", "n2", "n3")
}

// Una réplica readmitida tiene un plazo completo desde que vuelve, aunque su
// última puesta al día sea antigua.
func TestDesiredISR_Readmitted_GetsAFullLagWindow(t *testing.T) {
	p := openNotifying(t, 1)
	t0 := time.Unix(1000, 0)
	clock := t0
	p.now = func() time.Time { return clock }
	lag := 10 * time.Second
	if err := p.setISR([]string{"n1", "n2"}); err != nil {
		t.Fatal(err)
	}
	p.recordFetch("n2", 0, 0)
	p.recordFetch("n3", 0, 0)
	wantDesired(t, p, t0, lag, "n1", "n2", "n3")
	clock = t0.Add(30 * time.Second)
	if err := p.setISR([]string{"n1", "n2", "n3"}); err != nil { // n3 vuelve en t0+30
		t.Fatal(err)
	}
	clock = t0.Add(35 * time.Second)
	p.recordFetch("n2", 0, 0) // n2 sigue al día; n3 no ha vuelto a pedir desde t0
	wantDesired(t, p, t0.Add(39*time.Second), lag)
	wantDesired(t, p, t0.Add(40*time.Second+time.Millisecond), lag, "n1", "n2")
}

func TestDesiredISR_Retired_AsksForNothing(t *testing.T) {
	p := openNotifying(t, 1)
	p.retire()
	wantDesired(t, p, time.Now().Add(time.Hour), time.Millisecond)
}

// fakeController atiende las peticiones de cambio de ISR aplicando el
// IsrChange a la FSM de la prueba, como lo haría el controlador por Raft.
type fakeController struct {
	ml   *fakeLog
	mu   sync.Mutex
	reqs []AlterISRRequest
	fail error
}

func (f *fakeController) AlterISR(_ context.Context, req AlterISRRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, req)
	if f.fail != nil {
		return f.fail
	}
	b, err := metadata.Encode(metadata.ISRChange{Topic: req.Topic, Partition: req.Partition, ISR: req.ISR,
		LeaderEpoch: req.LeaderEpoch, PartitionEpoch: req.PartitionEpoch})
	if err != nil {
		return err
	}
	f.ml.index++
	if res := f.ml.Apply(raft.CommittedEntry{Index: f.ml.index, Term: 1, Command: b}); res != nil {
		if err, ok := res.(error); ok {
			return err
		}
	}
	return nil
}

func (f *fakeController) requests() []AlterISRRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reqs)
}

// available quita el cercado a los nodos, como tras su primer heartbeat:
// el controlador no readmite en el ISR a un nodo cercado.
func available(t *testing.T, ml *fakeLog, nodes ...string) {
	t.Helper()
	for _, n := range nodes {
		b, _ := ml.Current().Broker(n)
		ml.apply(t, metadata.UnfenceBroker{Node: n, Epoch: b.Epoch})
	}
}

func partitionOf(ml *fakeLog, p int32) metadata.Partition {
	tp, _ := ml.Current().Topic("pedidos")
	return tp.Partitions[p]
}

// La líder de pedidos-0 en n1 pide sacar a n3, que no copia; espera a
// adoptar la imagen nueva antes de volver a decidir; y pide readmitirlo
// cuando se pone al día.
func TestLocalCheckISR_ShrinkWaitForTheImageThenExpand(t *testing.T) {
	ml := cluster(t)
	available(t, ml, "n1", "n2", "n3")
	ctrl := &fakeController{ml: ml}
	l := NewLocal(LocalConfig{Node: "n1", Dir: t.TempDir(), ISR: ctrl, LagTimeMax: 10 * time.Second}, ml)
	t.Cleanup(func() { l.closeAll() })
	ctx := context.Background()
	l.reconcile(ctx, ml.Current())
	p, err := l.Get("pedidos", 0)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	clock := t0
	p.now = func() time.Time { return clock }
	sent := map[key]isrSent{}
	before := partitionOf(ml, 0)

	l.checkISR(ctx, t0, sent)
	clock = t0.Add(8 * time.Second)
	p.recordFetch("n2", 0, 0)
	l.checkISR(ctx, t0.Add(11*time.Second), sent)
	reqs := ctrl.requests()
	if len(reqs) != 1 || !sameMembers(reqs[0].ISR, []string{"n1", "n2"}) || reqs[0].Leader != "n1" ||
		reqs[0].LeaderEpoch != before.LeaderEpoch || reqs[0].PartitionEpoch != before.PartitionEpoch {
		t.Fatalf("peticiones %+v; se esperaba sacar a n3 con las épocas %d y %d", reqs, before.LeaderEpoch, before.PartitionEpoch)
	}
	if got := partitionOf(ml, 0); len(got.ISR) != 2 {
		t.Fatalf("la imagen no cambió: %+v", got)
	}

	// La réplica todavía usa el ISR viejo: no decide sobre la imagen nueva.
	l.checkISR(ctx, t0.Add(12*time.Second), sent)
	if n := len(ctrl.requests()); n != 1 {
		t.Fatalf("%d peticiones antes de adoptar la imagen", n)
	}
	l.reconcile(ctx, ml.Current())
	if !sameMembers(p.ISR(), []string{"n1", "n2"}) {
		t.Fatalf("ISR de la réplica %v", p.ISR())
	}
	l.checkISR(ctx, t0.Add(12*time.Second), sent)
	if n := len(ctrl.requests()); n != 1 {
		t.Fatalf("%d peticiones sin nada que cambiar", n)
	}

	p.recordFetch("n3", 0, 0) // al día: puede volver
	select {
	case <-l.caughtUp:
	default:
		t.Fatal("la réplica no avisó de que n3 puede volver")
	}
	l.checkISR(ctx, t0.Add(12*time.Second), sent)
	reqs = ctrl.requests()
	if len(reqs) != 2 || len(reqs[1].ISR) != 3 || reqs[1].PartitionEpoch != before.PartitionEpoch+1 {
		t.Fatalf("peticiones %+v; se esperaba readmitir a n3 sobre la época de partición siguiente", reqs)
	}
	l.reconcile(ctx, ml.Current())
	if len(p.ISR()) != 3 {
		t.Fatalf("ISR de la réplica %v", p.ISR())
	}
}

// Una petición rechazada no se repite en cada revisión: se espera isrRetry.
func TestLocalCheckISR_Rejected_RetriedAfterAPause(t *testing.T) {
	ml := cluster(t)
	ctrl := &fakeController{ml: ml, fail: errors.New("sin controlador")}
	l := NewLocal(LocalConfig{Node: "n1", Dir: t.TempDir(), ISR: ctrl, LagTimeMax: time.Second}, ml)
	t.Cleanup(func() { l.closeAll() })
	ctx := context.Background()
	l.reconcile(ctx, ml.Current())
	t0 := time.Now()
	sent := map[key]isrSent{}
	l.checkISR(ctx, t0, sent)
	for _, d := range []time.Duration{2 * time.Second, 2*time.Second + 100*time.Millisecond, 2*time.Second + 900*time.Millisecond} {
		l.checkISR(ctx, t0.Add(d), sent)
	}
	if n := len(ctrl.requests()); n != 1 {
		t.Fatalf("%d peticiones en menos de isrRetry; se esperaba 1", n)
	}
	l.checkISR(ctx, t0.Add(3*time.Second+time.Millisecond), sent)
	if n := len(ctrl.requests()); n != 2 {
		t.Fatalf("%d peticiones tras isrRetry; se esperaban 2", n)
	}
}

// Con Run: la seguidora que no copia sale del ISR en unos LagTimeMax, y al
// ponerse al día vuelve enseguida, sin esperar a la revisión periódica.
func TestLocalRun_LaggingFollowerLeavesAndReturnsQuickly(t *testing.T) {
	ml := cluster(t)
	available(t, ml, "n1", "n2", "n3")
	ctrl := &fakeController{ml: ml}
	lag := 600 * time.Millisecond
	l := NewLocal(LocalConfig{Node: "n1", Dir: t.TempDir(), ISR: ctrl, LagTimeMax: lag}, ml)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	var p *Partition
	waitUntil(t, 2*time.Second, "la réplica líder abierta", func() bool {
		var err error
		p, err = l.Get("pedidos", 0)
		return err == nil
	})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { // n2 copia sin parar; n3, nada
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				p.recordFetch("n2", p.Log().LogEndOffset(), p.Log().LogEndOffset())
			}
		}
	})
	defer func() { close(stop); wg.Wait() }()

	start := time.Now()
	waitUntil(t, 5*lag, "n3 sale del ISR", func() bool { return len(partitionOf(ml, 0).ISR) == 2 })
	if d := time.Since(start); d < lag {
		t.Fatalf("salió a los %v, antes de LagTimeMax", d)
	}
	waitUntil(t, 2*time.Second, "la réplica adopta el ISR nuevo", func() bool { return len(p.ISR()) == 2 })
	back := time.Now()
	p.recordFetch("n3", p.Log().LogEndOffset(), p.Log().LogEndOffset())
	waitUntil(t, lag/2, "n3 vuelve antes de la revisión periódica", func() bool { return len(partitionOf(ml, 0).ISR) == 3 })
	t.Logf("salida a los %v; vuelta a los %v", back.Sub(start), time.Since(back))
}

func waitUntil(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: no ocurrió en %v", what, d)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
