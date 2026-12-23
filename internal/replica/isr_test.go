package replica

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

// fetchFrom hace una petición de copia de node desde offset, sin espera.
func fetchFrom(t *testing.T, p *Partition, node string, offset int64) {
	t.Helper()
	_, err := p.ReplicaFetch(context.Background(), FetchRequest{
		Follower: node, LeaderEpoch: p.LeaderEpoch(), Offset: offset, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatalf("ReplicaFetch de %s desde %d: %v", node, offset, err)
	}
}

func wantHW(t *testing.T, p *Partition, want int64, why string) {
	t.Helper()
	if hw := p.Log().HighWatermark(); hw != want {
		t.Fatalf("%s: HW %d; se esperaba %d", why, hw, want)
	}
}

type appended struct {
	base int64
	err  error
}

// appendCommitted lanza AppendCommitted y espera a que el lote esté escrito.
func appendCommitted(ctx context.Context, t *testing.T, p *Partition, values ...string) <-chan appended {
	t.Helper()
	leo := p.Log().LogEndOffset()
	b := batch(t, values...)
	out := make(chan appended, 1)
	go func() {
		base, err := p.AppendCommitted(ctx, b)
		out <- appended{base, err}
	}()
	eventually(t, func() bool { return p.Log().LogEndOffset() == leo+int64(len(values)) })
	return out
}

func wantPending(t *testing.T, out <-chan appended, why string) {
	t.Helper()
	select {
	case r := <-out:
		t.Fatalf("%s: respondió %+v sin estar confirmado", why, r)
	case <-time.After(30 * time.Millisecond):
	}
}

func result(t *testing.T, out <-chan appended) appended {
	t.Helper()
	select {
	case r := <-out:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("AppendCommitted no respondió")
		return appended{}
	}
}

// El high watermark es el menor LEO del ISR, y una réplica que aún no ha
// pedido nada en esta época lo detiene.
func TestHighWatermark_ThreeReplicas_IsTheSmallestLEOOfTheISR(t *testing.T) {
	p := openNotifying(t, 1)
	if _, err := p.Append(context.Background(), batch(t, "a", "b", "c")); err != nil {
		t.Fatal(err)
	}
	wantHW(t, p, 0, "nadie ha copiado")
	fetchFrom(t, p, "n2", 3)
	wantHW(t, p, 0, "n3 no ha pedido nada")
	fetchFrom(t, p, "n3", 0)
	wantHW(t, p, 0, "n3 pide desde 0")
	fetchFrom(t, p, "n3", 3)
	wantHW(t, p, 3, "las tres tienen los tres registros")

	// Con ReadCommitted no se ve lo que falta por copiar.
	if _, err := p.Append(context.Background(), batch(t, "d")); err != nil {
		t.Fatal(err)
	}
	res, err := p.Log().Read(context.Background(), 3, 1<<20, storage.ReadCommitted)
	if err != nil || len(res.Batches) != 0 {
		t.Fatalf("lectura desde 3 con HW 3: %d bytes, %v; se esperaba vacío", len(res.Batches), err)
	}
}

func TestAppendCommitted_SlowFollower_WaitsUntilItCopies(t *testing.T) {
	p := openNotifying(t, 1)
	out := appendCommitted(context.Background(), t, p, "a", "b")
	fetchFrom(t, p, "n2", 2)
	wantPending(t, out, "falta n3")
	fetchFrom(t, p, "n3", 2)
	if r := result(t, out); r.err != nil || r.base != 0 {
		t.Fatalf("resultado %+v; se esperaba el offset 0", r)
	}
}

func TestAppendCommitted_NobodyCopies_ContextErrorAndBatchKept(t *testing.T) {
	p := openNotifying(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := p.AppendCommitted(ctx, batch(t, "a")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v; se esperaba DeadlineExceeded", err)
	}
	if leo := p.Log().LogEndOffset(); leo != 1 {
		t.Fatalf("LEO %d; el lote debía quedar escrito", leo)
	}
	wantHW(t, p, 0, "vencer no confirma")
}

func TestAppendCommitted_ISRBelowMinimum_RejectedWithoutWriting(t *testing.T) {
	p := openNotifying(t, 1)
	if err := p.setISR([]string{"n1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.AppendCommitted(context.Background(), batch(t, "a")); !errors.Is(err, ErrNotEnoughReplicas) {
		t.Fatalf("%v; se esperaba ErrNotEnoughReplicas", err)
	}
	if leo := p.Log().LogEndOffset(); leo != 0 {
		t.Fatalf("LEO %d: se escribió un lote rechazado", leo)
	}
	// Quien solo pide la escritura de la líder no depende del mínimo.
	if _, err := p.Append(context.Background(), batch(t, "a")); err != nil {
		t.Fatal(err)
	}
}

// Sacar a la réplica lenta confirma lo que las demás ya tenían.
func TestSetISR_SlowReplicaLeaves_PendingBatchIsCommitted(t *testing.T) {
	p := openNotifying(t, 1)
	out := appendCommitted(context.Background(), t, p, "a")
	fetchFrom(t, p, "n2", 1)
	wantPending(t, out, "n3 sigue en el ISR")
	if err := p.setISR([]string{"n1", "n2"}); err != nil {
		t.Fatal(err)
	}
	if r := result(t, out); r.err != nil || r.base != 0 {
		t.Fatalf("resultado %+v; se esperaba el offset 0", r)
	}
	wantHW(t, p, 1, "n1 y n2 tienen el lote")
}

// Con el ISR por debajo del mínimo no se confirma nada, aunque lo tengan todas
// las réplicas que quedan en él: habría menos copias de las prometidas. Al
// recuperarse, se confirma.
func TestSetISR_BelowMinimumAfterWriting_NothingConfirmedUntilItRecovers(t *testing.T) {
	p := openNotifying(t, 1)
	out := appendCommitted(context.Background(), t, p, "a")
	if err := p.setISR([]string{"n1"}); err != nil {
		t.Fatal(err)
	}
	wantPending(t, out, "el ISR es solo la líder")
	wantHW(t, p, 0, "una sola copia")
	if err := p.setISR([]string{"n1", "n2"}); err != nil {
		t.Fatal(err)
	}
	fetchFrom(t, p, "n2", 1)
	if r := result(t, out); r.err != nil || r.base != 0 {
		t.Fatalf("resultado %+v; se esperaba el offset 0", r)
	}
}

// Un tema con menos réplicas que el mínimo rechaza ACKS_ALL, pero lo que
// escribe con ACKS_LEADER se confirma y se puede leer.
func TestHighWatermark_FewerReplicasThanMinimum_AdvancesWithAllOfThem(t *testing.T) {
	l, err := storage.Open(storage.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	p := NewReplicatedLeader(l, LeaderConfig{Node: "n1", Replicas: []string{"n1"}, ISR: []string{"n1"}, MinISR: 2})
	if _, err := p.Append(context.Background(), batch(t, "a")); err != nil {
		t.Fatal(err)
	}
	wantHW(t, p, 1, "una réplica de una")
	if _, err := p.AppendCommitted(context.Background(), batch(t, "b")); !errors.Is(err, ErrNotEnoughReplicas) {
		t.Fatalf("%v; se esperaba ErrNotEnoughReplicas", err)
	}
}

func TestRetire_PendingBatch_UnconfirmedAndNoMoreWrites(t *testing.T) {
	p := openNotifying(t, 1)
	out := appendCommitted(context.Background(), t, p, "a")
	p.retire()
	if r := result(t, out); !errors.Is(r.err, ErrUnconfirmed) {
		t.Fatalf("resultado %+v; se esperaba ErrUnconfirmed", r)
	}
	if _, err := p.Append(context.Background(), batch(t, "b")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Append tras retirarse: %v; se esperaba ErrNotLeader", err)
	}
	// Una petición de copia rezagada ya no mueve el high watermark.
	p.recordFetch("n2", 1, 1)
	p.recordFetch("n3", 1, 1)
	if err := p.advance(); err != nil {
		t.Fatal(err)
	}
	wantHW(t, p, 0, "réplica retirada")
	p.retire() // repetirlo no hace nada
}

func TestReplicaFetch_Rejected_DoesNotCountForTheHighWatermark(t *testing.T) {
	p := openNotifying(t, 1)
	if err := p.setISR([]string{"n1", "n2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Append(context.Background(), batch(t, "a")); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		req  FetchRequest
		want error
	}{
		"no es réplica":       {FetchRequest{Follower: "n5", LeaderEpoch: 1, Offset: 1}, ErrNotReplica},
		"es la propia líder":  {FetchRequest{Follower: "n1", LeaderEpoch: 1, Offset: 1}, ErrNotReplica},
		"más allá del log":    {FetchRequest{Follower: "n2", LeaderEpoch: 1, Offset: 9}, storage.ErrOffsetOutOfRange},
		"época anterior":      {FetchRequest{Follower: "n2", LeaderEpoch: 0, Offset: 1}, ErrFencedLeaderEpoch},
		"época que no conoce": {FetchRequest{Follower: "n2", LeaderEpoch: 2, Offset: 1}, ErrNotLeader},
	} {
		if _, err := p.ReplicaFetch(context.Background(), c.req); !errors.Is(err, c.want) {
			t.Errorf("%s: %v; se esperaba %v", name, err, c.want)
		}
	}
	wantHW(t, p, 0, "ninguna petición válida")
}

// El gestor de réplicas lleva al log los cambios de ISR y de época de la
// imagen de metadatos.
func TestLocalReconcile_LeaderChange_RetiresTheOldLeader(t *testing.T) {
	ml := cluster(t)
	l := NewLocal(LocalConfig{Node: "n1", Dir: t.TempDir(), MinInsyncReplicas: 2}, ml)
	t.Cleanup(func() { l.closeAll() })
	l.reconcile(context.Background(), ml.Current())
	p, err := l.Get("pedidos", 0)
	if err != nil {
		t.Fatal(err)
	}
	out := appendCommitted(context.Background(), t, p, "a")
	ml.apply(t, metadata.LeaderChange{Topic: "pedidos", Partition: 0, Leader: "n2", ISR: []string{"n1", "n2", "n3"}, LeaderEpoch: 0})
	l.reconcile(context.Background(), ml.Current())
	if r := result(t, out); !errors.Is(r.err, ErrUnconfirmed) {
		t.Fatalf("resultado %+v; se esperaba ErrUnconfirmed", r)
	}
	// La partición que ya tenía quien atendía una petición no vuelve a escribir.
	if _, err := p.Append(context.Background(), batch(t, "b")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Append en la réplica anterior: %v; se esperaba ErrNotLeader", err)
	}
}
