package replica

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/storage"
)

// openNotifying abre una líder sobre un log que avisa al escribir, como la
// crea Local.
func openNotifying(t *testing.T, epoch int32) *Partition {
	t.Helper()
	l, err := storage.Open(storage.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return NewReplicatedLeader(newNotifyingLog(l), LeaderConfig{Node: "n1", Epoch: epoch,
		Replicas: []string{"n1", "n2", "n3"}, ISR: []string{"n1", "n2", "n3"}, MinISR: 2})
}

func TestReplicaFetch_Epochs_OlderFencedNewerNotLeader(t *testing.T) {
	p := openNotifying(t, 3)
	ctx := context.Background()
	if _, err := p.ReplicaFetch(ctx, FetchRequest{Follower: "n2", LeaderEpoch: 2, MaxBytes: 1 << 20}); !errors.Is(err, ErrFencedLeaderEpoch) {
		t.Errorf("época 2 contra 3: %v; se esperaba ErrFencedLeaderEpoch", err)
	}
	if _, err := p.ReplicaFetch(ctx, FetchRequest{Follower: "n2", LeaderEpoch: 4, MaxBytes: 1 << 20}); !errors.Is(err, ErrNotLeader) {
		t.Errorf("época 4 contra 3: %v; se esperaba ErrNotLeader", err)
	}
	if _, ok := p.Follower("n2"); ok {
		t.Error("una petición rechazada anotó a la seguidora")
	}
}

func TestReplicaFetch_FromOffset_BatchesAsOnDiskAndFollowerLEO(t *testing.T) {
	p := openNotifying(t, 0)
	ctx := context.Background()
	for _, b := range [][]byte{batch(t, "a", "b"), batch(t, "c")} {
		if _, err := p.Append(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	res, err := p.ReplicaFetch(ctx, FetchRequest{Follower: "n2", Offset: 0, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	disk, _ := p.Log().Read(ctx, 0, 1<<20, storage.ReadUncommitted)
	if !bytes.Equal(res.Batches, disk.Batches) || len(res.Batches) == 0 {
		t.Fatalf("la copia no son los lotes del disco (%d bytes frente a %d)", len(res.Batches), len(disk.Batches))
	}
	if st, ok := p.Follower("n2"); !ok || st.LEO != 0 {
		t.Fatalf("followerLEO = %+v, %v; se esperaba 0", st, ok)
	}
	if _, err := p.ReplicaFetch(ctx, FetchRequest{Follower: "n2", Offset: 4, MaxBytes: 1 << 20}); !errors.Is(err, storage.ErrOffsetOutOfRange) {
		t.Fatalf("offset 4 con LEO 3: %v; se esperaba ErrOffsetOutOfRange", err)
	}
}

func TestReplicaFetch_CaughtUp_ReturnsAsSoonAsTheLeaderWrites(t *testing.T) {
	p := openNotifying(t, 0)
	ctx := context.Background()
	got := make(chan storage.FetchResult, 1)
	go func() {
		res, _ := p.ReplicaFetch(ctx, FetchRequest{Follower: "n2", Offset: 0, MaxBytes: 1 << 20, MaxWait: 10 * time.Second})
		got <- res
	}()
	// La líder anota a la seguidora justo antes de esperar.
	for deadline := time.Now().Add(5 * time.Second); ; {
		if _, ok := p.Follower("n2"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("la petición no llegó a la líder")
		}
		runtime.Gosched()
	}
	start := time.Now()
	if _, err := p.Append(ctx, batch(t, "a")); err != nil {
		t.Fatal(err)
	}
	select {
	case res := <-got:
		if len(res.Batches) == 0 {
			t.Fatal("despertó sin datos")
		}
		if d := time.Since(start); d > time.Second {
			t.Fatalf("tardó %v en despertar", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("la petición no despertó al escribir")
	}
}

func TestReplicaFetch_NothingNew_EmptyAfterMaxWait(t *testing.T) {
	p := openNotifying(t, 0)
	start := time.Now()
	res, err := p.ReplicaFetch(context.Background(), FetchRequest{Follower: "n2", Offset: 0, MaxBytes: 1 << 20, MaxWait: 100 * time.Millisecond})
	if err != nil || len(res.Batches) != 0 {
		t.Fatalf("res %d bytes, err %v; se esperaba vacío", len(res.Batches), err)
	}
	if d := time.Since(start); d < 100*time.Millisecond {
		t.Fatalf("respondió a los %v, antes del plazo", d)
	}
}

// La regla de lastCaughtUp: al día ahora si pide desde el LEO actual; al día
// en la petición anterior si pide desde el LEO que la líder tenía entonces.
func TestRecordFetch_LastCaughtUp_TwoRules(t *testing.T) {
	p := openNotifying(t, 0)
	t0 := time.Unix(1000, 0)
	clock := t0
	p.now = func() time.Time { return clock }

	p.recordFetch("n2", 5, 5) // t0: pide desde el LEO actual
	if st, _ := p.Follower("n2"); !st.LastCaughtUp.Equal(t0) {
		t.Fatalf("al día en t0: %v", st.LastCaughtUp)
	}
	clock = t0.Add(time.Second)
	p.recordFetch("n2", 5, 8) // t0+1: la líder ya tiene 8; ella pide desde 5 = LEO de la petición anterior
	if st, _ := p.Follower("n2"); !st.LastCaughtUp.Equal(t0) || st.LEO != 5 {
		t.Fatalf("tras la segunda: %+v; se esperaba lastCaughtUp = t0", st)
	}
	clock = t0.Add(2 * time.Second)
	p.recordFetch("n2", 8, 12) // t0+2: pide desde 8 = LEO de la anterior → al día en t0+1
	if st, _ := p.Follower("n2"); !st.LastCaughtUp.Equal(t0.Add(time.Second)) {
		t.Fatalf("tras la tercera: %v; se esperaba t0+1s", st.LastCaughtUp)
	}
	clock = t0.Add(3 * time.Second)
	p.recordFetch("n2", 9, 15) // t0+3: no alcanza ni 12 → no avanza
	if st, _ := p.Follower("n2"); !st.LastCaughtUp.Equal(t0.Add(time.Second)) {
		t.Fatalf("rezagada: %v; no debía avanzar", st.LastCaughtUp)
	}
}
