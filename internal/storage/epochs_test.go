package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/alinadelanoval/bitacora/internal/record"
)

func checkEpochs(t *testing.T, l *PartitionLog, want ...EpochStart) {
	t.Helper()
	if got := l.epochs.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("épocas %v; se esperaban %v", got, want)
	}
}

func TestEpochCache_IgnoresNegativeRepeatedAndEarlierEpochs(t *testing.T) {
	c := newEpochCache(nil)
	c.assign(-1, 0) // un lote sin época
	c.assign(2, 0)
	c.assign(2, 5)
	c.assign(1, 7)
	c.assign(4, 9)
	if got, want := c.snapshot(), []EpochStart{{2, 0}, {4, 9}}; !slices.Equal(got, want) {
		t.Fatalf("épocas %v; se esperaban %v", got, want)
	}
}

func TestAppendAsLeader_NewEpoch_RecordsWhereItStarts(t *testing.T) {
	l := openLog(t)
	if l.LatestEpoch() != -1 {
		t.Fatalf("log vacío: época %d", l.LatestEpoch())
	}
	appendLeader(t, l, 1, "a", "b") // 0–1
	appendLeader(t, l, 1, "c")      // 2
	appendLeader(t, l, 3, "d")      // 3
	appendLeader(t, l, 5, "e", "f") // 4–5
	checkEpochs(t, l, EpochStart{1, 0}, EpochStart{3, 3}, EpochStart{5, 4})
	if l.LatestEpoch() != 5 {
		t.Fatalf("última época %d", l.LatestEpoch())
	}
}

func TestEndOffsetForEpoch_EveryCaseOfTheContract(t *testing.T) {
	if e, end := openLog(t).EndOffsetForEpoch(1); e != -1 || end != -1 {
		t.Fatalf("log vacío: (%d, %d)", e, end)
	}
	l := openLog(t)
	appendLeader(t, l, 2, "a", "b", "c") // época 2: 0–2
	appendLeader(t, l, 4, "d", "e")      // época 4: 3–4
	appendLeader(t, l, 7, "f", "g", "h") // época 7: 5–7, LEO 8
	for _, c := range []struct {
		ask      int32
		epoch    int32
		endAt    int64
		scenario string
	}{
		{-1, -1, -1, "época negativa"},
		{1, 1, 0, "anterior a la primera"},
		{2, 2, 3, "la primera"},
		{3, 2, 3, "un hueco entre épocas"},
		{4, 4, 5, "una intermedia"},
		{6, 4, 5, "el hueco antes de la última"},
		{7, 7, 8, "la última"},
		{9, 7, 8, "posterior a la última"},
	} {
		if e, end := l.EndOffsetForEpoch(c.ask); e != c.epoch || end != c.endAt {
			t.Errorf("%s (%d): (%d, %d); se esperaba (%d, %d)", c.scenario, c.ask, e, end, c.epoch, c.endAt)
		}
	}
}

func TestAppendAsFollower_CopiesTheLeaderEpochs(t *testing.T) {
	leader, follower := openLog(t), openLog(t)
	appendLeader(t, leader, 1, "a", "b")
	appendLeader(t, leader, 2, "c")
	appendLeader(t, leader, 2, "d")
	appendLeader(t, leader, 6, "e")
	if err := follower.AppendAsFollower(context.Background(), mustRead(t, leader, 0, 1<<20, ReadUncommitted)); err != nil {
		t.Fatal(err)
	}
	checkEpochs(t, follower, EpochStart{1, 0}, EpochStart{2, 2}, EpochStart{6, 4})
}

func TestTruncateTo_DropsTheEpochsThatStartFromTheCut(t *testing.T) {
	l := openLog(t)
	appendLeader(t, l, 1, "a", "b")                               // 0–1
	appendLeader(t, l, 2, "c", "d")                               // 2–3
	appendLeader(t, l, 3, "e")                                    // 4
	if err := l.TruncateTo(context.Background(), 3); err != nil { // dentro del lote 2–3
		t.Fatal(err)
	}
	checkEpochs(t, l, EpochStart{1, 0})
	if e, end := l.EndOffsetForEpoch(3); e != 1 || end != 2 {
		t.Fatalf("tras truncar: (%d, %d)", e, end)
	}
	appendLeader(t, l, 4, "x")
	checkEpochs(t, l, EpochStart{1, 0}, EpochStart{4, 2})
}

func TestTruncateTo_IntoAnEarlierSegment_DropsTheLaterEpochs(t *testing.T) {
	dir := t.TempDir()
	l := openLogWith(t, Options{Dir: dir, SegmentBytes: 400})
	for i := range 40 {
		appendLeader(t, l, int32(1+i/10), fmt.Sprintf("r%d", i)) // épocas 1–4, diez registros cada una
	}
	if len(segmentFiles(t, dir)) < 4 {
		t.Fatal("se esperaban varios segmentos")
	}
	if err := l.TruncateTo(context.Background(), 15); err != nil {
		t.Fatal(err)
	}
	checkEpochs(t, l, EpochStart{1, 0}, EpochStart{2, 10})
}

func TestOpen_RebuildsTheEpochsFromTheSegments(t *testing.T) {
	dir := t.TempDir()
	l := openLogWith(t, Options{Dir: dir, SegmentBytes: 400})
	appendLeader(t, l, -1, "sin época") // como los lotes escritos antes de que hubiera épocas
	for i := range 60 {
		appendLeader(t, l, int32(1+i/7)*2, fmt.Sprintf("r%d", i)) // cambios de época dentro y entre segmentos
	}
	if err := l.TruncateTo(context.Background(), 50); err != nil {
		t.Fatal(err)
	}
	appendLeader(t, l, 99, "último")
	want := l.epochs.snapshot()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openLogWith(t, Options{Dir: dir, SegmentBytes: 400})
	checkEpochs(t, reopened, want...)
	if e, end := reopened.EndOffsetForEpoch(99); e != 99 || end != 51 {
		t.Fatalf("tras reabrir: (%d, %d)", e, end)
	}
}

func TestOpen_GarbageAtTheEnd_TheCutBatchLeavesNoEpoch(t *testing.T) {
	dir := t.TempDir()
	l := openLogWith(t, Options{Dir: dir})
	appendLeader(t, l, 1, "a")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	// Un lote de la época 2 a medio escribir: la recuperación lo trunca y la
	// época 2 no debe aparecer.
	b := batchOf(t, "b")
	record.SetBaseOffset(b, 1)
	record.SetLeaderEpoch(b, 2)
	half := b[:len(b)-3]
	appendToFile(t, filepath.Join(dir, segmentFileName(0)), half)
	reopened := openLogWith(t, Options{Dir: dir})
	checkEpochs(t, reopened, EpochStart{1, 0})
}

// Una seguidora que vuelve tras una caída no sabe cuánto de lo suyo está
// confirmado: el HW que guardó puede ser antiguo. Truncar a ese HW borraría
// registros confirmados que la líder también tiene; preguntar a la líder
// dónde termina la última época de la seguidora solo quita lo que la líder
// no tiene.
func TestEndOffsetForEpoch_FollowerAfterCrash_KeepsCommittedAndDropsDivergent(t *testing.T) {
	ctx := context.Background()
	// La seguidora fue líder en la época 1 y escribió 0–4; el registro 4 no
	// llegó a copiarse. Su HW guardado se quedó en 2.
	follower := openLog(t)
	for _, v := range []string{"a", "b", "c", "d", "y"} {
		appendLeader(t, follower, 1, v)
	}
	if err := follower.SetHighWatermark(2); err != nil {
		t.Fatal(err)
	}
	// La líder nueva copió 0–3, que quedaron confirmados, y escribió en la
	// época 2 desde el 4.
	leader := openLog(t)
	for _, v := range []string{"a", "b", "c", "d"} {
		appendLeader(t, leader, 1, v)
	}
	appendLeader(t, leader, 2, "x")
	if err := leader.SetHighWatermark(5); err != nil {
		t.Fatal(err)
	}

	_, end := leader.EndOffsetForEpoch(follower.LatestEpoch())
	if end != 4 {
		t.Fatalf("la época 1 termina en %d en la líder; se esperaba 4", end)
	}
	if err := follower.TruncateTo(ctx, min(end, follower.LogEndOffset())); err != nil {
		t.Fatal(err)
	}
	got := readAll(t, follower, ReadUncommitted)
	if len(got) != 4 || got[3].value != "d" {
		t.Fatalf("la seguidora conserva %+v; se esperaban los cuatro confirmados", got)
	}
	// Truncar al HW guardado habría perdido c y d, que estaban confirmados.
	if follower.HighWatermark() >= 4 {
		t.Fatal("la prueba necesita un HW guardado antiguo")
	}
}

// Las lecturas de la caché no esperan al escritor ni ven un estado a medias:
// mientras una líder escribe diez registros por época, cada respuesta
// atribuye a la época devuelta solo offsets que le pertenecen.
func TestEndOffsetForEpoch_ConcurrentWithWrites_NeverPastTheEpoch(t *testing.T) {
	l := openLog(t)
	const epochs, perEpoch = 50, 10
	var wg sync.WaitGroup
	done := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ask := int32(0); ; ask = (ask + 1) % (epochs + 2) {
				select {
				case <-done:
					return
				default:
				}
				e, end := l.EndOffsetForEpoch(ask)
				if e == -1 {
					continue // aún no hay lotes
				}
				if lo, hi := int64(e)*perEpoch, int64(e+1)*perEpoch; end < lo || end > hi {
					t.Errorf("época %d pedida: (%d, %d) fuera de [%d, %d]", ask, e, end, lo, hi)
					return
				}
			}
		}()
	}
	for e := range int32(epochs) {
		for i := range perEpoch {
			appendLeader(t, l, e, fmt.Sprintf("%d-%d", e, i))
		}
	}
	close(done)
	wg.Wait()
}
