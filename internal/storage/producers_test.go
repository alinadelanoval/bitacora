package storage

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"

	"github.com/alinadelanoval/bitacora/internal/record"
)

// idBatch es un lote de n registros del productor id con la secuencia seq.
func idBatch(t testing.TB, id int64, epoch int16, seq int32, n int) []byte {
	t.Helper()
	recs := make([]record.Record, n)
	for i := range recs {
		recs[i] = record.Record{TimestampMs: 1000, Value: []byte("v")}
	}
	b, err := record.Encode(recs, record.Producer{ID: id, Epoch: epoch, BaseSequence: seq})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func appendID(l *PartitionLog, id int64, epoch int16, seq int32, n int, t testing.TB) (int64, error) {
	return l.AppendAsLeader(context.Background(), idBatch(t, id, epoch, seq, n), 1)
}

func mustAppendID(t *testing.T, l *PartitionLog, id int64, seq int32, n int) int64 {
	t.Helper()
	base, err := appendID(l, id, 0, seq, n, t)
	if err != nil {
		t.Fatalf("lote %d/%d: %v", id, seq, err)
	}
	return base
}

func TestAppendAsLeader_RetriedBatch_DuplicateWithOriginalOffsetAndNotWritten(t *testing.T) {
	l := openLog(t)
	appendLeader(t, l, 1, "sin identidad")
	first := mustAppendID(t, l, 7, 0, 3) // secuencias 0–2, offsets 1–3
	second := mustAppendID(t, l, 7, 3, 2)
	leo := l.LogEndOffset()

	for _, c := range []struct {
		name string
		seq  int32
		n    int
		want int64
	}{{"el último", 3, 2, second}, {"uno anterior", 0, 3, first}} {
		base, err := appendID(l, 7, 0, c.seq, c.n, t)
		if !errors.Is(err, ErrDuplicateSequence) || base != c.want {
			t.Errorf("reintento de %s: %d, %v; se esperaba %d con ErrDuplicateSequence", c.name, base, err, c.want)
		}
	}
	if l.LogEndOffset() != leo {
		t.Fatalf("el LEO pasó de %d a %d: se escribió un reintento", leo, l.LogEndOffset())
	}
	if got := len(readAll(t, l, ReadUncommitted)); got != 6 {
		t.Fatalf("%d registros; se esperaban 6", got)
	}
}

func TestAppendAsLeader_GapOverlapOrOldEpoch_OutOfOrderWithoutWriting(t *testing.T) {
	l := openLog(t)
	mustAppendID(t, l, 7, 0, 3)
	cases := []struct {
		name  string
		epoch int16
		seq   int32
		n     int
	}{
		{"hueco", 0, 4, 1},
		{"solapa al anterior", 0, 2, 2},
		{"mismo inicio, otra longitud", 0, 0, 2},
	}
	for _, c := range cases {
		if _, err := appendID(l, 7, c.epoch, c.seq, c.n, t); !errors.Is(err, ErrOutOfOrderSequence) {
			t.Errorf("%s: %v; se esperaba ErrOutOfOrderSequence", c.name, err)
		}
	}
	mustAppendID(t, l, 8, 0, 1)
	if _, err := appendID(l, 8, 1, 0, 1, t); err != nil { // época nueva: empieza de cero
		t.Fatalf("época posterior: %v", err)
	}
	if _, err := appendID(l, 8, 0, 1, 1, t); !errors.Is(err, ErrOutOfOrderSequence) {
		t.Errorf("época anterior: %v; se esperaba ErrOutOfOrderSequence", err)
	}
	if l.LogEndOffset() != 5 {
		t.Fatalf("LEO %d; se esperaba 5: se escribió un lote rechazado", l.LogEndOffset())
	}
}

func TestAppendAsLeader_NewProducer_StartsAtAnySequence(t *testing.T) {
	l := openLog(t)
	mustAppendID(t, l, 9, 41, 2)
	mustAppendID(t, l, 9, 43, 1)
	if _, err := appendID(l, 9, 0, 41, 2, t); !errors.Is(err, ErrDuplicateSequence) {
		t.Fatalf("reintento: %v", err)
	}
}

func TestAppendAsLeader_NegativeEpochOrSequenceWithIdentity_Invalid(t *testing.T) {
	l := openLog(t)
	for _, p := range []record.Producer{{ID: 3, Epoch: -2, BaseSequence: 0}, {ID: 3, Epoch: 0, BaseSequence: -5}} {
		b, err := record.Encode([]record.Record{{TimestampMs: 1, Value: []byte("x")}}, p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.AppendAsLeader(context.Background(), b, 1); !errors.Is(err, record.ErrInvalid) {
			t.Errorf("%+v: %v; se esperaba record.ErrInvalid", p, err)
		}
	}
	if l.LogEndOffset() != 0 {
		t.Fatalf("se escribió un lote inválido")
	}
}

func TestAppendAsLeader_OnlyTheLastFiveBatchesAreRemembered(t *testing.T) {
	l := openLog(t)
	for seq := int32(0); seq < ProducerWindow+1; seq++ {
		mustAppendID(t, l, 7, seq, 1)
	}
	if _, err := appendID(l, 7, 0, 1, 1, t); !errors.Is(err, ErrDuplicateSequence) {
		t.Errorf("el quinto más reciente: %v; se esperaba ErrDuplicateSequence", err)
	}
	if _, err := appendID(l, 7, 0, 0, 1, t); !errors.Is(err, ErrOutOfOrderSequence) {
		t.Errorf("el sexto más reciente: %v; se esperaba ErrOutOfOrderSequence", err)
	}
}

func TestAppendAsLeader_SequenceWrapsAfterMaxInt32(t *testing.T) {
	l := openLog(t)
	mustAppendID(t, l, 7, math.MaxInt32-1, 3) // MaxInt32-1, MaxInt32, 0
	mustAppendID(t, l, 7, 1, 1)
	if _, err := appendID(l, 7, 0, math.MaxInt32-1, 3, t); !errors.Is(err, ErrDuplicateSequence) {
		t.Errorf("reintento del lote que da la vuelta: %v", err)
	}
}

// El mismo reintento enviado a la vez desde muchas goroutines se escribe una
// sola vez: la comprobación y la escritura son una sola operación del
// escritor.
func TestAppendAsLeader_ConcurrentRetriesOfOneBatch_WrittenOnce(t *testing.T) {
	l := openLog(t)
	batch := idBatch(t, 7, 0, 0, 2)
	var wg sync.WaitGroup
	results := make([]error, 32)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, results[i] = l.AppendAsLeader(context.Background(), batch, 1)
		}()
	}
	wg.Wait()
	written := 0
	for _, err := range results {
		switch {
		case err == nil:
			written++
		case !errors.Is(err, ErrDuplicateSequence):
			t.Fatalf("resultado inesperado: %v", err)
		}
	}
	if written != 1 || l.LogEndOffset() != 2 {
		t.Fatalf("%d escrituras y LEO %d; se esperaba una y 2", written, l.LogEndOffset())
	}
}

// Una seguidora anota los lotes que copia: si pasa a líder, reconoce el
// reintento de un lote que escribió la líder anterior.
func TestAppendAsFollower_CopiedBatches_RecognisedAfterBecomingLeader(t *testing.T) {
	leader, follower := openLog(t), openLog(t)
	base := mustAppendID(t, leader, 7, 0, 2)
	mustAppendID(t, leader, 7, 2, 1)
	if err := follower.AppendAsFollower(context.Background(), mustRead(t, leader, 0, 1<<20, ReadUncommitted)); err != nil {
		t.Fatal(err)
	}
	got, err := follower.AppendAsLeader(context.Background(), idBatch(t, 7, 0, 0, 2), 2)
	if !errors.Is(err, ErrDuplicateSequence) || got != base {
		t.Fatalf("reintento en la nueva líder: %d, %v; se esperaba %d con ErrDuplicateSequence", got, err, base)
	}
	if _, err := follower.AppendAsLeader(context.Background(), idBatch(t, 7, 0, 3, 1), 2); err != nil {
		t.Fatalf("lote siguiente en la nueva líder: %v", err)
	}
}

// Open reconstruye la tabla con la lectura de cabeceras de la recuperación,
// también de los segmentos inactivos.
func TestOpen_AfterClose_RecognisesRetriesFromEverySegment(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(Options{Dir: dir, SegmentBytes: 200})
	if err != nil {
		t.Fatal(err)
	}
	var bases []int64
	for seq := int32(0); seq < 4; seq++ {
		base, err := appendID(l, 7, 0, seq*2, 2, t)
		if err != nil {
			t.Fatal(err)
		}
		bases = append(bases, base)
	}
	if n := len(*l.segments.Load()); n < 2 {
		t.Fatalf("%d segmentos; la prueba necesita varios", n)
	}
	l.Close()
	l, err = Open(Options{Dir: dir, SegmentBytes: 200})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for i, want := range bases {
		got, err := appendID(l, 7, 0, int32(i)*2, 2, t)
		if !errors.Is(err, ErrDuplicateSequence) || got != want {
			t.Errorf("reintento del lote %d tras reabrir: %d, %v; se esperaba %d", i, got, err, want)
		}
	}
	if _, err := appendID(l, 7, 0, 9, 1, t); !errors.Is(err, ErrOutOfOrderSequence) {
		t.Errorf("hueco tras reabrir: %v", err)
	}
}

// Al truncar, la tabla olvida los lotes borrados: el reintento de un lote que
// la seguidora tuvo que borrar se escribe otra vez.
func TestTruncateTo_ForgetsTruncatedBatches(t *testing.T) {
	l := openLog(t)
	mustAppendID(t, l, 7, 0, 1)
	cut := mustAppendID(t, l, 7, 1, 1)
	mustAppendID(t, l, 8, 0, 1)
	if err := l.TruncateTo(context.Background(), cut); err != nil {
		t.Fatal(err)
	}
	if base, err := appendID(l, 7, 0, 1, 1, t); err != nil || base != cut {
		t.Fatalf("lote borrado al truncar: %d, %v; se esperaba escribirlo en %d", base, err, cut)
	}
	if _, ok := l.producers.get(8); ok {
		t.Errorf("el productor 8 solo tenía lotes borrados y sigue en la tabla")
	}
	if _, err := appendID(l, 8, 0, 5, 1, t); err != nil {
		t.Errorf("el productor 8, olvidado, debe poder empezar en cualquier secuencia: %v", err)
	}
}

// Stats cuenta los lotes escritos, de líder y de seguidora, y los reintentos
// descartados; un lote rechazado no cuenta.
func TestStats_BatchesWrittenAndDuplicatesDropped(t *testing.T) {
	leader, follower := openLog(t), openLog(t)
	mustAppendID(t, leader, 7, 0, 2)
	appendLeader(t, leader, 1, "sin identidad")
	appendID(leader, 7, 0, 0, 2, t)                                         // reintento
	appendID(leader, 7, 0, 9, 1, t)                                         // hueco
	leader.AppendAsLeader(context.Background(), []byte("no es un lote"), 1) // inválido
	if got := leader.Stats(); got.BatchesWritten != 2 || got.DuplicatesDropped != 1 {
		t.Fatalf("líder: %+v; se esperaban 2 lotes y 1 duplicado", got)
	}
	if err := follower.AppendAsFollower(context.Background(), mustRead(t, leader, 0, 1<<20, ReadUncommitted)); err != nil {
		t.Fatal(err)
	}
	if got := follower.Stats(); got.BatchesWritten != 2 || got.DuplicatesDropped != 0 {
		t.Fatalf("seguidora: %+v; se esperaban los 2 lotes copiados", got)
	}
}
