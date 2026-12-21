package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/record"
)

func openLog(t *testing.T) *PartitionLog {
	t.Helper()
	l, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func batchOf(t testing.TB, values ...string) []byte {
	t.Helper()
	recs := make([]record.Record, len(values))
	for i, v := range values {
		recs[i] = record.Record{TimestampMs: 1000, Value: []byte(v)}
	}
	b, err := record.Encode(recs, record.NoProducer)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// decoded son los registros de una respuesta de Read, con su offset.
type decoded struct {
	offset int64
	value  string
	epoch  int32
	base   int64
}

func decodeAll(t testing.TB, data []byte) []decoded {
	t.Helper()
	parts, err := record.Split(data)
	if err != nil {
		t.Fatalf("Split: %v", err)
	}
	var out []decoded
	for _, p := range parts {
		h, recs, err := record.Decode(p)
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		for _, r := range recs {
			out = append(out, decoded{r.Offset, string(r.Value), h.PartitionLeaderEpoch, h.BaseOffset})
		}
	}
	return out
}

func readAll(t testing.TB, l *PartitionLog, iso Isolation) []decoded {
	t.Helper()
	res, err := l.Read(context.Background(), 0, 1<<30, iso)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	return decodeAll(t, res.Batches)
}

func appendLeader(t testing.TB, l *PartitionLog, epoch int32, values ...string) int64 {
	t.Helper()
	base, err := l.AppendAsLeader(context.Background(), batchOf(t, values...), epoch)
	if err != nil {
		t.Fatalf("AppendAsLeader: %v", err)
	}
	return base
}

func TestOpen_EmptyDir_CreatesFirstSegmentWithTwentyDigitName(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if _, err := os.Stat(filepath.Join(dir, "00000000000000000000.log")); err != nil {
		t.Fatalf("segmento inicial: %v", err)
	}
	if l.LogStartOffset() != 0 || l.LogEndOffset() != 0 || l.HighWatermark() != 0 {
		t.Fatalf("posiciones iniciales: %d %d %d", l.LogStartOffset(), l.HighWatermark(), l.LogEndOffset())
	}
}

func TestOpen_AfterClose_KeepsRecordsHighWatermarkAndNextOffset(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	appendLeader(t, l, 1, "a", "b")
	appendLeader(t, l, 1, "c")
	if err := l.SetHighWatermark(2); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l, err = Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("reabrir: %v", err)
	}
	defer l.Close()
	if l.LogEndOffset() != 3 || l.HighWatermark() != 2 || l.opened.truncated != 0 {
		t.Fatalf("tras reabrir: LEO %d, HW %d, truncados %d", l.LogEndOffset(), l.HighWatermark(), l.opened.truncated)
	}
	if base := appendLeader(t, l, 2, "d"); base != 3 {
		t.Fatalf("la siguiente escritura empieza en %d", base)
	}
	got := readAll(t, l, ReadUncommitted)
	if len(got) != 4 || got[2].value != "c" || got[3].value != "d" {
		t.Fatalf("contenido: %+v", got)
	}
}

func TestAppendAsLeader_SeveralBatches_ContiguousOffsetsFromZero(t *testing.T) {
	l := openLog(t)
	bases := []int64{appendLeader(t, l, 3, "a", "b"), appendLeader(t, l, 3, "c"), appendLeader(t, l, 4, "d", "e", "f")}
	if bases[0] != 0 || bases[1] != 2 || bases[2] != 3 || l.LogEndOffset() != 6 {
		t.Fatalf("offsets base %v, LEO %d", bases, l.LogEndOffset())
	}
	got := readAll(t, l, ReadUncommitted)
	for i, r := range got {
		if r.offset != int64(i) || r.value != string(rune('a'+i)) {
			t.Fatalf("registro %d: %+v", i, r)
		}
	}
	if got[0].epoch != 3 || got[5].epoch != 4 {
		t.Fatalf("épocas escritas: %+v", got)
	}
}

func TestAppendAsLeader_CallerBuffer_NotModified(t *testing.T) {
	l := openLog(t)
	appendLeader(t, l, 1, "x")
	b := batchOf(t, "y")
	before := append([]byte(nil), b...)
	if _, err := l.AppendAsLeader(context.Background(), b, 7); err != nil {
		t.Fatal(err)
	}
	if string(b) != string(before) {
		t.Fatal("AppendAsLeader cambió el búfer del productor")
	}
}

func TestAppendAsLeader_CorruptOrInvalidBatch_RejectedWithoutWriting(t *testing.T) {
	l := openLog(t)
	appendLeader(t, l, 1, "a")
	corrupt := batchOf(t, "b")
	corrupt[len(corrupt)-1] ^= 0xff
	if _, err := l.AppendAsLeader(context.Background(), corrupt, 1); !errors.Is(err, record.ErrCorrupt) {
		t.Fatalf("lote con el CRC roto: %v", err)
	}
	if _, err := l.AppendAsLeader(context.Background(), []byte("corto"), 1); !errors.Is(err, record.ErrCorrupt) {
		t.Fatalf("lote truncado: %v", err)
	}
	if l.LogEndOffset() != 1 || len(readAll(t, l, ReadUncommitted)) != 1 {
		t.Fatalf("se escribió algo: LEO %d", l.LogEndOffset())
	}
}

func TestAppendAsLeader_CanceledContext_ReturnsErrorAndWritesNothing(t *testing.T) {
	l := openLog(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := l.AppendAsLeader(ctx, batchOf(t, "a"), 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("AppendAsLeader con el contexto cancelado = %v", err)
	}
	if l.LogEndOffset() != 0 {
		t.Fatalf("LEO %d", l.LogEndOffset())
	}
}

func TestRead_DamagedByteOnDisk_ReturnsErrCorrupt(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	appendLeader(t, l, 1, "a", "b")
	f, err := os.OpenFile(filepath.Join(dir, segmentFileName(0)), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xff}, record.HeaderSize+4); err != nil { // dentro del primer registro
		t.Fatal(err)
	}
	f.Close()
	if _, err := l.Read(context.Background(), 0, 1<<20, ReadUncommitted); !errors.Is(err, record.ErrCorrupt) {
		t.Fatalf("Read de un lote dañado = %v", err)
	}
}

func TestRead_Offsets_FollowContractRanges(t *testing.T) {
	l := openLog(t)
	appendLeader(t, l, 1, "a", "b", "c") // 0–2
	appendLeader(t, l, 1, "d")           // 3
	appendLeader(t, l, 1, "e", "f")      // 4–5
	ctx := context.Background()

	if _, err := l.Read(ctx, -1, 100, ReadUncommitted); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("offset -1: %v", err)
	}
	if _, err := l.Read(ctx, 7, 100, ReadUncommitted); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("offset más allá del LEO: %v", err)
	}
	res, err := l.Read(ctx, 6, 100, ReadUncommitted)
	if err != nil || len(res.Batches) != 0 || res.LogEndOffset != 6 {
		t.Fatalf("offset igual al LEO: %v, %d bytes, %+v", err, len(res.Batches), res)
	}
	// Un offset dentro de un lote devuelve el lote entero, con registros anteriores.
	got := decodeAll(t, mustRead(t, l, 1, 1<<20, ReadUncommitted))
	if got[0].offset != 0 || len(got) != 6 {
		t.Fatalf("lectura desde el offset 1: %+v", got)
	}
	// maxBytes menor que un lote: se devuelve igualmente un lote completo.
	got = decodeAll(t, mustRead(t, l, 3, 1, ReadUncommitted))
	if len(got) != 1 || got[0].offset != 3 {
		t.Fatalf("maxBytes = 1: %+v", got)
	}
}

func mustRead(t *testing.T, l *PartitionLog, offset int64, maxBytes int, iso Isolation) []byte {
	t.Helper()
	res, err := l.Read(context.Background(), offset, maxBytes, iso)
	if err != nil {
		t.Fatalf("Read(%d): %v", offset, err)
	}
	return res.Batches
}

func TestRead_ReadCommitted_StopsAtHighWatermark(t *testing.T) {
	l := openLog(t)
	appendLeader(t, l, 1, "a", "b")
	appendLeader(t, l, 1, "c")
	if got := readAll(t, l, ReadCommitted); len(got) != 0 {
		t.Fatalf("con el HW en 0 se leen %d registros", len(got))
	}
	if err := l.SetHighWatermark(2); err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, l, ReadCommitted); len(got) != 2 {
		t.Fatalf("con el HW en 2 se leen %d registros", len(got))
	}
	if got := readAll(t, l, ReadUncommitted); len(got) != 3 {
		t.Fatalf("hasta el LEO se leen %d registros", len(got))
	}
}

func TestSetHighWatermark_NeverGoesBackNorPastLEO(t *testing.T) {
	l := openLog(t)
	appendLeader(t, l, 1, "a", "b", "c")
	if err := l.SetHighWatermark(2); err != nil || l.HighWatermark() != 2 {
		t.Fatalf("SetHighWatermark(2): %v, HW %d", err, l.HighWatermark())
	}
	if err := l.SetHighWatermark(1); err != nil || l.HighWatermark() != 2 {
		t.Fatalf("un HW menor no debe retroceder: %v, HW %d", err, l.HighWatermark())
	}
	if err := l.SetHighWatermark(4); !errors.Is(err, ErrOffsetOutOfRange) || l.HighWatermark() != 2 {
		t.Fatalf("HW más allá del LEO: %v, HW %d", err, l.HighWatermark())
	}
}

func TestAppendAsFollower_LeaderBatches_KeepOffsetsAndEpoch(t *testing.T) {
	leader, follower := openLog(t), openLog(t)
	appendLeader(t, leader, 5, "a", "b")
	appendLeader(t, leader, 6, "c")
	batches := mustRead(t, leader, 0, 1<<20, ReadUncommitted)
	if err := follower.AppendAsFollower(context.Background(), batches); err != nil {
		t.Fatalf("AppendAsFollower: %v", err)
	}
	got := readAll(t, follower, ReadUncommitted)
	if follower.LogEndOffset() != 3 || got[2].offset != 2 || got[2].epoch != 6 {
		t.Fatalf("seguidora: LEO %d, %+v", follower.LogEndOffset(), got)
	}
}

func TestAppendAsFollower_NonContiguousOrCorrupt_RejectedWithoutWriting(t *testing.T) {
	leader, follower := openLog(t), openLog(t)
	appendLeader(t, leader, 1, "a")
	appendLeader(t, leader, 1, "b")
	second := mustRead(t, leader, 1, 1, ReadUncommitted) // empieza en 1: la seguidora está vacía
	if err := follower.AppendAsFollower(context.Background(), second); !errors.Is(err, ErrNonContiguous) {
		t.Fatalf("lote no contiguo: %v", err)
	}
	all := mustRead(t, leader, 0, 1<<20, ReadUncommitted)
	all[len(all)-1] ^= 0xff
	if err := follower.AppendAsFollower(context.Background(), all); !errors.Is(err, record.ErrCorrupt) {
		t.Fatalf("lote corrupto: %v", err)
	}
	if follower.LogEndOffset() != 0 {
		t.Fatalf("se escribió algo: LEO %d", follower.LogEndOffset())
	}
}

func TestTruncateTo_AboveHighWatermark_DropsWholeBatchesFromOffset(t *testing.T) {
	l := openLog(t)
	appendLeader(t, l, 1, "a")      // 0
	appendLeader(t, l, 1, "b", "c") // 1–2
	appendLeader(t, l, 1, "d")      // 3
	if err := l.SetHighWatermark(1); err != nil {
		t.Fatal(err)
	}
	if err := l.TruncateTo(context.Background(), 2); err != nil { // cae dentro del lote 1–2
		t.Fatalf("TruncateTo: %v", err)
	}
	if l.LogEndOffset() != 1 || len(readAll(t, l, ReadUncommitted)) != 1 {
		t.Fatalf("tras truncar: LEO %d", l.LogEndOffset())
	}
	if base := appendLeader(t, l, 2, "e"); base != 1 {
		t.Fatalf("la siguiente escritura empieza en %d", base)
	}
}

func TestTruncateTo_BelowHighWatermark_Rejected(t *testing.T) {
	l := openLog(t)
	appendLeader(t, l, 1, "a", "b")
	if err := l.SetHighWatermark(2); err != nil {
		t.Fatal(err)
	}
	if err := l.TruncateTo(context.Background(), 1); !errors.Is(err, ErrBelowHighWatermark) {
		t.Fatalf("truncar lo confirmado: %v", err)
	}
	if l.LogEndOffset() != 2 {
		t.Fatalf("LEO %d", l.LogEndOffset())
	}
}

func TestClose_ThenAppendOrRead_ReturnsErrClosed(t *testing.T) {
	l := openLog(t)
	appendLeader(t, l, 1, "a")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close dos veces: %v", err)
	}
	if _, err := l.AppendAsLeader(context.Background(), batchOf(t, "b"), 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("AppendAsLeader tras Close: %v", err)
	}
	if _, err := l.Read(context.Background(), 0, 100, ReadUncommitted); !errors.Is(err, ErrClosed) {
		t.Fatalf("Read tras Close: %v", err)
	}
}

// Varios productores y lectores a la vez: el escritor único da a cada lote
// un rango de offsets propio y contiguo, y los lectores nunca ven un lote a
// medio escribir (lo comprueba además el detector de carreras).
func TestAppendAsLeader_ConcurrentWritersAndReaders_UniqueContiguousOffsets(t *testing.T) {
	l := openLog(t)
	const writers, perWriter = 8, 200
	ctx := context.Background()
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 3 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := l.Read(ctx, 0, 1<<20, ReadUncommitted); err != nil {
					t.Errorf("Read concurrente: %v", err)
					return
				}
			}
		}()
	}
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				v := fmt.Sprintf("w%d-%d", w, i)
				if _, err := l.AppendAsLeader(ctx, batchOf(t, v+"a", v+"b"), 1); err != nil {
					t.Errorf("AppendAsLeader: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	readers.Wait()

	got := readAll(t, l, ReadUncommitted)
	if len(got) != writers*perWriter*2 || l.LogEndOffset() != int64(len(got)) {
		t.Fatalf("%d registros, LEO %d", len(got), l.LogEndOffset())
	}
	seen := map[string]bool{}
	for i, r := range got {
		if r.offset != int64(i) || seen[r.value] {
			t.Fatalf("registro %d: %+v (repetido: %v)", i, r, seen[r.value])
		}
		seen[r.value] = true
	}
}

// Criterio del issue: escribir y releer 1 000 000 de registros sin pérdidas
// ni cambios.
func TestPartitionLog_MillionRecords_ReadBackUnchanged(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba larga")
	}
	l := openLog(t)
	const batches, perBatch = 1000, 1000
	ctx := context.Background()
	recs := make([]record.Record, perBatch)
	for b := range batches {
		for i := range recs {
			n := b*perBatch + i
			v := make([]byte, 8)
			binary.BigEndian.PutUint64(v, uint64(n))
			recs[i] = record.Record{TimestampMs: int64(n), Value: v}
		}
		data, err := record.Encode(recs, record.NoProducer)
		if err != nil {
			t.Fatal(err)
		}
		if base, err := l.AppendAsLeader(ctx, data, 1); err != nil || base != int64(b*perBatch) {
			t.Fatalf("lote %d: base %d, %v", b, base, err)
		}
	}
	if l.LogEndOffset() != batches*perBatch {
		t.Fatalf("LEO %d", l.LogEndOffset())
	}
	next := int64(0)
	for next < l.LogEndOffset() {
		res, err := l.Read(ctx, next, 1<<20, ReadUncommitted)
		if err != nil {
			t.Fatalf("Read(%d): %v", next, err)
		}
		parts, err := record.Split(res.Batches)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range parts {
			_, rs, err := record.Decode(p)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range rs {
				if r.Offset < next {
					continue
				}
				if r.Offset != next || binary.BigEndian.Uint64(r.Value) != uint64(next) || r.TimestampMs != next {
					t.Fatalf("offset %d: registro %+v", next, r)
				}
				next++
			}
		}
	}
}

// closedWithin dice si ch se cierra antes de d.
func closedWithin(ch <-chan struct{}, d time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(d):
		return false
	}
}

func TestHighWatermarkAdvanced_ClosedOnlyWhenTheHighWatermarkMoves(t *testing.T) {
	l := openLogWith(t, Options{})
	appendLeader(t, l, 1, "a", "b", "c")
	ch := l.HighWatermarkAdvanced()
	if closedWithin(ch, 20*time.Millisecond) {
		t.Fatal("el canal se cerró sin que avanzara el HW")
	}
	appendLeader(t, l, 1, "d") // escribir mueve el LEO, no el HW
	l.SetHighWatermark(0)      // un valor que no avanza
	if closedWithin(ch, 20*time.Millisecond) {
		t.Fatal("el canal se cerró por una escritura o por un HW que no avanza")
	}
	if err := l.SetHighWatermark(2); err != nil {
		t.Fatal(err)
	}
	if !closedWithin(ch, time.Second) {
		t.Fatal("el canal no se cerró al avanzar el HW")
	}
	next := l.HighWatermarkAdvanced()
	if closedWithin(next, 20*time.Millisecond) {
		t.Fatal("el canal siguiente ya estaba cerrado")
	}
	if err := l.SetHighWatermark(4); err != nil || !closedWithin(next, time.Second) {
		t.Fatalf("segundo avance: %v", err)
	}
}

func TestHighWatermarkAdvanced_Close_WakesWaitersAndStaysClosed(t *testing.T) {
	l, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	ch := l.HighWatermarkAdvanced()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if !closedWithin(ch, time.Second) || !closedWithin(l.HighWatermarkAdvanced(), time.Second) {
		t.Fatal("tras Close, el canal debe estar cerrado")
	}
}

// Muchos que esperan y muchos que avanzan a la vez el HW: nadie se queda
// esperando un avance que ya ocurrió y ningún canal se cierra dos veces
// (eso sería un pánico). Con -race.
func TestHighWatermarkAdvanced_ConcurrentAdvancesAndWaiters_NoLostWakeups(t *testing.T) {
	l := openLogWith(t, Options{})
	const n = 2000
	for i := range n {
		appendLeader(t, l, 1, fmt.Sprint(i))
	}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for target := int64(w + 1); target <= n; target += 97 {
				for {
					ch := l.HighWatermarkAdvanced()
					if l.HighWatermark() >= target {
						break
					}
					if !closedWithin(ch, 5*time.Second) {
						t.Errorf("esperando HW ≥ %d: el aviso no llegó (HW %d)", target, l.HighWatermark())
						return
					}
				}
			}
		}()
	}
	for s := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for hw := int64(s + 1); hw <= n; hw += 4 {
				if err := l.SetHighWatermark(hw); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if l.HighWatermark() != n {
		t.Fatalf("HW %d", l.HighWatermark())
	}
}

// Sin cerrar el log (una caída), el archivo tiene el high watermark guardado
// en la última vuelta.
func TestHighWatermarkCheckpoint_WhileOpen_SavedPeriodically(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(Options{Dir: dir, HWCheckpointInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	appendLeader(t, l, 1, "a", "b", "c")
	if err := l.SetHighWatermark(2); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		hw, err := readHighWatermark(dir)
		if err != nil {
			t.Fatal(err)
		}
		if hw == 2 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("hw-checkpoint contiene %d; se esperaba 2", hw)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
