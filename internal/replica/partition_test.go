package replica

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

func openLeader(t *testing.T, epoch int32) *Partition {
	t.Helper()
	l, err := storage.Open(storage.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return NewLeader(l, epoch)
}

func batch(t *testing.T, values ...string) []byte {
	t.Helper()
	recs := make([]record.Record, len(values))
	for i, v := range values {
		recs[i] = record.Record{TimestampMs: 1, Value: []byte(v)}
	}
	b, err := record.Encode(recs, record.NoProducer)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestAppend_SingleReplica_HighWatermarkReachesTheEndOfTheBatch(t *testing.T) {
	p := openLeader(t, 7)
	for i, want := range []int64{0, 3, 5} { // lotes de 3, 2 y 1 registros
		values := []string{"a", "b", "c"}[:3-min(i, 2)]
		base, err := p.Append(context.Background(), batch(t, values...))
		if err != nil || base != want {
			t.Fatalf("lote %d: base %d err %v; se esperaba %d", i, base, err, want)
		}
		if hw, leo := p.Log().HighWatermark(), p.Log().LogEndOffset(); hw != leo {
			t.Fatalf("lote %d: HW %d y LEO %d; sin seguidoras deben coincidir", i, hw, leo)
		}
	}
	// La época de líder queda en cada lote escrito.
	res, err := p.Log().Read(context.Background(), 0, 1<<20, storage.ReadCommitted)
	if err != nil {
		t.Fatal(err)
	}
	batches, _ := record.Split(res.Batches)
	for _, b := range batches {
		if h, _ := record.ParseHeader(b); h.PartitionLeaderEpoch != 7 {
			t.Fatalf("lote %d con época %d; se esperaba 7", h.BaseOffset, h.PartitionLeaderEpoch)
		}
	}
}

func TestAppend_InvalidBatch_WritesNothingAndKeepsTheHighWatermark(t *testing.T) {
	p := openLeader(t, 1)
	if _, err := p.Append(context.Background(), batch(t, "a")); err != nil {
		t.Fatal(err)
	}
	damaged := batch(t, "x")
	damaged[len(damaged)-1] ^= 0xFF
	partial, _ := record.Encode([]record.Record{{TimestampMs: 1, Value: []byte("x")}},
		record.Producer{ID: 7, Epoch: -1, BaseSequence: -1})
	for name, c := range map[string]struct {
		b    []byte
		want error
	}{
		"CRC incorrecto":                 {damaged, record.ErrCorrupt},
		"lote cortado":                   {batch(t, "x")[:20], record.ErrCorrupt},
		"identidad de productor parcial": {partial, record.ErrInvalid},
	} {
		if _, err := p.Append(context.Background(), c.b); !errors.Is(err, c.want) {
			t.Errorf("%s: %v; se esperaba %v", name, err, c.want)
		}
	}
	if leo, hw := p.Log().LogEndOffset(), p.Log().HighWatermark(); leo != 1 || hw != 1 {
		t.Fatalf("LEO %d HW %d tras lotes rechazados; se esperaba 1 y 1", leo, hw)
	}
}

// Muchos productores a la vez: cada uno recibe un offset distinto, los
// offsets cubren el log sin huecos y el HW acaba en el LEO aunque las
// confirmaciones lleguen en otro orden que las escrituras.
func TestAppend_ConcurrentProducers_DistinctOffsetsAndHighWatermarkAtEnd(t *testing.T) {
	p := openLeader(t, 1)
	const producers, each = 8, 200
	var mu sync.Mutex
	seen := map[int64]bool{}
	var wg sync.WaitGroup
	for w := range producers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				base, err := p.Append(context.Background(), batch(t, fmt.Sprintf("%d-%d", w, i), "otro"))
				if err != nil {
					t.Error(err)
					return
				}
				if hw := p.Log().HighWatermark(); hw < base+2 {
					t.Errorf("respondió con el lote %d sin confirmar (HW %d)", base, hw)
				}
				mu.Lock()
				if seen[base] {
					t.Errorf("offset %d repetido", base)
				}
				seen[base] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if n := int64(producers * each * 2); p.Log().LogEndOffset() != n || p.Log().HighWatermark() != n {
		t.Fatalf("LEO %d HW %d; se esperaba %d", p.Log().LogEndOffset(), p.Log().HighWatermark(), n)
	}
	for base := int64(0); base < producers*each*2; base += 2 {
		if !seen[base] {
			t.Fatalf("hueco en %d", base)
		}
	}
}

func TestEndOffsetForEpoch_LaterEpochOrRetired_NotLeader(t *testing.T) {
	p := openLeader(t, 2)
	if _, err := p.Append(context.Background(), batch(t, "a")); err != nil {
		t.Fatal(err)
	}
	if e, end, err := p.EndOffsetForEpoch(2); err != nil || e != 2 || end != 1 {
		t.Fatalf("su propia época: (%d, %d, %v); se esperaba (2, 1)", e, end, err)
	}
	if _, _, err := p.EndOffsetForEpoch(3); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("época posterior: %v; se esperaba ErrNotLeader", err)
	}
	p.retire()
	if _, _, err := p.EndOffsetForEpoch(2); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("tras retirarse: %v; se esperaba ErrNotLeader", err)
	}
}
