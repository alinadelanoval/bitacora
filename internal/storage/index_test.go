package storage

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/alinadelanoval/bitacora/internal/record"
)

func openLogWith(t *testing.T, opts Options) *PartitionLog {
	t.Helper()
	if opts.Dir == "" {
		opts.Dir = t.TempDir()
	}
	l, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

// firstBatch devuelve el offset base y el siguiente del primer lote de una
// respuesta de Read.
func firstBatch(t *testing.T, data []byte) (base, next int64) {
	t.Helper()
	h, err := record.ParseHeader(data)
	if err != nil {
		t.Fatalf("respuesta vacía o rota: %v", err)
	}
	return h.BaseOffset, h.NextOffset()
}

// Criterio del issue: la búsqueda es logarítmica. Con 20 000 lotes, una
// búsqueda lineal leería miles de cabeceras para un offset del final; con el
// índice, una búsqueda binaria y como mucho ~4 KB de cabeceras.
func TestRead_TwentyThousandBatches_ScansAFewHeadersPerSearch(t *testing.T) {
	l := openLog(t) // intervalo por defecto: 4096 bytes
	const n = 20_000
	for i := range n {
		appendLeader(t, l, 1, fmt.Sprintf("v%05d", i))
	}
	for _, offset := range []int64{0, 1, n / 2, n - 2, n - 1} {
		before := l.scanned.Load()
		data := mustRead(t, l, offset, 1, ReadUncommitted)
		scanned := l.scanned.Load() - before
		if base, _ := firstBatch(t, data); base != offset {
			t.Fatalf("offset %d: el primer lote empieza en %d", offset, base)
		}
		if scanned > 80 {
			t.Fatalf("offset %d: %d cabeceras leídas; la búsqueda no es logarítmica", offset, scanned)
		}
	}
}

func TestRead_EveryOffset_StartsAtTheBatchContainingIt(t *testing.T) {
	l := openLogWith(t, Options{IndexIntervalBytes: 200}) // muchas entradas de índice
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range 300 {
		values := make([]string, 1+rng.IntN(5))
		for j := range values {
			values[j] = fmt.Sprintf("%d-%d", i, j)
		}
		appendLeader(t, l, 1, values...)
	}
	for offset := int64(0); offset < l.LogEndOffset(); offset++ {
		base, next := firstBatch(t, mustRead(t, l, offset, 1, ReadUncommitted))
		if base > offset || offset >= next {
			t.Fatalf("offset %d: el primer lote es [%d, %d)", offset, base, next)
		}
	}
}

func TestIndexFile_OneEntryPerInterval_InOffsetOrder(t *testing.T) {
	dir := t.TempDir()
	l := openLogWith(t, Options{Dir: dir, IndexIntervalBytes: 1000})
	for i := range 200 {
		appendLeader(t, l, 1, fmt.Sprintf("valor-%03d", i))
	}
	data, err := os.ReadFile(filepath.Join(dir, indexFileName(0)))
	if err != nil {
		t.Fatal(err)
	}
	size := l.active().size.Load()
	if len(data)%indexEntrySize != 0 || len(data)/indexEntrySize < int(size/1000) {
		t.Fatalf("%d bytes de índice para %d bytes de segmento", len(data), size)
	}
	prevRel, prevPos := int64(-1), int64(-1)
	for i := 0; i < len(data); i += indexEntrySize {
		rel := int64(binary.BigEndian.Uint32(data[i:]))
		pos := int64(binary.BigEndian.Uint32(data[i+4:]))
		if i == 0 && (rel != 0 || pos != 0) {
			t.Fatalf("la primera entrada es (%d, %d), no (0, 0)", rel, pos)
		}
		if rel <= prevRel || pos <= prevPos || (i > 0 && pos-prevPos < 1000) {
			t.Fatalf("entrada %d: (%d, %d) tras (%d, %d)", i/indexEntrySize, rel, pos, prevRel, prevPos)
		}
		h, err := l.active().header(pos) // cada entrada apunta al principio de un lote
		if err != nil || h.BaseOffset != rel {
			t.Fatalf("la entrada (%d, %d) no apunta a su lote: %+v %v", rel, pos, h, err)
		}
		prevRel, prevPos = rel, pos
	}
}

func TestTruncateTo_ThenAppend_IndexStaysConsistent(t *testing.T) {
	dir := t.TempDir()
	l := openLogWith(t, Options{Dir: dir, IndexIntervalBytes: 300})
	for i := range 100 {
		appendLeader(t, l, 1, fmt.Sprintf("a%d", i))
	}
	if err := l.TruncateTo(context.Background(), 40); err != nil {
		t.Fatal(err)
	}
	for i := range 60 {
		appendLeader(t, l, 2, fmt.Sprintf("b%d", i))
	}
	got := readAll(t, l, ReadUncommitted)
	for offset := int64(0); offset < l.LogEndOffset(); offset++ {
		base, next := firstBatch(t, mustRead(t, l, offset, 1, ReadUncommitted))
		if base > offset || offset >= next {
			t.Fatalf("tras truncar, offset %d: el primer lote es [%d, %d)", offset, base, next)
		}
	}
	if len(got) != 100 || got[39].value != "a39" || got[40].value != "b0" || got[40].epoch != 2 {
		t.Fatalf("contenido tras truncar y escribir: %d registros, %+v %+v", len(got), got[39], got[40])
	}
	data, err := os.ReadFile(filepath.Join(dir, indexFileName(0)))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(data); i += indexEntrySize {
		pos := int64(binary.BigEndian.Uint32(data[i+4:]))
		if h, err := l.active().header(pos); err != nil || h.BaseOffset != int64(binary.BigEndian.Uint32(data[i:])) {
			t.Fatalf("entrada %d del archivo no apunta a su lote: %+v %v", i/indexEntrySize, h, err)
		}
	}
}

// Lecturas en offsets al azar mientras el escritor añade lotes y entradas de
// índice: cada lectura empieza en el lote correcto y el detector de carreras
// no encuentra accesos sin sincronizar.
func TestRead_RandomOffsetsDuringWrites_AlwaysFindTheirBatch(t *testing.T) {
	l := openLogWith(t, Options{IndexIntervalBytes: 256})
	ctx := context.Background()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for r := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(r), 7))
			for {
				select {
				case <-stop:
					return
				default:
				}
				leo := l.LogEndOffset()
				if leo == 0 {
					continue
				}
				offset := rng.Int64N(leo)
				res, err := l.Read(ctx, offset, 1, ReadUncommitted)
				if err != nil {
					t.Errorf("Read(%d): %v", offset, err)
					return
				}
				h, err := record.ParseHeader(res.Batches)
				if err != nil || h.BaseOffset > offset || offset >= h.NextOffset() {
					t.Errorf("Read(%d): primer lote %+v, %v", offset, h, err)
					return
				}
			}
		}()
	}
	for i := range 3000 {
		appendLeader(t, l, 1, fmt.Sprintf("x%d", i), "y")
	}
	close(stop)
	wg.Wait()
}
