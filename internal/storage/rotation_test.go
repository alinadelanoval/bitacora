package storage

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/record"
)

// segmentFiles devuelve los offsets base de los segmentos de una carpeta,
// leídos de los nombres de archivo, en orden.
func segmentFiles(t *testing.T, dir string) []int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var bases []int64
	for _, e := range entries {
		if base, ok := parseSegmentFileName(e.Name()); ok {
			bases = append(bases, base)
		}
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	return bases
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

// Criterios del issue: segmento nuevo al superar log.segment.bytes, y el
// nombre de cada archivo es su offset base con 20 dígitos.
func TestRotation_SegmentBytesExceeded_NewSegmentNamedByItsBaseOffset(t *testing.T) {
	dir := t.TempDir()
	l := openLogWith(t, Options{Dir: dir, SegmentBytes: 1000})
	for i := range 60 {
		appendLeader(t, l, 1, fmt.Sprintf("valor-%02d", i), "otro")
	}
	bases := segmentFiles(t, dir)
	if len(bases) < 3 {
		t.Fatalf("%d segmentos; se esperaban varios", len(bases))
	}
	next := int64(0)
	for i, base := range bases {
		name := filepath.Join(dir, segmentFileName(base))
		if filepath.Base(name) != fmt.Sprintf("%020d.log", base) || len(strings.TrimSuffix(filepath.Base(name), ".log")) != 20 {
			t.Fatalf("nombre %s", filepath.Base(name))
		}
		if base != next {
			t.Fatalf("el segmento %d empieza en %d y el anterior terminaba en %d", i, base, next)
		}
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if i < len(bases)-1 && int64(len(data)) > 1000 {
			t.Fatalf("el segmento %d ocupa %d bytes, más que SegmentBytes", base, len(data))
		}
		for pos := 0; pos < len(data); {
			h, err := record.ParseHeader(data[pos:])
			if err != nil {
				t.Fatal(err)
			}
			if h.BaseOffset != next {
				t.Fatalf("segmento %d: lote %d donde se esperaba %d", base, h.BaseOffset, next)
			}
			next = h.NextOffset()
			pos += lengthPrefix + int(h.BatchLength)
		}
		if _, err := os.Stat(filepath.Join(dir, indexFileName(base))); err != nil {
			t.Fatalf("índice del segmento %d: %v", base, err)
		}
	}
	if next != l.LogEndOffset() {
		t.Fatalf("los segmentos terminan en %d y el LEO es %d", next, l.LogEndOffset())
	}
}

func TestRotation_BatchLargerThanSegmentBytes_OccupiesItsOwnSegment(t *testing.T) {
	dir := t.TempDir()
	l := openLogWith(t, Options{Dir: dir, SegmentBytes: 300})
	appendLeader(t, l, 1, "a")
	appendLeader(t, l, 1, strings.Repeat("grande", 100))
	appendLeader(t, l, 1, "b")
	if bases := segmentFiles(t, dir); len(bases) != 3 || bases[1] != 1 || bases[2] != 2 {
		t.Fatalf("segmentos %v; se esperaban [0 1 2]", bases)
	}
	if got := readAll(t, l, ReadUncommitted); len(got) != 3 || got[2].value != "b" {
		t.Fatalf("contenido: %+v", got)
	}
}

// Criterio del issue: segmento nuevo al superar log.segment.ms. Con un reloj
// falso: la rotación ocurre con la primera escritura tras cumplir la edad.
func TestRotation_SegmentAgeReached_RollsOnNextWrite(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	l := openLogWith(t, Options{Dir: dir, SegmentAge: time.Hour, now: func() time.Time { return now }})
	appendLeader(t, l, 1, "a")
	now = now.Add(59 * time.Minute)
	appendLeader(t, l, 1, "b")
	if bases := segmentFiles(t, dir); len(bases) != 1 {
		t.Fatalf("rotó antes de tiempo: %v", bases)
	}
	now = now.Add(time.Minute)
	appendLeader(t, l, 1, "c")
	if bases := segmentFiles(t, dir); len(bases) != 2 || bases[1] != 2 {
		t.Fatalf("segmentos %v; se esperaba uno nuevo en el offset 2", bases)
	}
}

// Criterio del issue: la lectura cruza segmentos de forma transparente.
func TestRead_AcrossSegments_EveryOffsetAndLongReads(t *testing.T) {
	l := openLogWith(t, Options{SegmentBytes: 400, IndexIntervalBytes: 150})
	rng := rand.New(rand.NewPCG(3, 4))
	for i := range 200 {
		values := make([]string, 1+rng.IntN(4))
		for j := range values {
			values[j] = fmt.Sprintf("%d-%d", i, j)
		}
		appendLeader(t, l, 1, values...)
	}
	if n := len(*l.segments.Load()); n < 10 {
		t.Fatalf("%d segmentos; se esperaban muchos", n)
	}
	for offset := int64(0); offset < l.LogEndOffset(); offset++ {
		base, next := firstBatch(t, mustRead(t, l, offset, 1, ReadUncommitted))
		if base > offset || offset >= next {
			t.Fatalf("offset %d: el primer lote es [%d, %d)", offset, base, next)
		}
	}
	// Una lectura larga desde la mitad atraviesa varios segmentos seguidos.
	got := decodeAll(t, mustRead(t, l, l.LogEndOffset()/2, 3000, ReadUncommitted))
	segs := map[int64]bool{}
	for i, r := range got {
		if i > 0 && r.offset != got[i-1].offset+1 {
			t.Fatalf("hueco entre %d y %d", got[i-1].offset, r.offset)
		}
		segs[(*l.segments.Load())[segmentFor(*l.segments.Load(), r.offset)].base] = true
	}
	if len(segs) < 3 {
		t.Fatalf("la lectura larga solo tocó %d segmentos", len(segs))
	}
	if all := readAll(t, l, ReadUncommitted); int64(len(all)) != l.LogEndOffset() {
		t.Fatalf("%d registros y LEO %d", len(all), l.LogEndOffset())
	}
}

// Criterio del issue: también durante una rotación concurrente. Con segmentos
// de 512 bytes se rota a cada pocos lotes mientras cuatro lectores leen en
// offsets al azar y el log entero.
func TestRead_DuringConcurrentRotation_AlwaysFindsTheBatch(t *testing.T) {
	l := openLogWith(t, Options{SegmentBytes: 512, IndexIntervalBytes: 128})
	ctx := context.Background()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for r := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(r), 11))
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
				res, err := l.Read(ctx, offset, 1+rng.IntN(4000), ReadUncommitted)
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
	if n := len(*l.segments.Load()); n < 50 {
		t.Fatalf("solo %d segmentos: la prueba no ejercitó la rotación", n)
	}
}

func TestOpen_ManySegments_RecoversAndContinuesInTheLastOne(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(Options{Dir: dir, SegmentBytes: 600})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 80 {
		appendLeader(t, l, 1, fmt.Sprintf("v%d", i))
	}
	leo, before := l.LogEndOffset(), segmentFiles(t, dir)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	// Basura al final del activo: se trunca; los inactivos no se tocan.
	last := filepath.Join(dir, segmentFileName(before[len(before)-1]))
	appendToFile(t, last, []byte("basura"))

	l, err = Open(Options{Dir: dir, SegmentBytes: 600})
	if err != nil {
		t.Fatalf("reabrir: %v", err)
	}
	defer l.Close()
	if l.LogEndOffset() != leo || l.opened.truncated != int64(len("basura")) {
		t.Fatalf("LEO %d (esperado %d), truncados %d", l.LogEndOffset(), leo, l.opened.truncated)
	}
	if after := segmentFiles(t, dir); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatalf("segmentos %v tras reabrir; antes %v", after, before)
	}
	for offset := int64(0); offset < leo; offset++ {
		base, next := firstBatch(t, mustRead(t, l, offset, 1, ReadUncommitted))
		if base > offset || offset >= next {
			t.Fatalf("offset %d: el primer lote es [%d, %d)", offset, base, next)
		}
	}
	if base := appendLeader(t, l, 2, "nuevo"); base != leo {
		t.Fatalf("la siguiente escritura empieza en %d", base)
	}
}

// Un segmento inactivo se cerró completo (con fsync al rotar): si aparece
// dañado, es corrupción del medio y la recuperación no lo arregla truncando.
func TestOpen_DamagedInactiveSegment_ReturnsErrorInsteadOfTruncating(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(Options{Dir: dir, SegmentBytes: 400})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 40 {
		appendLeader(t, l, 1, fmt.Sprintf("v%d", i))
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	first := filepath.Join(dir, segmentFileName(segmentFiles(t, dir)[0]))
	size := fileSize(t, first)
	appendToFile(t, first, []byte("basura en un segmento cerrado"))
	if _, err := Open(Options{Dir: dir}); !errors.Is(err, record.ErrCorrupt) {
		t.Fatalf("Open con un segmento inactivo dañado = %v", err)
	}
	if fileSize(t, first) != size+int64(len("basura en un segmento cerrado")) {
		t.Fatal("la recuperación truncó un segmento inactivo")
	}
}

func TestTruncateTo_IntoAnEarlierSegment_RemovesTheLaterOnes(t *testing.T) {
	dir := t.TempDir()
	l := openLogWith(t, Options{Dir: dir, SegmentBytes: 400})
	for i := range 60 {
		appendLeader(t, l, 1, fmt.Sprintf("a%d", i))
	}
	bases := segmentFiles(t, dir)
	if len(bases) < 4 {
		t.Fatalf("%d segmentos", len(bases))
	}
	cut := bases[1] + 2 // dentro del segundo segmento
	if err := l.TruncateTo(context.Background(), cut); err != nil {
		t.Fatalf("TruncateTo: %v", err)
	}
	if got := segmentFiles(t, dir); len(got) != 2 || got[1] != bases[1] {
		t.Fatalf("segmentos tras truncar %v; se esperaban %v", got, bases[:2])
	}
	if l.LogEndOffset() != cut {
		t.Fatalf("LEO %d, esperado %d", l.LogEndOffset(), cut)
	}
	for i := range 30 {
		appendLeader(t, l, 2, fmt.Sprintf("b%d", i))
	}
	got := readAll(t, l, ReadUncommitted)
	if got[cut-1].value != fmt.Sprintf("a%d", cut-1) || got[cut].value != "b0" || int64(len(got)) != l.LogEndOffset() {
		t.Fatalf("contenido tras truncar y escribir: %+v %+v", got[cut-1], got[cut])
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, all := reopenAndCheck(t, dir)
	if reopened.LogEndOffset() != int64(len(got)) || all[cut].value != "b0" {
		t.Fatalf("tras reabrir: LEO %d", reopened.LogEndOffset())
	}
}

// Las caídas también alrededor de las rotaciones: con segmentos de 4 KB, el
// proceso hijo rota cada pocos lotes y se le mata en un momento cualquiera.
func TestRecovery_Kill9WithFrequentRotation_NoCorruptionAndAckedRecordsKept(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba larga")
	}
	dir := t.TempDir()
	runCrashRounds(t, dir, 30, 4096)
	if n := len(segmentFiles(t, dir)); n < 10 {
		t.Fatalf("%d segmentos: la prueba no ejercitó la rotación", n)
	}
}

// Al truncar se borran el segmento y después su índice. Si el proceso muere
// entre los dos, queda un índice sin segmento: el log tiene que poder crear
// otro segmento en ese mismo offset.
func TestRoll_IndexLeftWithoutItsSegment_WritesContinue(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Dir: dir, SegmentBytes: 1} // un lote por segmento
	l, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	appendLeader(t, l, 1, "a")
	appendLeader(t, l, 1, "b")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, segmentFileName(1))); err != nil {
		t.Fatal(err)
	}
	if l, err = Open(opts); err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if base := appendLeader(t, l, 2, "c"); base != 1 {
		t.Fatalf("offset %d; se esperaba 1", base)
	}
}
