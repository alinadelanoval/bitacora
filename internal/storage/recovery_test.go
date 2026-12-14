package storage

import (
	"bufio"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/record"
)

// closedLog escribe unos lotes y cierra el log; devuelve la carpeta y el LEO.
func closedLog(t *testing.T, opts Options, batches int) (string, int64) {
	t.Helper()
	if opts.Dir == "" {
		opts.Dir = t.TempDir()
	}
	l, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := range batches {
		appendLeader(t, l, 1, fmt.Sprintf("r%d-a", i), fmt.Sprintf("r%d-b", i))
	}
	leo := l.LogEndOffset()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return opts.Dir, leo
}

func appendToFile(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
}

// reopenAndCheck reabre el log y comprueba lo que la recuperación promete:
// abre sin error, todos los lotes pasan el CRC, los offsets son contiguos
// desde 0 y la siguiente escritura continúa donde termina el log.
func reopenAndCheck(t *testing.T, dir string) (*PartitionLog, []decoded) {
	t.Helper()
	l, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("reabrir: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	got := readAll(t, l, ReadUncommitted)
	for i, r := range got {
		if r.offset != int64(i) {
			t.Fatalf("offset %d en la posición %d: no son contiguos", r.offset, i)
		}
	}
	if int64(len(got)) != l.LogEndOffset() {
		t.Fatalf("%d registros y LEO %d", len(got), l.LogEndOffset())
	}
	return l, got
}

// Criterio del issue: bytes basura al final del segmento activo. Cada caso es
// una forma en que una escritura puede quedar a medias en una caída.
func TestOpen_GarbageAtEndOfActiveSegment_TruncatedAndWritesContinue(t *testing.T) {
	cases := []struct {
		name string
		tail func(next int64) []byte
	}{
		{"bytes al azar", func(int64) []byte { return []byte("\x8f\x02basura que no es un lote\xff") }},
		{"ceros", func(int64) []byte { return make([]byte, 4096) }},
		{"cabecera incompleta", func(int64) []byte { return make([]byte, lengthPrefix-3) }},
		{"lote cortado a la mitad", func(next int64) []byte {
			b := batchOf(t, "medio", "lote")
			record.SetBaseOffset(b, next)
			return b[:len(b)/2]
		}},
		{"lote entero con el CRC roto", func(next int64) []byte {
			b := batchOf(t, "x")
			record.SetBaseOffset(b, next)
			b[len(b)-1] ^= 0xff
			return b
		}},
		{"lote válido que no es contiguo", func(next int64) []byte {
			b := batchOf(t, "x")
			record.SetBaseOffset(b, next+5)
			return b
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir, leo := closedLog(t, Options{}, 20)
			tail := c.tail(leo)
			appendToFile(t, filepath.Join(dir, segmentFileName(0)), tail)

			l, got := reopenAndCheck(t, dir)
			if l.LogEndOffset() != leo || l.opened.truncated != int64(len(tail)) {
				t.Fatalf("LEO %d (esperado %d), truncados %d de %d bytes", l.LogEndOffset(), leo, l.opened.truncated, len(tail))
			}
			if got[len(got)-1].value != "r19-b" {
				t.Fatalf("último registro: %+v", got[len(got)-1])
			}
			if base := appendLeader(t, l, 2, "siguiente"); base != leo {
				t.Fatalf("la siguiente escritura empieza en %d, no en %d", base, leo)
			}
		})
	}
}

// Una escritura cortada en cualquier punto: lo que dejaría un corte de luz a
// mitad de un lote. Para cada longitud posible del trozo escrito, la
// recuperación lo descarta entero y el log sigue donde estaba.
func TestOpen_BatchCutAtEveryByte_AlwaysTruncatedToPreviousBatch(t *testing.T) {
	dir, leo := closedLog(t, Options{}, 3)
	path := filepath.Join(dir, segmentFileName(0))
	clean, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	torn := batchOf(t, "un lote", "que se corta", "en cualquier byte")
	record.SetBaseOffset(torn, leo)
	for cut := 1; cut < len(torn); cut++ {
		if err := os.WriteFile(path, append(append([]byte(nil), clean...), torn[:cut]...), 0o644); err != nil {
			t.Fatal(err)
		}
		l, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("corte en el byte %d: %v", cut, err)
		}
		if l.LogEndOffset() != leo || l.opened.truncated != int64(cut) {
			l.Close()
			t.Fatalf("corte en el byte %d: LEO %d, truncados %d", cut, l.LogEndOffset(), l.opened.truncated)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Un byte dañado dentro de un lote del segmento activo: se trunca desde ese
// lote, porque no se puede saber qué hay después. Es corrupción del medio, no
// una caída, y queda documentado lo que hace la recuperación con ella.
func TestOpen_DamagedBatchInActiveSegment_TruncatesFromIt(t *testing.T) {
	dir, _ := closedLog(t, Options{}, 10)
	path := filepath.Join(dir, segmentFileName(0))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Posición del quinto lote: se recorren las cabeceras.
	pos := int64(0)
	for range 4 {
		h, err := record.ParseHeader(data[pos:])
		if err != nil {
			t.Fatal(err)
		}
		pos += lengthPrefix + int64(h.BatchLength)
	}
	data[pos+record.HeaderSize+2] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	l, got := reopenAndCheck(t, dir)
	if l.LogEndOffset() != 8 || len(got) != 8 {
		t.Fatalf("LEO %d, %d registros; se esperaban los 4 primeros lotes", l.LogEndOffset(), len(got))
	}
}

func TestOpen_IndexFileMissingOrWrong_RebuiltFromSegment(t *testing.T) {
	dir, leo := closedLog(t, Options{IndexIntervalBytes: 200}, 300)
	ixPath := filepath.Join(dir, indexFileName(0))
	if err := os.WriteFile(ixPath, []byte("índice que no es un índice"), 0o644); err != nil {
		t.Fatal(err)
	}
	l, err := Open(Options{Dir: dir, IndexIntervalBytes: 200})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for offset := int64(0); offset < leo; offset++ {
		base, next := firstBatch(t, mustRead(t, l, offset, 1, ReadUncommitted))
		if base > offset || offset >= next {
			t.Fatalf("offset %d: el primer lote es [%d, %d)", offset, base, next)
		}
	}
	data, err := os.ReadFile(ixPath)
	if err != nil || len(data) == 0 || len(data)%indexEntrySize != 0 {
		t.Fatalf("archivo de índice reconstruido: %d bytes, %v", len(data), err)
	}
}

func TestOpen_HighWatermarkCheckpoint_NeverAboveLEO(t *testing.T) {
	dir, leo := closedLog(t, Options{}, 5)
	if err := os.WriteFile(filepath.Join(dir, hwCheckpointFile), []byte("1000000\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	l, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if l.HighWatermark() != leo {
		t.Fatalf("HW %d con el LEO en %d", l.HighWatermark(), leo)
	}
}

func TestOpen_HighWatermarkCheckpointUnreadable_ReturnsError(t *testing.T) {
	dir, _ := closedLog(t, Options{}, 1)
	if err := os.WriteFile(filepath.Join(dir, hwCheckpointFile), []byte("no es un número"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Options{Dir: dir}); err == nil {
		t.Fatal("Open aceptó un hw-checkpoint ilegible")
	}
}

// --- 100 kill -9 durante la escritura --------------------------------------------------

const (
	crashDirEnv          = "BITACORA_STORAGE_CRASH_DIR"
	crashSegmentBytesEnv = "BITACORA_STORAGE_CRASH_SEGMENT_BYTES"
)

// TestCrashWriterHelper no es una prueba por sí misma: es el proceso hijo de
// TestRecovery_HundredKill9DuringWrites. Abre el log (recuperando lo que dejó
// el hijo anterior) y escribe lotes sin parar; por cada escritura confirmada
// imprime una línea «ack <base> <valores> fin». El padre lo mata con SIGKILL.
func TestCrashWriterHelper(t *testing.T) {
	dir := os.Getenv(crashDirEnv)
	if dir == "" {
		t.Skip("solo se ejecuta como proceso hijo de TestRecovery_HundredKill9DuringWrites")
	}
	segmentBytes, _ := strconv.ParseInt(os.Getenv(crashSegmentBytesEnv), 10, 64)
	l, err := Open(Options{Dir: dir, SegmentBytes: segmentBytes})
	if err != nil {
		fmt.Printf("error al abrir: %v\n", err)
		os.Exit(3)
	}
	ctx := context.Background()
	for i := 0; ; i++ {
		values := make([]string, 1+i%7)
		for j := range values {
			values[j] = fmt.Sprintf("p%d-%d-%d", os.Getpid(), i, j)
		}
		base, err := l.AppendAsLeader(ctx, batchOf(t, values...), 1)
		if err != nil {
			fmt.Printf("error al escribir: %v\n", err)
			os.Exit(4)
		}
		fmt.Printf("ack %d %s fin\n", base, strings.Join(values, ","))
	}
}

// Criterio del issue (escenario F2): 100 terminaciones abruptas durante la
// escritura. Tras cada una, el log abre sin errores, sin lotes corruptos,
// con los offsets contiguos y con todas las escrituras confirmadas en su
// offset y con su valor.
func TestRecovery_HundredKill9DuringWrites_NoCorruptionAndAckedRecordsKept(t *testing.T) {
	if testing.Short() {
		t.Skip("prueba larga")
	}
	runCrashRounds(t, t.TempDir(), 100, 0)
}

// runCrashRounds mata con SIGKILL, rounds veces, a un proceso hijo que
// escribe en dir con segmentos de segmentBytes (0: el valor por defecto), y
// tras cada caída comprueba la recuperación. Devuelve las escrituras
// confirmadas comprobadas.
func runCrashRounds(t *testing.T, dir string, rounds int, segmentBytes int64) int {
	t.Helper()
	rng := rand.New(rand.NewPCG(42, 2026))
	acked := map[int64]string{} // offset → valor, de todas las rondas
	truncatedRounds := 0
	for round := range rounds {
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashWriterHelper$", "-test.count=1")
		cmd.Env = append(os.Environ(), crashDirEnv+"="+dir,
			fmt.Sprintf("%s=%d", crashSegmentBytesEnv, segmentBytes))
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		lines := make(chan string, 1024)
		go func() {
			s := bufio.NewScanner(out)
			for s.Scan() {
				lines <- s.Text()
			}
			close(lines)
		}()

		// Espera por condición a que el hijo confirme su primera escritura y,
		// desde ahí, deja pasar un tiempo al azar antes de matarlo.
		var received []string
		select {
		case line, ok := <-lines:
			if !ok {
				t.Fatalf("ronda %d: el hijo terminó sin escribir", round)
			}
			received = append(received, line)
		case <-time.After(60 * time.Second):
			t.Fatalf("ronda %d: el hijo no confirmó ninguna escritura", round)
		}
		time.Sleep(time.Duration(rng.IntN(40_000)) * time.Microsecond)
		if err := cmd.Process.Kill(); err != nil { // SIGKILL
			t.Fatal(err)
		}
		cmd.Wait()
		for line := range lines {
			received = append(received, line)
		}

		for _, line := range received {
			f := strings.Fields(line)
			if len(f) == 0 || f[0] == "error" {
				t.Fatalf("ronda %d: el hijo falló: %s", round, line)
			}
			if len(f) != 4 || f[0] != "ack" || f[3] != "fin" {
				continue // línea cortada por la muerte del proceso: no es un acuse completo
			}
			base, err := strconv.ParseInt(f[1], 10, 64)
			if err != nil {
				t.Fatalf("acuse ilegible: %q", line)
			}
			for i, v := range strings.Split(f[2], ",") {
				acked[base+int64(i)] = v
			}
		}

		l, got := reopenAndCheck(t, dir)
		if l.opened.truncated > 0 {
			truncatedRounds++
		}
		for offset, want := range acked {
			if offset >= int64(len(got)) || got[offset].value != want {
				t.Fatalf("ronda %d: la escritura confirmada en el offset %d (%q) no está", round, offset, want)
			}
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// Cada lote se escribe con un único pwrite, que un SIGKILL no corta: matar
	// el proceso no deja lotes a medias (los deja un corte de luz, que cubre
	// TestOpen_BatchCutAtEveryByte_AlwaysTruncatedToPreviousBatch).
	t.Logf("%d caídas; %d escrituras confirmadas comprobadas; rondas con un lote a medias truncado: %d",
		rounds, len(acked), truncatedRounds)
	return len(acked)
}

// Criterio del issue: arrancar con 1 GB de datos en menos de 2 s. Escribir
// 1 GB lleva tiempo y disco, así que solo se ejecuta con
// BITACORA_SLOW_TESTS=1.
func TestOpen_OneGigabyteActiveSegment_RecoversInUnderTwoSeconds(t *testing.T) {
	if os.Getenv("BITACORA_SLOW_TESTS") != "1" {
		t.Skip("prueba lenta: BITACORA_SLOW_TESTS=1 para ejecutarla")
	}
	dir := t.TempDir()
	l, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	value := make([]byte, 1000)
	recs := make([]record.Record, 64) // lotes de ~64 KB
	for i := range recs {
		recs[i] = record.Record{TimestampMs: 1, Value: value}
	}
	batch, err := record.Encode(recs, record.NoProducer)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for l.active().size.Load() < 1<<30 {
		if _, err := l.AppendAsLeader(ctx, batch, 1); err != nil {
			t.Fatal(err)
		}
	}
	leo, size := l.LogEndOffset(), l.active().size.Load()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	os.Remove(filepath.Join(dir, hwCheckpointFile)) // como tras una caída

	start := time.Now()
	l, err = Open(Options{Dir: dir})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if l.LogEndOffset() != leo {
		t.Fatalf("LEO %d, esperado %d", l.LogEndOffset(), leo)
	}
	t.Logf("%.2f GB y %d registros recuperados en %v", float64(size)/(1<<30), leo, elapsed)
	if elapsed > 2*time.Second {
		t.Fatalf("la recuperación tardó %v", elapsed)
	}
}
