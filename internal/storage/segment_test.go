package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// Un fallo al crear el índice no deja el .log del segmento nuevo: el log
// acepta escrituras en cuanto se resuelve la causa, y vuelve a abrir.
func TestPartitionLog_IndexCreationFails_WritesAndReopensAfterwards(t *testing.T) {
	const long = "0123456789012345678901234567890123456789"
	for name, next := range map[string]string{
		"el lote siguiente exige otro segmento":        long,
		"el lote siguiente cabe en el segmento actual": "x",
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			opts := Options{Dir: t.TempDir(), SegmentBytes: 300}
			l, err := Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			appendLeader(t, l, 1, long)
			appendLeader(t, l, 1, long)

			// Un directorio con el nombre del índice impide crearlo.
			block := filepath.Join(opts.Dir, indexFileName(2))
			if err := os.Mkdir(block, 0o755); err != nil {
				t.Fatal(err)
			}
			if _, err := l.AppendAsLeader(ctx, batchOf(t, long), 1); err == nil {
				t.Fatal("la escritura que rota debía fallar")
			}
			if err := os.Remove(block); err != nil {
				t.Fatal(err)
			}

			for range 3 {
				if _, err := l.AppendAsLeader(ctx, batchOf(t, next), 1); err != nil {
					t.Fatalf("escritura después del fallo: %v", err)
				}
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(opts)
			if err != nil {
				t.Fatalf("reabrir: %v", err)
			}
			defer reopened.Close()
			if got := reopened.LogEndOffset(); got != 5 {
				t.Fatalf("LEO %d después de reabrir; se esperaba 5", got)
			}
		})
	}
}
