package replica

import (
	"bytes"
	"context"
	"testing"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

func TestFetcherApply_HighWatermark_MinOfLeaderAndOwnLEO(t *testing.T) {
	leader := openNotifying(t, 0)
	ctx := context.Background()
	for _, v := range []string{"a", "b", "c"} {
		if _, err := leader.Append(ctx, batch(t, v)); err != nil {
			t.Fatal(err)
		}
	}
	first, _ := leader.Log().Read(ctx, 0, 1, storage.ReadUncommitted) // solo el primer lote
	l, err := storage.Open(storage.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	f := &fetcher{log: newNotifyingLog(l)}

	// Respuesta cortada: la líder tiene HW 3, la seguidora solo recibe 1.
	if err := f.apply(ctx, &pb.ReplicaFetchResponse{RecordBatches: first.Batches, HighWatermark: 3}); err != nil {
		t.Fatal(err)
	}
	if l.LogEndOffset() != 1 || l.HighWatermark() != 1 {
		t.Fatalf("LEO %d, HW %d; se esperaba 1 y 1 (min(3, 1))", l.LogEndOffset(), l.HighWatermark())
	}
	rest, _ := leader.Log().Read(ctx, 1, 1<<20, storage.ReadUncommitted)
	if err := f.apply(ctx, &pb.ReplicaFetchResponse{RecordBatches: rest.Batches, HighWatermark: 2}); err != nil {
		t.Fatal(err)
	}
	if l.LogEndOffset() != 3 || l.HighWatermark() != 2 {
		t.Fatalf("LEO %d, HW %d; se esperaba 3 y 2 (min(2, 3))", l.LogEndOffset(), l.HighWatermark())
	}
	all, _ := l.Read(ctx, 0, 1<<20, storage.ReadUncommitted)
	disk, _ := leader.Log().Read(ctx, 0, 1<<20, storage.ReadUncommitted)
	if !bytes.Equal(all.Batches, disk.Batches) {
		t.Fatal("el log de la seguidora no es idéntico al de la líder")
	}
}
