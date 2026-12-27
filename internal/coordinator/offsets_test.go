package coordinator

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/alinadelanoval/bitacora/internal/group"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

func offset(p int32, next int64) []metadata.PartitionOffset {
	return []metadata.PartitionOffset{{Partition: parts(p)[0], Next: next}}
}

func TestCommitOffsets_OwnerOnly_KeepsTheHighest(t *testing.T) {
	b := newBench(t)
	ctx := context.Background()
	b.beat("c1", EpochJoin)
	for _, next := range []int64{10, 5, 10} {
		if err := b.CommitOffsets(ctx, "g", "c1", 1, offset(0, next)); err != nil {
			t.Fatal(err)
		}
	}
	if b.log.entries != 2 {
		t.Errorf("%d entradas; repetir un progreso ya guardado no debe escribir", b.log.entries)
	}
	got, err := b.CommittedOffsets("g", parts(0, 1))
	if err != nil || !slices.Equal(got, offset(0, 10)) {
		t.Fatalf("progreso %v, %v; se esperaba 10 en la partición 0 y nada en la 1", got, err)
	}
	if err := b.CommitOffsets(ctx, "g", "c1", 2, offset(0, 20)); !errors.Is(err, group.ErrStaleEpoch) {
		t.Errorf("época que no es la suya: %v", err)
	}
	if err := b.CommitOffsets(ctx, "g", "c9", 1, offset(0, 20)); !errors.Is(err, group.ErrUnknownMember) {
		t.Errorf("miembro desconocido: %v", err)
	}
	if err := b.CommitOffsets(ctx, "g", "c1", 1, offset(0, -1)); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("offset negativo: %v", err)
	}
}

// Entre la validación y la escritura, el miembro sale del grupo: la
// confirmación se vuelve a validar y se rechaza.
func TestCommitOffsets_MembershipChangesMeanwhile_IsValidatedAgain(t *testing.T) {
	b := newBench(t)
	b.beat("c1", EpochJoin)
	b.log.before = func() { b.beat("c1", EpochLeave) }
	err := b.CommitOffsets(context.Background(), "g", "c1", 1, offset(0, 7))
	if !errors.Is(err, group.ErrUnknownMember) {
		t.Fatalf("confirmación de quien ya salió: %v", err)
	}
	if got, _ := b.CommittedOffsets("g", parts(0)); len(got) != 0 {
		t.Fatalf("se guardó %v", got)
	}
}

func TestResetOffsets_OnlyAnEmptyGroupAndExistingPartitions(t *testing.T) {
	b := newBench(t)
	ctx := context.Background()
	b.beat("c1", EpochJoin)
	b.CommitOffsets(ctx, "g", "c1", 1, offset(0, 8))
	if err := b.ResetOffsets(ctx, "g", offset(0, 2)); !errors.Is(err, ErrGroupNotEmpty) {
		t.Fatalf("con un miembro: %v", err)
	}
	b.beat("c1", EpochLeave)
	if a := b.beat("c1", EpochLeave); a.MemberEpoch != EpochLeave {
		t.Fatalf("segunda salida: %+v", a)
	}
	for range 2 {
		if err := b.ResetOffsets(ctx, "g", offset(0, 2)); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := b.CommittedOffsets("g", parts(0)); !slices.Equal(got, offset(0, 2)) {
		t.Fatalf("posición %v; se esperaba 2", got)
	}
	if err := b.ResetOffsets(ctx, "g", offset(4, 0)); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("partición que no existe: %v", err)
	}
}

func TestCoordinator_NotController_EveryOperationSaysSo(t *testing.T) {
	b := newBench(t)
	b.log.follower = true
	ctx := context.Background()
	_, beat := b.Heartbeat(ctx, "g", "c1", 0, []string{"t"}, nil)
	_, fetch := b.CommittedOffsets("g", parts(0))
	for name, err := range map[string]error{
		"latido": beat, "lectura": fetch,
		"confirmación": b.CommitOffsets(ctx, "g", "c1", 1, offset(0, 1)),
		"posición":     b.ResetOffsets(ctx, "g", offset(0, 1)),
	} {
		var nc *metadata.NotControllerError
		if !errors.As(err, &nc) {
			t.Errorf("%s: %v; se esperaba NotControllerError", name, err)
		}
	}
}
