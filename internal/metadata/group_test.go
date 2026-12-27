package metadata

import (
	"errors"
	"reflect"
	"testing"

	"github.com/alinadelanoval/bitacora/internal/group"
)

func p(i int32) group.Partition { return group.Partition{Topic: "pedidos", Index: i} }

// twoMembers es una membresía con dos miembros, uno por partición.
func twoMembers() group.State {
	return group.State{Epoch: 2, Members: []group.Member{
		{ID: "c1", Topics: []string{"pedidos"}, Epoch: 2, Current: []group.Partition{p(0)}},
		{ID: "c2", Topics: []string{"pedidos"}, Epoch: 2, Current: []group.Partition{p(1)}},
	}}
}

func offsets(next ...int64) (out []PartitionOffset) {
	for i, n := range next {
		out = append(out, PartitionOffset{Partition: p(int32(i)), Next: n})
	}
	return out
}

// Dos cambios decididos sobre la misma revisión: el segundo no vio al primero y
// no puede aplicarse sobre él.
func TestFSMApply_GroupChangeOnTheSameRevision_OnlyTheFirstApplies(t *testing.T) {
	f := NewFSM()
	if err := applyAt(t, f, 7, GroupChange{Group: "g", State: twoMembers()}); err != nil {
		t.Fatal(err)
	}
	if err := applyAt(t, f, 8, GroupChange{Group: "g", State: group.State{Epoch: 9}}); !errors.Is(err, ErrStaleGroup) {
		t.Fatalf("segundo cambio: %v; se esperaba ErrStaleGroup", err)
	}
	g := f.Current().Group("g")
	if g.Revision != 7 || !g.State.Equal(twoMembers()) {
		t.Fatalf("grupo %+v; se esperaba el del primer cambio, en la revisión 7", g)
	}
	if err := applyAt(t, f, 9, GroupChange{Group: "g", Revision: 7, State: group.State{Epoch: 3}}); err != nil {
		t.Fatalf("cambio sobre la revisión actual: %v", err)
	}
	if ids := f.Current().GroupIDs(); !reflect.DeepEqual(ids, []string{"g"}) {
		t.Errorf("GroupIDs = %v", ids)
	}
}

func TestFSMApply_CommitOffsets_NeverGoBackAndSurviveMembershipChanges(t *testing.T) {
	f := NewFSM()
	applyAt(t, f, 1, GroupChange{Group: "g", State: twoMembers()})
	for i, next := range [][]PartitionOffset{offsets(10, 4), offsets(6, 9)} {
		if err := applyAt(t, f, uint64(2+i), CommitOffsets{Group: "g", Revision: 1, Offsets: next}); err != nil {
			t.Fatal(err)
		}
	}
	applyAt(t, f, 4, GroupChange{Group: "g", Revision: 1, State: group.State{Epoch: 3}})
	want := map[group.Partition]int64{p(0): 10, p(1): 9}
	if got := f.Current().Group("g").Offsets; !reflect.DeepEqual(got, want) {
		t.Fatalf("offsets %v; se esperaba %v", got, want)
	}
	// La confirmación se validó antes del cambio de membresía.
	err := applyAt(t, f, 5, CommitOffsets{Group: "g", Revision: 1, Offsets: offsets(50)})
	if !errors.Is(err, ErrStaleGroup) || f.Current().Group("g").Offsets[p(0)] != 10 {
		t.Fatalf("confirmación con una revisión obsoleta: %v", err)
	}
}

func TestFSMApply_ResetOffsets_MovesBackOnlyAnEmptyGroup(t *testing.T) {
	f := NewFSM()
	applyAt(t, f, 1, GroupChange{Group: "g", State: twoMembers()})
	applyAt(t, f, 2, CommitOffsets{Group: "g", Revision: 1, Offsets: offsets(10, 4)})
	if err := applyAt(t, f, 3, ResetOffsets{Group: "g", Revision: 1, Offsets: offsets(0)}); !errors.Is(err, ErrInvalidGroup) {
		t.Fatalf("con miembros: %v; se esperaba ErrInvalidGroup", err)
	}
	applyAt(t, f, 4, GroupChange{Group: "g", Revision: 1, State: group.State{Epoch: 3}})
	if err := applyAt(t, f, 5, ResetOffsets{Group: "g", Revision: 4, Offsets: offsets(3)}); err != nil {
		t.Fatal(err)
	}
	if got, want := f.Current().Group("g").Offsets, map[group.Partition]int64{p(0): 3, p(1): 4}; !reflect.DeepEqual(got, want) {
		t.Fatalf("offsets %v; se esperaba %v", got, want)
	}
	// También sirve para un grupo en el que nadie ha entrado nunca.
	if err := applyAt(t, f, 6, ResetOffsets{Group: "nuevo", Offsets: offsets(7)}); err != nil || f.Current().Group("nuevo").Offsets[p(0)] != 7 {
		t.Fatalf("grupo nuevo: %v", err)
	}
}

func TestFSMApply_InvalidGroupCommand_RejectedWithoutChange(t *testing.T) {
	shared := twoMembers()
	shared.Members[1].Current = shared.Members[0].Current
	for name, cmd := range map[string]Command{
		"sin identificador":          GroupChange{State: twoMembers()},
		"partición con dos miembros": GroupChange{Group: "g", State: shared},
		"offset negativo":            CommitOffsets{Group: "g", Offsets: offsets(5, -1)},
		"posición inicial negativa":  ResetOffsets{Group: "g", Offsets: offsets(-1)},
		"confirmación sin nombre":    CommitOffsets{Offsets: offsets(1)},
		"vuelta atrás sin el nombre": ResetOffsets{Offsets: offsets(1)},
	} {
		f := NewFSM()
		if err := applyAt(t, f, 1, cmd); !errors.Is(err, ErrInvalidGroup) {
			t.Errorf("%s: %v; se esperaba ErrInvalidGroup", name, err)
		}
		if n := len(f.Current().GroupIDs()); n != 0 || f.Current().Index() != 1 {
			t.Errorf("%s: %d grupos en el índice %d", name, n, f.Current().Index())
		}
	}
}

func TestImageGroup_ReturnsACopy_AndOldImagesNeverChange(t *testing.T) {
	f := NewFSM()
	applyAt(t, f, 1, GroupChange{Group: "g", State: twoMembers()})
	applyAt(t, f, 2, CommitOffsets{Group: "g", Revision: 1, Offsets: offsets(1)})
	old := f.Current()
	g := old.Group("g")
	g.State.Members[0].Current[0] = p(9)
	g.Offsets[p(0)] = 99
	applyAt(t, f, 3, CommitOffsets{Group: "g", Revision: 1, Offsets: offsets(5)})
	if got := old.Group("g"); !got.State.Equal(twoMembers()) || got.Offsets[p(0)] != 1 {
		t.Fatalf("la imagen anterior cambió: %+v", got)
	}
}
