package group

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

func four(topic string) int32 { return map[string]int32{"t": 4, "u": 3}[topic] }

func parts(idx ...int32) (out []Partition) {
	for _, i := range idx {
		out = append(out, Partition{"t", i})
	}
	return out
}

// beat envía un latido que declara owned y falla si se rechaza.
func beat(t *testing.T, s State, id string, owned []Partition) State {
	t.Helper()
	m, _ := s.Member(id)
	next, err := s.Beat(id, m.Epoch, nil, owned, four)
	if err != nil {
		t.Fatalf("latido de %s: %v", id, err)
	}
	return next
}

func expectAssignment(t *testing.T, s State, id string, usable, pending []Partition) {
	t.Helper()
	u, p := s.Assignment(id, four)
	if !slices.Equal(u, usable) || !slices.Equal(p, pending) {
		t.Fatalf("%s puede usar %v y espera %v; se esperaba %v y %v", id, u, p, usable, pending)
	}
}

// Una partición cambia de miembro en tres latidos: el dueño sabe que debe
// dejarla, la deja, y solo entonces la recibe el nuevo.
func TestStateBeat_SecondMemberEnters_ReceivesOnlyWhatWasReleased(t *testing.T) {
	s := State{}.Enter("c1", []string{"t"}, four)
	expectAssignment(t, s, "c1", parts(0, 1, 2, 3), nil)
	s = s.Enter("c2", []string{"t"}, four)
	expectAssignment(t, s, "c2", nil, parts(2, 3))

	s = beat(t, s, "c1", parts(0, 1, 2, 3))
	expectAssignment(t, s, "c1", parts(0, 1), nil)
	if m, _ := s.Member("c1"); m.Epoch != 1 || s.Epoch != 2 {
		t.Fatalf("c1 en la época %d con particiones por dejar; el grupo, en la %d", m.Epoch, s.Epoch)
	}
	s = beat(t, s, "c2", nil)
	expectAssignment(t, s, "c2", nil, parts(2, 3))

	s = beat(t, s, "c1", parts(0, 1, 3)) // deja la 2 y todavía tiene la 3
	s = beat(t, s, "c2", nil)
	expectAssignment(t, s, "c2", parts(2), parts(3))
	s = beat(t, s, "c1", parts(0, 1))
	s = beat(t, s, "c2", parts(2))
	expectAssignment(t, s, "c2", parts(2, 3), nil)
	for _, m := range s.Members {
		if m.Epoch != s.Epoch {
			t.Errorf("%s se quedó en la época %d; el grupo está en la %d", m.ID, m.Epoch, s.Epoch)
		}
	}
}

func TestStateEnter_KnownMember_ReturnsEmptyHandedWithoutANewEpoch(t *testing.T) {
	s := State{}.Enter("c1", []string{"t"}, four).Enter("c2", []string{"t"}, four)
	s = beat(t, s, "c1", parts(0, 1, 2, 3))
	again := s.Enter("c1", []string{"t"}, four) // se reinició: no tiene nada que dejar
	if len(again.Members) != 2 || again.Epoch != s.Epoch {
		t.Fatalf("%d miembros en la época %d; se esperaban 2 en la %d", len(again.Members), again.Epoch, s.Epoch)
	}
	expectAssignment(t, again, "c1", parts(0, 1), nil)
	expectAssignment(t, beat(t, again, "c2", nil), "c2", parts(2, 3), nil)
}

func TestStateBeat_NewSubscription_StartsANewEpoch(t *testing.T) {
	s := State{}.Enter("c1", []string{"t"}, four)
	next, err := s.Beat("c1", s.Epoch, []string{"u"}, parts(0, 1, 2, 3), four)
	if err != nil || next.Epoch != s.Epoch+1 {
		t.Fatalf("época %d, %v; se esperaba %d", next.Epoch, err, s.Epoch+1)
	}
	expectAssignment(t, next, "c1", nil, []Partition{{"u", 0}, {"u", 1}, {"u", 2}})
}

func TestStateBeat_NotAskedToRelease_KeepsThePartition(t *testing.T) {
	s := State{}.Enter("c1", []string{"t"}, four)
	// Todavía no ha recibido la respuesta con su asignación.
	expectAssignment(t, beat(t, s, "c1", nil), "c1", parts(0, 1, 2, 3), nil)
}

func TestStateRemove_Member_FreesItsPartitions(t *testing.T) {
	s := State{}.Enter("c1", []string{"t"}, four).Enter("c2", []string{"t"}, four)
	s = s.Remove("c1", "nadie")
	expectAssignment(t, beat(t, s, "c2", nil), "c2", parts(0, 1, 2, 3), nil)
	if again := s.Remove("c1"); !again.Equal(s) {
		t.Errorf("quitar a quien ya no está cambió el grupo: %+v", again)
	}
}

func TestStateCheckCommit_OnlyTheCurrentOwnerCanCommit(t *testing.T) {
	s := State{}.Enter("c1", []string{"t"}, four).Enter("c2", []string{"t"}, four)
	s = beat(t, s, "c1", parts(0, 1, 2, 3)) // c1 debe dejar la 2 y la 3, y sigue en la época 1
	for _, tc := range []struct {
		id    string
		epoch int32
		p     int32
		want  error
	}{
		{"c1", 1, 0, nil},
		{"c1", 1, 3, nil}, // la está dejando: confirma antes de soltarla
		{"c1", 2, 0, ErrStaleEpoch},
		{"c2", 2, 3, ErrStaleEpoch}, // le toca, pero aún no la tiene
		{"c3", 1, 0, ErrUnknownMember},
	} {
		if err := s.CheckCommit(tc.id, tc.epoch, parts(tc.p)); !errors.Is(err, tc.want) {
			t.Errorf("CheckCommit(%s, %d, t-%d) = %v; se esperaba %v", tc.id, tc.epoch, tc.p, err, tc.want)
		}
	}
	if _, err := s.Beat("c1", 2, nil, nil, four); !errors.Is(err, ErrStaleEpoch) {
		t.Errorf("latido con otra época: %v", err)
	}
	if _, err := s.Beat("c3", 1, nil, nil, four); !errors.Is(err, ErrUnknownMember) {
		t.Errorf("latido de un desconocido: %v", err)
	}
}

// Entradas, salidas y latidos al azar, con respuestas que se pierden: en ningún
// momento hay dos miembros con la misma partición, los métodos no modifican el
// estado del que parten y, cuando los cambios paran, el reparto se completa.
func TestState_RandomChurn_ExclusiveAndConverges(t *testing.T) {
	for seed := range uint64(200) {
		r := rand.New(rand.NewPCG(seed, 1))
		s := State{}
		before := s.Clone()               // copia de s, tomada antes de usarlo
		owned := map[string][]Partition{} // lo que cada cliente cree tener
		step := func(next State) {
			t.Helper()
			if !next.Exclusive() {
				t.Fatalf("semilla %d: dos miembros con la misma partición: %+v", seed, next)
			}
			if !reflect.DeepEqual(before, s) {
				t.Fatalf("semilla %d: el estado anterior cambió", seed)
			}
			s, before = next, next.Clone()
		}
		learn := func(id string) { owned[id], _ = s.Assignment(id, four) }
		subs := [][]string{{"t"}, {"u"}, {"t", "u"}}
		for range 80 {
			id := fmt.Sprintf("c%d", r.IntN(5))
			m, in := s.Member(id)
			switch {
			case !in || r.IntN(10) == 0:
				step(s.Enter(id, subs[r.IntN(3)], four))
				owned[id] = nil
			case r.IntN(8) == 0:
				step(s.Remove(id))
				continue
			default:
				next, err := s.Beat(id, m.Epoch, nil, owned[id], four)
				if err != nil {
					t.Fatalf("semilla %d: %v", seed, err)
				}
				step(next)
			}
			if r.IntN(4) > 0 { // si no, la respuesta se pierde
				learn(id)
			}
		}
		for range 3 {
			for _, m := range s.Members {
				step(beat(t, s, m.ID, owned[m.ID]))
				learn(m.ID)
			}
		}
		for _, m := range s.Members {
			if _, pending := s.Assignment(m.ID, four); len(pending) > 0 || len(m.Revoking) > 0 {
				t.Fatalf("semilla %d: %s no convergió: %+v", seed, m.ID, s)
			}
		}
	}
}
