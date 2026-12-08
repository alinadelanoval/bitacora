package raft

import "testing"

func TestCommitIndexFor_MajorityAndTermRule(t *testing.T) {
	cases := []struct {
		name        string
		terms       []uint64 // log del líder
		match       []uint64 // líder primero
		commit      uint64
		currentTerm uint64
		want        uint64
	}{
		{
			// El líder del término 4 tiene la 2, del término 2, en tres de
			// cinco nodos. No se confirma: un nodo sin ella podría ganar.
			name: "entrada de un término anterior en mayoría", terms: []uint64{1, 2, 4},
			match: []uint64{3, 2, 2, 1, 1}, commit: 1, currentTerm: 4, want: 1,
		},
		{
			// La 3, del término 4, llega a la mayoría: se confirman la 3 y,
			// con ella, la 2.
			name: "entrada del término actual en mayoría", terms: []uint64{1, 2, 4},
			match: []uint64{3, 3, 3, 1, 1}, commit: 1, currentTerm: 4, want: 3,
		},
		{
			name: "sin mayoría", terms: []uint64{1, 1, 1},
			match: []uint64{3, 3, 0, 0, 0}, commit: 0, currentTerm: 1, want: 0,
		},
		{
			name: "mayoría justa con los demás atrasados", terms: []uint64{1, 1, 2, 2, 2},
			match: []uint64{5, 4, 5, 1, 0}, commit: 2, currentTerm: 2, want: 4,
		},
		{
			name: "nunca baja", terms: []uint64{1, 1, 1},
			match: []uint64{3, 1, 1, 1, 1}, commit: 2, currentTerm: 1, want: 2,
		},
		{
			name: "un solo nodo", terms: []uint64{1, 1},
			match: []uint64{2}, commit: 0, currentTerm: 1, want: 2,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			quorum := len(tc.match)/2 + 1
			got := commitIndexFor(tc.match, quorum, tc.commit, tc.currentTerm, logOf(tc.terms...))
			if got != tc.want {
				t.Errorf("commitIndexFor = %d; quiero %d", got, tc.want)
			}
		})
	}
}
