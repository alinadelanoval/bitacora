package raft

import (
	"slices"
	"testing"
)

// replicateTo repite los envíos de un líder con log leader y término term a
// un seguidor con log follower, empezando por nextIndex = último índice del
// líder + 1, hasta que el seguidor acepta. Devuelve cuántos envíos hicieron
// falta y el índice confirmado del seguidor.
func replicateTo(t *testing.T, leader, follower logStore, term, leaderCommit uint64) (trips int, commit uint64) {
	t.Helper()
	next := leader.LastIndex() + 1
	for trips = 1; trips <= 50; trips++ {
		prev := next - 1
		prevTerm, _ := leader.Term(prev)
		req := AppendEntriesRequest{Term: term, LeaderID: "n1", PrevLogIndex: prev, PrevLogTerm: prevTerm, LeaderCommit: leaderCommit}
		if prev < leader.LastIndex() {
			req.Entries = leader.Entries(next, leader.LastIndex())
		}
		var ok bool
		var err error
		commit, ok, err = acceptEntries(follower, commit, req)
		if err != nil {
			t.Fatalf("envío %d: %v", trips, err)
		}
		if ok {
			return trips, commit
		}
		next = nextAfterReject(next, follower.LastIndex())
	}
	t.Fatal("el seguidor no aceptó en 50 envíos")
	return 0, 0
}

func TestAcceptEntries_DivergentFollowers_EndWithLeaderLog(t *testing.T) {
	// Líder del término 8 con su entrada vacía en la 11, y seis seguidores:
	// a los de (a), (b) y (e) les faltan entradas; a (c) y (d) les sobran
	// entradas sin confirmar; (f) tiene un sufijo de términos que el líder no
	// tiene.
	leaderTerms := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 8}
	cases := []struct {
		name     string
		follower []uint64
		maxTrips int
	}{
		{"a", []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6}, 2},
		{"b", []uint64{1, 1, 1, 4}, 2},
		{"c", []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6}, 2},
		{"d", []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7}, 2},
		{"e", []uint64{1, 1, 1, 4, 4, 4, 4}, 5},
		{"f", []uint64{1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3}, 9},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leader, follower := logOf(leaderTerms...), logOf(tc.follower...)
			trips, commit := replicateTo(t, leader, follower, 8, 11)
			if got := termsOf(follower); !slices.Equal(got, leaderTerms) {
				t.Errorf("log del seguidor = %v; quiero %v", got, leaderTerms)
			}
			if commit != 11 {
				t.Errorf("índice confirmado = %d; quiero 11", commit)
			}
			if trips > tc.maxTrips {
				t.Errorf("%d envíos; quiero como mucho %d", trips, tc.maxTrips)
			}
		})
	}
}

func TestAcceptEntries_PrevMismatch_RejectsWithoutChanges(t *testing.T) {
	l := logOf(1, 1, 2)
	commit, ok, err := acceptEntries(l, 1, AppendEntriesRequest{Term: 3, PrevLogIndex: 3, PrevLogTerm: 3,
		Entries: []Entry{{Index: 4, Term: 3}}, LeaderCommit: 4})
	if err != nil || ok || commit != 1 {
		t.Errorf("acceptEntries = %d, %v, %v; quiero 1, false, nil", commit, ok, err)
	}
	if got := termsOf(l); !slices.Equal(got, []uint64{1, 1, 2}) {
		t.Errorf("log tras el rechazo = %v; quiero [1 1 2]", got)
	}
}

func TestAcceptEntries_StaleShorterRequest_KeepsLaterEntries(t *testing.T) {
	// Un envío que llega tarde y lleva solo la 2 no debe borrar la 3, que ya
	// llegó en un envío posterior del mismo líder.
	l := logOf(1, 2, 2)
	_, ok, err := acceptEntries(l, 0, AppendEntriesRequest{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []Entry{{Index: 2, Term: 2}}})
	if err != nil || !ok {
		t.Fatalf("acceptEntries: %v, %v", ok, err)
	}
	if l.LastIndex() != 3 {
		t.Errorf("último índice = %d; quiero 3", l.LastIndex())
	}
}

func TestAcceptEntries_LeaderCommitAhead_CommitsOnlyVerifiedPrefix(t *testing.T) {
	// El líder ha confirmado hasta la 9, pero este latido solo comprueba el
	// log hasta la 3; la 4 del seguidor puede ser de otro líder.
	l := logOf(1, 1, 1, 2)
	commit, ok, err := acceptEntries(l, 0, AppendEntriesRequest{Term: 3, PrevLogIndex: 3, PrevLogTerm: 1, LeaderCommit: 9})
	if err != nil || !ok || commit != 3 {
		t.Errorf("acceptEntries = %d, %v, %v; quiero 3, true, nil", commit, ok, err)
	}
}

func TestAcceptEntries_LowerLeaderCommit_DoesNotLowerCommit(t *testing.T) {
	l := logOf(1, 1, 1)
	commit, ok, _ := acceptEntries(l, 3, AppendEntriesRequest{Term: 1, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 1})
	if !ok || commit != 3 {
		t.Errorf("índice confirmado = %d, ok = %v; quiero 3, true", commit, ok)
	}
}

func TestAcceptEntries_ConflictOnCommittedEntry_ReturnsError(t *testing.T) {
	l := logOf(1, 1, 1)
	_, _, err := acceptEntries(l, 3, AppendEntriesRequest{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []Entry{{Index: 2, Term: 2}}})
	if err == nil {
		t.Error("sobrescribir una entrada confirmada no dio error")
	}
}

func TestNextAfterReject_UsesFollowerLastLog(t *testing.T) {
	cases := []struct{ next, lastLog, want uint64 }{
		{12, 4, 5},   // seguidor atrasado: salta a su final
		{12, 11, 11}, // mismo largo: retrocede una
		{5, 20, 4},   // log más largo que el del líder: retrocede una
		{1, 0, 1},    // nunca baja de 1
	}
	for _, tc := range cases {
		if got := nextAfterReject(tc.next, tc.lastLog); got != tc.want {
			t.Errorf("nextAfterReject(%d, %d) = %d; quiero %d", tc.next, tc.lastLog, got, tc.want)
		}
	}
}

func TestFitEntries_SizeLimit_KeepsPrefixAndAlwaysOne(t *testing.T) {
	e := func(n int) Entry { return Entry{Command: make([]byte, n-entryOverhead)} }
	for _, tc := range []struct {
		name  string
		sizes []int
		max   int
		want  int
	}{
		{"sin entradas", nil, 100, 0},
		{"caben justas", []int{50, 50}, 100, 2},
		{"la tercera no cabe", []int{50, 50, 50}, 100, 2},
		{"la primera ya no cabe", []int{200, 50}, 100, 1},
	} {
		var in []Entry
		for _, s := range tc.sizes {
			in = append(in, e(s))
		}
		if got := len(fitEntries(in, tc.max)); got != tc.want {
			t.Errorf("%s: %d entradas; quiero %d", tc.name, got, tc.want)
		}
	}
}
