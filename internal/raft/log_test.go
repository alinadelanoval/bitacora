package raft

import (
	"slices"
	"testing"
)

// logOf construye un log en memoria cuyas entradas tienen los términos dados,
// a partir del índice 1.
func logOf(terms ...uint64) *memLogStore {
	l := newMemLogStore()
	for i, t := range terms {
		if err := l.Append(Entry{Index: uint64(i + 1), Term: t, Command: []byte{byte(i + 1)}}); err != nil {
			panic(err)
		}
	}
	return l
}

// termsOf devuelve los términos de todas las entradas de l, en orden.
func termsOf(l logStore) []uint64 {
	var out []uint64
	for i := uint64(1); i <= l.LastIndex(); i++ {
		t, _ := l.Term(i)
		out = append(out, t)
	}
	return out
}

func TestMemLogStore_Empty_IndexAndTermZero(t *testing.T) {
	l := newMemLogStore()
	if l.LastIndex() != 0 || l.LastTerm() != 0 {
		t.Errorf("log vacío: último índice %d y término %d; quiero 0 y 0", l.LastIndex(), l.LastTerm())
	}
	if term, ok := l.Term(0); term != 0 || !ok {
		t.Errorf("Term(0) = %d, %v; quiero 0, true", term, ok)
	}
	if _, ok := l.Term(1); ok {
		t.Error("Term(1) en un log vacío: ok = true; quiero false")
	}
}

func TestMemLogStore_Append_ReadsBackTermsAndEntries(t *testing.T) {
	l := logOf(1, 1, 1, 4, 4, 5, 5, 6)
	if l.LastIndex() != 8 || l.LastTerm() != 6 {
		t.Fatalf("último índice %d y término %d; quiero 8 y 6", l.LastIndex(), l.LastTerm())
	}
	if term, ok := l.Term(5); term != 4 || !ok {
		t.Errorf("Term(5) = %d, %v; quiero 4, true", term, ok)
	}
	got := l.Entries(6, 8)
	if len(got) != 3 || got[0].Index != 6 || got[2].Index != 8 || got[2].Term != 6 {
		t.Errorf("Entries(6, 8) = %+v; quiero las entradas 6, 7 y 8", got)
	}
}

func TestMemLogStore_AppendWithGap_ReturnsError(t *testing.T) {
	l := logOf(1, 1)
	if err := l.Append(Entry{Index: 4, Term: 1}); err == nil {
		t.Error("añadir la 4 tras la 2 no dio error")
	}
	if l.LastIndex() != 2 {
		t.Errorf("último índice = %d tras el error; quiero 2", l.LastIndex())
	}
}

func TestMemLogStore_TruncateFrom_RemovesSuffix(t *testing.T) {
	l := logOf(1, 1, 1, 2, 2, 2, 3)
	if err := l.TruncateFrom(5); err != nil {
		t.Fatal(err)
	}
	if got := termsOf(l); !slices.Equal(got, []uint64{1, 1, 1, 2}) {
		t.Errorf("términos tras truncar desde 5 = %v; quiero [1 1 1 2]", got)
	}
	if err := l.Append(Entry{Index: 5, Term: 4}); err != nil {
		t.Errorf("añadir la 5 tras truncar: %v", err)
	}
	if err := l.TruncateFrom(9); err == nil {
		t.Error("truncar más allá del final no dio error")
	}
}

func TestMemLogStore_Entries_ReturnsCopy(t *testing.T) {
	l := logOf(1, 1, 2)
	got := l.Entries(1, 3)
	if err := l.TruncateFrom(2); err != nil {
		t.Fatal(err)
	}
	if err := l.Append(Entry{Index: 2, Term: 9}); err != nil {
		t.Fatal(err)
	}
	if got[1].Term != 1 {
		t.Errorf("la copia cambió con el log: término %d; quiero 1", got[1].Term)
	}
}
