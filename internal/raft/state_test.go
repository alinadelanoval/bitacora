package raft

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStateStore_NoFile_ReturnsInitialState(t *testing.T) {
	got, err := NewStateStore(t.TempDir()).Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got != (PersistentState{}) {
		t.Errorf("estado = %+v; quiero el estado inicial", got)
	}
}

func TestStateStore_SaveThenReopen_ReturnsSavedState(t *testing.T) {
	dir := t.TempDir()
	want := PersistentState{CurrentTerm: 8, VotedFor: "n3"}
	if err := NewStateStore(dir).Save(want); err != nil {
		t.Fatalf("Save: %v", err)
	}
	// Un StateStore nuevo sobre el mismo directorio simula el reinicio del nodo.
	got, err := NewStateStore(dir).Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got != want {
		t.Errorf("estado = %+v; quiero %+v", got, want)
	}
}

func TestStateStore_SaveTwice_KeepsLastAndNoTemporaries(t *testing.T) {
	dir := t.TempDir()
	s := NewStateStore(dir)
	if err := s.Save(PersistentState{CurrentTerm: 1, VotedFor: "n1"}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := s.Save(PersistentState{CurrentTerm: 2}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, err := s.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got != (PersistentState{CurrentTerm: 2}) {
		t.Errorf("estado = %+v; quiero {CurrentTerm:2 VotedFor:}", got)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("el directorio tiene %d archivos; quiero solo %s", len(entries), stateFileName)
	}
}

func TestStateStore_LeftoverTemporary_IsIgnored(t *testing.T) {
	dir := t.TempDir()
	s := NewStateStore(dir)
	want := PersistentState{CurrentTerm: 5, VotedFor: "n2"}
	if err := s.Save(want); err != nil {
		t.Fatalf("Save: %v", err)
	}
	// Temporal a medias, como el que dejaría una caída antes del renombrado.
	partial := filepath.Join(dir, stateFileName+".tmp-123")
	if err := os.WriteFile(partial, []byte(`{"version":1,"currentTe`), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := s.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got != want {
		t.Errorf("estado = %+v; quiero %+v", got, want)
	}
}

func TestStateStore_CorruptOrUnknownVersion_ReturnsError(t *testing.T) {
	for name, content := range map[string]string{
		"JSON roto":           `{"version":1,"currentTe`,
		"versión desconocida": `{"version":2,"currentTerm":3,"votedFor":"n1"}`,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, stateFileName), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := NewStateStore(dir).Load(); err == nil {
				t.Error("Load no devolvió error")
			}
		})
	}
}
