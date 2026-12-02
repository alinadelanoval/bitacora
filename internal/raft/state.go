package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// stateFileName es el nombre del archivo de estado dentro del directorio del nodo.
const stateFileName = "raft-state.json"

// stateVersion es la versión del formato del archivo de estado.
const stateVersion = 1

// PersistentState es el estado de la elección que debe sobrevivir a un
// reinicio: el término actual y el voto concedido en ese término. Sin él, un
// nodo reiniciado podría votar dos veces en el mismo término.
type PersistentState struct {
	CurrentTerm uint64
	VotedFor    NodeID // vacío si no ha votado en CurrentTerm
}

// stateFile es la representación en disco de PersistentState.
type stateFile struct {
	Version     int    `json:"version"`
	CurrentTerm uint64 `json:"currentTerm"`
	VotedFor    NodeID `json:"votedFor"`
}

// StateStore guarda PersistentState en un archivo JSON del directorio del
// nodo. Cada Save sustituye el archivo de forma atómica: tras una caída se lee
// el estado anterior completo o el nuevo completo, nunca una mezcla. No es
// seguro para varias goroutines; lo usa solo la goroutine que posee el estado
// del nodo.
type StateStore struct {
	dir string
}

// NewStateStore devuelve un StateStore que guarda el estado en dir. El
// directorio debe existir.
func NewStateStore(dir string) *StateStore {
	return &StateStore{dir: dir}
}

// Load lee el estado guardado. Si el archivo no existe, devuelve el estado
// inicial (término 0, sin voto), que es el de un nodo que arranca por primera
// vez.
func (s *StateStore) Load() (PersistentState, error) {
	data, err := os.ReadFile(filepath.Join(s.dir, stateFileName))
	if errors.Is(err, os.ErrNotExist) {
		return PersistentState{}, nil
	}
	if err != nil {
		return PersistentState{}, fmt.Errorf("raft: leer el estado: %w", err)
	}
	var f stateFile
	if err := json.Unmarshal(data, &f); err != nil {
		return PersistentState{}, fmt.Errorf("raft: decodificar el estado: %w", err)
	}
	if f.Version != stateVersion {
		return PersistentState{}, fmt.Errorf("raft: versión de estado %d no admitida", f.Version)
	}
	return PersistentState{CurrentTerm: f.CurrentTerm, VotedFor: f.VotedFor}, nil
}

// Save escribe st en disco y vuelve cuando el cambio es duradero.
//
// Escribe un archivo temporal en el mismo directorio, lo sincroniza, lo
// renombra sobre el definitivo y sincroniza el directorio para que el cambio
// de nombre también sea duradero. Un temporal que quede tras una caída se
// ignora al leer.
func (s *StateStore) Save(st PersistentState) error {
	data, err := json.Marshal(stateFile{Version: stateVersion, CurrentTerm: st.CurrentTerm, VotedFor: st.VotedFor})
	if err != nil {
		return fmt.Errorf("raft: codificar el estado: %w", err)
	}
	tmp, err := os.CreateTemp(s.dir, stateFileName+".tmp-*")
	if err != nil {
		return fmt.Errorf("raft: crear el temporal: %w", err)
	}
	defer os.Remove(tmp.Name()) // sin efecto si el renombrado ya se hizo

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("raft: escribir el temporal: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("raft: sincronizar el temporal: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("raft: cerrar el temporal: %w", err)
	}
	if err := os.Rename(tmp.Name(), filepath.Join(s.dir, stateFileName)); err != nil {
		return fmt.Errorf("raft: renombrar el temporal: %w", err)
	}
	return syncDir(s.dir)
}

// syncDir sincroniza el directorio dir para que los cambios de nombre hechos
// en él sobrevivan a una caída.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("raft: abrir el directorio: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("raft: sincronizar el directorio: %w", err)
	}
	return nil
}
