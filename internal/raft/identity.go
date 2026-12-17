package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// identityFileName es el nombre del archivo de identidad dentro del
// directorio del nodo.
const identityFileName = "node.json"

// identityVersion es la versión del formato del archivo de identidad.
const identityVersion = 1

// Identity identifica a qué nodo y a qué grupo pertenece un directorio de
// estado.
type Identity struct {
	Node    NodeID
	Cluster string
}

// ErrNoIdentity indica que el directorio del nodo no tiene archivo de
// identidad. Un nodo que ya formaba parte del grupo y ha perdido su
// directorio no debe volver con su identidad y sin su estado: podría votar dos
// veces en un término o contar para una mayoría sin tener entradas
// confirmadas. Por eso el directorio solo se inicializa de forma explícita.
var ErrNoIdentity = errors.New("raft: el directorio del nodo no tiene identidad")

// ErrIdentityMismatch indica que el directorio pertenece a otro nodo o a otro
// grupo.
var ErrIdentityMismatch = errors.New("raft: el directorio pertenece a otro nodo o grupo")

type identityFile struct {
	Version int    `json:"version"`
	Node    NodeID `json:"node"`
	Cluster string `json:"cluster"`
}

// CheckIdentity comprueba que el directorio dir pertenece al nodo y al grupo
// de id.
//
// Si dir ya tiene identidad, debe coincidir con id; si no, devuelve
// ErrIdentityMismatch. Si no la tiene, con init falso devuelve ErrNoIdentity,
// y con init cierto la crea, siempre que dir no contenga ya estado de Raft:
// un estado sin identidad no se adopta. La identidad se escribe de forma
// atómica y duradera antes de volver.
func CheckIdentity(dir string, id Identity, init bool) error {
	if id.Node == "" || id.Cluster == "" {
		return errors.New("raft: la identidad necesita nodo y grupo")
	}
	path := filepath.Join(dir, identityFileName)
	data, err := os.ReadFile(path)
	switch {
	case err == nil:
		var f identityFile
		if err := json.Unmarshal(data, &f); err != nil {
			return fmt.Errorf("raft: decodificar la identidad: %w", err)
		}
		if f.Version != identityVersion {
			return fmt.Errorf("raft: versión de identidad %d no admitida", f.Version)
		}
		if f.Node != id.Node || f.Cluster != id.Cluster {
			return fmt.Errorf("%w: %s es del nodo %q del grupo %q, no del nodo %q del grupo %q",
				ErrIdentityMismatch, path, f.Node, f.Cluster, id.Node, id.Cluster)
		}
		return nil
	case !errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("raft: leer la identidad: %w", err)
	case !init:
		return fmt.Errorf("%w: %s no existe; si es un nodo nuevo o su almacenamiento se ha reemplazado a propósito, hay que inicializarlo", ErrNoIdentity, path)
	}

	for _, name := range []string{stateFileName, logFileName} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			return fmt.Errorf("raft: %s tiene %s pero no identidad; no se inicializa sobre un estado existente", dir, name)
		}
	}
	data, err = json.Marshal(identityFile{Version: identityVersion, Node: id.Node, Cluster: id.Cluster})
	if err != nil {
		return fmt.Errorf("raft: codificar la identidad: %w", err)
	}
	return writeFileAtomic(dir, identityFileName, data)
}

// writeFileAtomic sustituye dir/name por data de forma que, tras una caída,
// se lea el contenido anterior completo o el nuevo completo.
func writeFileAtomic(dir, name string, data []byte) error {
	tmp, err := os.CreateTemp(dir, name+".tmp-*")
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
	if err := os.Rename(tmp.Name(), filepath.Join(dir, name)); err != nil {
		return fmt.Errorf("raft: renombrar el temporal: %w", err)
	}
	return syncDir(dir)
}
