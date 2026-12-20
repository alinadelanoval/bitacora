package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/alinadelanoval/bitacora/internal/raft"
)

// appliedFileName es el archivo, dentro del directorio de datos, donde el
// nodo anota cada comando que aplica.
const appliedFileName = "applied.ndjson"

// appliedFSM envuelve la máquina de estados del nodo y anota cada entrada
// que le entrega, una línea JSON por entrada, para que se pueda comparar lo
// aplicado por cada nodo. Como toda máquina de estados del grupo, es volátil:
// al arrancar se vacía y el nodo vuelve a aplicar el log desde el principio.
type appliedFSM struct {
	inner raft.FSM

	mu sync.Mutex
	f  *os.File
	w  *bufio.Writer
}

// appliedLine es una línea de applied.ndjson.
type appliedLine struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command string `json:"command"`
}

func newAppliedFSM(dir string, inner raft.FSM) (*appliedFSM, error) {
	f, err := os.Create(filepath.Join(dir, appliedFileName))
	if err != nil {
		return nil, err
	}
	return &appliedFSM{inner: inner, f: f, w: bufio.NewWriter(f)}, nil
}

// Apply aplica e en la máquina de estados envuelta, la anota y devuelve lo
// que devolvió aquella. Escribe la línea entera de una vez para que un lector
// nunca vea media línea seguida de otra.
func (a *appliedFSM) Apply(e raft.CommittedEntry) any {
	res := a.inner.Apply(e)
	line, err := json.Marshal(appliedLine{Index: e.Index, Term: e.Term, Command: string(e.Command)})
	if err != nil {
		panic(fmt.Sprintf("codificar la entrada %d: %v", e.Index, err))
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.w.Write(append(line, '\n'))
	a.w.Flush()
	return res
}

// Close cierra el archivo.
func (a *appliedFSM) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.f.Close()
}
