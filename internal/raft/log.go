package raft

import (
	"fmt"
	"slices"
)

// EntryType distingue las entradas que llevan un comando de las que solo
// abren el término de un líder.
type EntryType uint8

const (
	EntryCommand EntryType = iota // comando propuesto por quien usa el log
	EntryNoop                     // entrada vacía que añade cada líder al empezar su término
)

// Entry es una entrada del log replicado. Index empieza en 1 y no deja huecos;
// Term es el término del líder que la creó. Command no se interpreta: su
// significado lo da la máquina de estados que lo aplica.
type Entry struct {
	Index   uint64
	Term    uint64
	Type    EntryType
	Command []byte // nil en EntryNoop
}

// logStore es el log de un nodo. Solo lo usa la goroutine que posee el estado
// del nodo, así que sus implementaciones no necesitan ser seguras para varias
// goroutines. El índice 0 no corresponde a ninguna entrada: es el punto de
// partida común de todos los logs y su término es 0.
type logStore interface {
	// LastIndex devuelve el índice de la última entrada, o 0 si el log está
	// vacío.
	LastIndex() uint64
	// LastTerm devuelve el término de la última entrada, o 0 si el log está
	// vacío.
	LastTerm() uint64
	// Term devuelve el término de la entrada index. ok es false si el log no
	// tiene esa entrada. Term(0) devuelve 0 y true.
	Term(index uint64) (term uint64, ok bool)
	// Entries devuelve una copia de las entradas de lo a hi, ambas incluidas.
	// Requiere 1 <= lo <= hi <= LastIndex().
	Entries(lo, hi uint64) []Entry
	// Append añade entries al final. La primera debe tener el índice
	// LastIndex()+1 y las demás, los siguientes.
	Append(entries ...Entry) error
	// TruncateFrom borra la entrada index y todas las posteriores. Con index
	// igual a LastIndex()+1 no hace nada.
	TruncateFrom(index uint64) error
}

// memLogStore es un logStore en memoria. Su contenido se pierde al detener el
// proceso.
type memLogStore struct {
	entries []Entry // entries[i] tiene el índice i+1
}

func newMemLogStore() *memLogStore {
	return &memLogStore{}
}

func (l *memLogStore) LastIndex() uint64 {
	return uint64(len(l.entries))
}

func (l *memLogStore) LastTerm() uint64 {
	if len(l.entries) == 0 {
		return 0
	}
	return l.entries[len(l.entries)-1].Term
}

func (l *memLogStore) Term(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if index > l.LastIndex() {
		return 0, false
	}
	return l.entries[index-1].Term, true
}

func (l *memLogStore) Entries(lo, hi uint64) []Entry {
	if lo < 1 || lo > hi || hi > l.LastIndex() {
		panic(fmt.Sprintf("raft: Entries(%d, %d) fuera del log [1, %d]", lo, hi, l.LastIndex()))
	}
	// La copia evita que quien recibe el resultado vea cambios posteriores
	// del log: los envíos lo leen desde otras goroutines.
	return slices.Clone(l.entries[lo-1 : hi])
}

func (l *memLogStore) Append(entries ...Entry) error {
	next := l.LastIndex() + 1
	for i, e := range entries {
		if e.Index != next+uint64(i) {
			return fmt.Errorf("raft: entrada con índice %d; se esperaba %d", e.Index, next+uint64(i))
		}
	}
	l.entries = append(l.entries, entries...)
	return nil
}

func (l *memLogStore) TruncateFrom(index uint64) error {
	if index < 1 || index > l.LastIndex()+1 {
		return fmt.Errorf("raft: no se puede truncar desde %d con el log en [1, %d]", index, l.LastIndex())
	}
	// clear borra las entradas descartadas para que el recolector libere sus
	// comandos aunque el array subyacente se reutilice.
	clear(l.entries[index-1:])
	l.entries = l.entries[:index-1]
	return nil
}
