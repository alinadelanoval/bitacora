package raft

import (
	"fmt"
	"slices"
)

// acceptEntries aplica al log l un AppendEntries de un líder cuyo término el
// receptor ya ha aceptado, y devuelve el nuevo índice confirmado del receptor.
//
// ok es false si el log no tiene en req.PrevLogIndex una entrada del término
// req.PrevLogTerm; entonces no cambia nada y el líder debe reintentar desde
// más atrás. Si ok es true, el log coincide con el del líder hasta
// req.PrevLogIndex+len(req.Entries): las entradas que ya estaban y coinciden
// se conservan, la primera que tiene otro término se borra junto con todas
// las posteriores, y se añaden las que faltan. Una petición antigua que llega
// tarde, con menos entradas, no borra nada que ya coincida.
//
// El índice confirmado nunca baja y nunca pasa de la última entrada que esta
// petición ha comprobado, porque más allá el log del receptor puede no
// coincidir con el del líder. Solo cambia el log; no hace otra E/S.
func acceptEntries(l logStore, commitIndex uint64, req AppendEntriesRequest) (newCommit uint64, ok bool, err error) {
	if term, found := l.Term(req.PrevLogIndex); !found || term != req.PrevLogTerm {
		return commitIndex, false, nil
	}
	for i, e := range req.Entries {
		if e.Index != req.PrevLogIndex+1+uint64(i) {
			return commitIndex, false, fmt.Errorf("raft: entrada %d en la posición de la %d", e.Index, req.PrevLogIndex+1+uint64(i))
		}
		term, found := l.Term(e.Index)
		if found && term == e.Term {
			continue
		}
		if found {
			if e.Index <= commitIndex {
				// Una entrada confirmada no cambia nunca; si llegara aquí, el
				// líder o este log estarían corruptos.
				return commitIndex, false, fmt.Errorf("raft: conflicto en la entrada confirmada %d", e.Index)
			}
			if err := l.TruncateFrom(e.Index); err != nil {
				return commitIndex, false, err
			}
		}
		if err := l.Append(req.Entries[i:]...); err != nil {
			return commitIndex, false, err
		}
		break
	}
	newCommit = commitIndex
	if req.LeaderCommit > commitIndex {
		newCommit = min(req.LeaderCommit, req.PrevLogIndex+uint64(len(req.Entries)))
		newCommit = max(newCommit, commitIndex)
	}
	return newCommit, true, nil
}

// entryOverhead acota lo que ocupa una entrada en el mensaje además de su
// comando: índice, término, tipo y las longitudes que añade Protobuf.
const entryOverhead = 48

// entrySize acota lo que ocupa e en un AppendEntries.
func entrySize(e Entry) int { return len(e.Command) + entryOverhead }

// fitEntries devuelve las primeras entradas de entries que caben en maxBytes.
// La primera se incluye siempre: sin ella, el seguidor no avanzaría.
func fitEntries(entries []Entry, maxBytes int) []Entry {
	size := 0
	for i, e := range entries {
		size += entrySize(e)
		if i > 0 && size > maxBytes {
			return entries[:i]
		}
	}
	return entries
}

// nextAfterReject devuelve el índice desde el que el líder reintenta con un
// seguidor que rechazó un envío que empezaba en next. lastLog es el último
// índice del log del seguidor, que viene en el rechazo.
//
// Un seguidor atrasado se pone al día en el siguiente envío; uno con entradas
// que el líder no tiene retrocede de una en una. Nunca baja de 1.
func nextAfterReject(next, lastLog uint64) uint64 {
	return max(min(next-1, lastLog+1), 1)
}

// commitIndexFor devuelve el índice confirmado del líder tras conocer los
// índices replicados matchIndex, uno por nodo del grupo e incluido el propio
// líder (su último índice). quorum es el tamaño de una mayoría.
//
// Un índice N se confirma si una mayoría tiene el log hasta N y la entrada N
// es del término actual del líder. La segunda condición impide confirmar por
// recuento una entrada de un término anterior: un nodo que no la tiene podría
// ganar una elección y sobrescribirla. Esas entradas se confirman después, de
// forma indirecta, al confirmarse una posterior del término actual. El
// resultado nunca es menor que commitIndex.
func commitIndexFor(matchIndex []uint64, quorum int, commitIndex, currentTerm uint64, l logStore) uint64 {
	if quorum < 1 || len(matchIndex) < quorum {
		return commitIndex
	}
	sorted := slices.Sorted(slices.Values(matchIndex))
	slices.Reverse(sorted)
	n := sorted[quorum-1] // el mayor índice que tienen al menos quorum nodos
	if n <= commitIndex {
		return commitIndex
	}
	if term, ok := l.Term(n); !ok || term != currentTerm {
		return commitIndex
	}
	return n
}
