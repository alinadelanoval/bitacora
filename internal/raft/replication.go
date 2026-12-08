package raft

import "fmt"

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

// nextAfterReject devuelve el índice desde el que el líder reintenta con un
// seguidor que rechazó un envío que empezaba en next. lastLog es el último
// índice del log del seguidor, que viene en el rechazo.
//
// Un seguidor atrasado se pone al día en el siguiente envío; uno con entradas
// que el líder no tiene retrocede de una en una. Nunca baja de 1.
func nextAfterReject(next, lastLog uint64) uint64 {
	return max(min(next-1, lastLog+1), 1)
}
