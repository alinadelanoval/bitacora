// Package raft implementa el consenso del grupo de metadatos: elección de
// líder, replicación del log y persistencia. Trata las entradas del log como
// comandos opacos; su significado lo da quien las aplica.
package raft

// NodeID identifica un nodo del grupo, por ejemplo "n1". Coincide con el
// broker_id del contrato.
type NodeID string

// RequestVoteRequest es la petición con la que un candidato pide el voto.
type RequestVoteRequest struct {
	Term         uint64 // término actual del candidato
	CandidateID  NodeID // nodo que pide el voto
	LastLogIndex uint64 // índice de la última entrada del log del candidato
	LastLogTerm  uint64 // término de la última entrada del log del candidato
}

// RequestVoteResponse es la respuesta a una petición de voto.
type RequestVoteResponse struct {
	Term        uint64 // término actual del votante, para que un candidato atrasado se actualice
	VoteGranted bool   // true si el votante concede el voto
}

// PreVoteRequest pregunta si se concedería el voto en Term sin cambiar el
// estado de ningún nodo. Un nodo la envía antes de incrementar su término,
// para no forzar una elección que no puede ganar.
type PreVoteRequest struct {
	Term         uint64 // término que tendría el candidato si se presentara: su término actual + 1
	CandidateID  NodeID
	LastLogIndex uint64
	LastLogTerm  uint64
}

// PreVoteResponse es la respuesta a un pre-voto.
type PreVoteResponse struct {
	Term    uint64 // término actual del votante
	Granted bool   // true si el votante concedería el voto
}

// VoterState es lo que un nodo consulta para decidir un voto: su término
// actual, a quién votó en ese término y la última entrada de su log.
type VoterState struct {
	CurrentTerm  uint64
	VotedFor     NodeID // vacío si todavía no ha votado en CurrentTerm
	LastLogIndex uint64
	LastLogTerm  uint64
}

// logUpToDate indica si un log que termina en (candTerm, candIndex) está al
// menos tan actualizado como uno que termina en (ownTerm, ownIndex).
//
// Si las últimas entradas tienen términos distintos, está más actualizado el
// log cuyo término es mayor, aunque sea más corto. Si los términos coinciden,
// lo está el más largo. Dos logs iguales se consideran actualizados.
func logUpToDate(candTerm, candIndex, ownTerm, ownIndex uint64) bool {
	if candTerm != ownTerm {
		return candTerm > ownTerm
	}
	return candIndex >= ownIndex
}

// decideVote decide una petición de voto y devuelve el estado resultante y la
// respuesta.
//
// Rechaza las peticiones de un término anterior. Un término posterior se
// adopta y deja el voto libre, se conceda o no. El voto se concede si está
// libre o ya se dio a este mismo candidato (una petición repetida), y si el
// log del candidato está al menos tan actualizado como el propio. Así un nodo
// vota como máximo a un candidato por término, y ningún candidato al que le
// falten entradas confirmadas reúne una mayoría.
//
// No hace E/S. Si next difiere de s, quien llama debe persistir next antes de
// enviar la respuesta: un voto que no sobrevive a un reinicio permitiría votar
// dos veces en el mismo término.
func decideVote(s VoterState, req RequestVoteRequest) (next VoterState, resp RequestVoteResponse) {
	next = s
	if req.Term < next.CurrentTerm {
		return next, RequestVoteResponse{Term: next.CurrentTerm}
	}
	if req.Term > next.CurrentTerm {
		next.CurrentTerm = req.Term
		next.VotedFor = ""
	}
	free := next.VotedFor == "" || next.VotedFor == req.CandidateID
	if free && logUpToDate(req.LastLogTerm, req.LastLogIndex, next.LastLogTerm, next.LastLogIndex) {
		next.VotedFor = req.CandidateID
		return next, RequestVoteResponse{Term: next.CurrentTerm, VoteGranted: true}
	}
	return next, RequestVoteResponse{Term: next.CurrentTerm}
}

// decidePreVote decide un pre-voto. A diferencia de decideVote, no devuelve
// estado: no adopta el término, no gasta el voto ni reinicia el plazo de
// elección, de modo que se puede repetir sin efectos.
//
// Concede solo si el término propuesto es posterior al actual, el log del
// candidato está al menos tan actualizado como el propio y no se ha recibido
// nada del líder durante el plazo de elección mínimo. Con la última condición,
// un nodo que vuelve tras quedar aislado no destituye a un líder que sigue
// funcionando. heardFromLeader lo calcula quien llama con un reloj monotónico.
func decidePreVote(s VoterState, req PreVoteRequest, heardFromLeader bool) PreVoteResponse {
	resp := PreVoteResponse{Term: s.CurrentTerm}
	if req.Term <= s.CurrentTerm || heardFromLeader {
		return resp
	}
	resp.Granted = logUpToDate(req.LastLogTerm, req.LastLogIndex, s.LastLogTerm, s.LastLogIndex)
	return resp
}
