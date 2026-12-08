package raft

import (
	"context"
	"errors"
)

// AppendEntriesRequest es el mensaje con el que el líder replica su log y
// afirma su autoridad. Sin entradas sirve de latido.
//
// El receptor solo acepta Entries si su log tiene en PrevLogIndex una entrada
// del término PrevLogTerm. Si es así, su log coincide con el del líder hasta
// ese índice.
type AppendEntriesRequest struct {
	Term         uint64  // término del líder
	LeaderID     NodeID  // líder que envía
	PrevLogIndex uint64  // índice de la entrada que precede a Entries
	PrevLogTerm  uint64  // término de la entrada PrevLogIndex
	Entries      []Entry // entradas a partir de PrevLogIndex+1; vacío en un latido
	LeaderCommit uint64  // índice confirmado del líder
}

// AppendEntriesResponse es la respuesta a un AppendEntriesRequest.
type AppendEntriesResponse struct {
	Term    uint64 // término actual del receptor, para que un líder atrasado se retire
	Success bool   // true si el receptor tiene ahora las entradas hasta PrevLogIndex+len(Entries)
	LastLog uint64 // último índice del log del receptor; tras un rechazo, indica desde dónde reintentar
}

// ErrUnreachable indica que el mensaje no llegó a su destino o que la
// respuesta no volvió. Quien envía no sabe si el destino lo procesó.
var ErrUnreachable = errors.New("raft: nodo inalcanzable")

// Transport envía mensajes a otros nodos del grupo y espera su respuesta.
// Cada llamada termina cuando llega la respuesta, cuando ctx vence o con
// ErrUnreachable. No reintenta: los reintentos los decide el algoritmo. Sus
// métodos son seguros para varias goroutines.
type Transport interface {
	RequestVote(ctx context.Context, to NodeID, req RequestVoteRequest) (RequestVoteResponse, error)
	PreVote(ctx context.Context, to NodeID, req PreVoteRequest) (PreVoteResponse, error)
	AppendEntries(ctx context.Context, to NodeID, req AppendEntriesRequest) (AppendEntriesResponse, error)
}

// Handler atiende los mensajes que llegan a un nodo. El transporte llama a
// sus métodos desde varias goroutines a la vez.
type Handler interface {
	HandleRequestVote(ctx context.Context, req RequestVoteRequest) (RequestVoteResponse, error)
	HandlePreVote(ctx context.Context, req PreVoteRequest) (PreVoteResponse, error)
	HandleAppendEntries(ctx context.Context, req AppendEntriesRequest) (AppendEntriesResponse, error)
}
