package raft

import (
	"context"
	"errors"
)

// AppendEntriesRequest es el mensaje periódico con el que el líder afirma su
// autoridad. En esta versión no lleva entradas: solo sirve de latido.
type AppendEntriesRequest struct {
	Term     uint64 // término del líder
	LeaderID NodeID // líder que envía el latido
}

// AppendEntriesResponse es la respuesta a un AppendEntriesRequest.
type AppendEntriesResponse struct {
	Term    uint64 // término actual del receptor, para que un líder atrasado se retire
	Success bool   // false si el receptor tiene un término mayor que el del líder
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
