package raft

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	raftv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/raft/v1"
)

// Proposer acepta comandos para el log. Node lo implementa.
type Proposer interface {
	Propose(ctx context.Context, cmd []byte) (Result, error)
}

// GRPCServer atiende el servicio interno Raft: convierte cada petición gRPC
// en la llamada correspondiente del Handler, y Propose en una llamada al
// Proposer. Es seguro para varias goroutines si lo son el Handler y el
// Proposer.
type GRPCServer struct {
	raftv1.UnimplementedRaftServer
	h Handler
	p Proposer
}

// NewGRPCServer devuelve un GRPCServer que entrega los mensajes a h y las
// propuestas a p. Si p es nil, Propose devuelve el código Unimplemented.
func NewGRPCServer(h Handler, p Proposer) *GRPCServer {
	return &GRPCServer{h: h, p: p}
}

// Register registra el servicio en s.
func (s *GRPCServer) Register(gs *grpc.Server) {
	raftv1.RegisterRaftServer(gs, s)
}

// rpcError traduce un error del nodo a un estado gRPC. Un nodo que no puede
// atender (detenido o sin almacenamiento) responde Unavailable, que el
// emisor trata como un par inalcanzable.
func rpcError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Unavailable, err.Error())
}

// RequestVote atiende una petición de voto.
func (s *GRPCServer) RequestVote(ctx context.Context, req *raftv1.RequestVoteRequest) (*raftv1.RequestVoteResponse, error) {
	resp, err := s.h.HandleRequestVote(ctx, RequestVoteRequest{
		Term: req.GetTerm(), CandidateID: NodeID(req.GetCandidateId()),
		LastLogIndex: req.GetLastLogIndex(), LastLogTerm: req.GetLastLogTerm(),
	})
	if err != nil {
		return nil, rpcError(err)
	}
	return &raftv1.RequestVoteResponse{Term: resp.Term, VoteGranted: resp.VoteGranted}, nil
}

// PreVote atiende un pre-voto.
func (s *GRPCServer) PreVote(ctx context.Context, req *raftv1.PreVoteRequest) (*raftv1.PreVoteResponse, error) {
	resp, err := s.h.HandlePreVote(ctx, PreVoteRequest{
		Term: req.GetTerm(), CandidateID: NodeID(req.GetCandidateId()),
		LastLogIndex: req.GetLastLogIndex(), LastLogTerm: req.GetLastLogTerm(),
	})
	if err != nil {
		return nil, rpcError(err)
	}
	return &raftv1.PreVoteResponse{Term: resp.Term, Granted: resp.Granted}, nil
}

// AppendEntries atiende un AppendEntries.
func (s *GRPCServer) AppendEntries(ctx context.Context, req *raftv1.AppendEntriesRequest) (*raftv1.AppendEntriesResponse, error) {
	resp, err := s.h.HandleAppendEntries(ctx, AppendEntriesRequest{
		Term: req.GetTerm(), LeaderID: NodeID(req.GetLeaderId()),
		PrevLogIndex: req.GetPrevLogIndex(), PrevLogTerm: req.GetPrevLogTerm(),
		Entries: entriesFromProto(req.GetEntries()), LeaderCommit: req.GetLeaderCommit(),
	})
	if err != nil {
		return nil, rpcError(err)
	}
	return &raftv1.AppendEntriesResponse{Term: resp.Term, Success: resp.Success, LastLog: resp.LastLog}, nil
}

// Propose entrega un comando al Proposer. No ser el líder y no saber si el
// comando se aplicará son resultados del protocolo y van en el estado de la
// respuesta; los demás errores, en el estado gRPC.
func (s *GRPCServer) Propose(ctx context.Context, req *raftv1.ProposeRequest) (*raftv1.ProposeResponse, error) {
	if s.p == nil {
		return nil, status.Error(codes.Unimplemented, "este nodo no acepta propuestas")
	}
	res, err := s.p.Propose(ctx, req.GetCommand())
	var nl *NotLeaderError
	switch {
	case err == nil:
		return &raftv1.ProposeResponse{Status: raftv1.ProposeStatus_PROPOSE_STATUS_OK, Index: res.Index}, nil
	case errors.As(err, &nl):
		return &raftv1.ProposeResponse{Status: raftv1.ProposeStatus_PROPOSE_STATUS_NOT_LEADER, LeaderId: string(nl.Leader)}, nil
	case errors.Is(err, ErrResultUnknown):
		return &raftv1.ProposeResponse{Status: raftv1.ProposeStatus_PROPOSE_STATUS_RESULT_UNKNOWN, Index: res.Index}, nil
	default:
		return nil, rpcError(err)
	}
}
