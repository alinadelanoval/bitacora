package raft

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	raftv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/raft/v1"
)

// GRPCTransport es un Transport que envía los mensajes por el servicio
// interno Raft sobre gRPC, con una conexión por par.
//
// gRPC no decide nada del algoritmo: los reintentos configurables y la
// configuración de servicio que pudiera llegar del resolvedor están
// desactivados, las llamadas no esperan a que la conexión esté lista y cada
// dirección se usa tal cual, sin resolución ni balanceo. Una llamada que no
// recibe respuesta devuelve ErrUnreachable, o el error de ctx si este venció,
// y el algoritmo decide si vuelve a enviar.
type GRPCTransport struct {
	conns   map[NodeID]*grpc.ClientConn
	clients map[NodeID]raftv1.RaftClient
}

// NewGRPCTransport crea un GRPCTransport hacia los pares de peers (nodo →
// dirección host:puerto). No abre conexiones: cada una se establece con la
// primera llamada a ese par y se restablece sola si se cae. Close las cierra.
// opts se añaden a cada conexión; bitacorad pasa ahí el token de clúster.
func NewGRPCTransport(peers map[NodeID]string, opts ...grpc.DialOption) (*GRPCTransport, error) {
	t := &GRPCTransport{
		conns:   make(map[NodeID]*grpc.ClientConn, len(peers)),
		clients: make(map[NodeID]raftv1.RaftClient, len(peers)),
	}
	for id, addr := range peers {
		// passthrough entrega la dirección al transporte sin resolverla, así
		// que no hay varias direcciones entre las que elegir.
		conn, err := grpc.NewClient("passthrough:///"+addr, append([]grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDisableRetry(),
			grpc.WithDisableServiceConfig(),
		}, opts...)...)
		if err != nil {
			t.Close()
			return nil, fmt.Errorf("raft: cliente gRPC para %s (%s): %w", id, addr, err)
		}
		t.conns[id] = conn
		t.clients[id] = raftv1.NewRaftClient(conn)
	}
	return t, nil
}

// Close cierra las conexiones con todos los pares.
func (t *GRPCTransport) Close() error {
	var errs []error
	for _, c := range t.conns {
		errs = append(errs, c.Close())
	}
	return errors.Join(errs...)
}

func (t *GRPCTransport) client(to NodeID) (raftv1.RaftClient, error) {
	c, ok := t.clients[to]
	if !ok {
		return nil, fmt.Errorf("%w: %s no es un par conocido", ErrUnreachable, to)
	}
	return c, nil
}

// unreachable traduce el error de una llamada gRPC al del Transport: el error
// de ctx si su plazo ya pasó o se canceló, y ErrUnreachable en otro caso.
func unreachable(ctx context.Context, to NodeID, err error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// El servidor recibe el plazo de la llamada y la corta al vencer; ese
	// corte puede llegar antes de que el temporizador de ctx marque el plazo
	// como vencido. gRPC lo reconoce mirando el reloj, y aquí se hace igual.
	if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
		return context.DeadlineExceeded
	}
	return fmt.Errorf("%w: %s: %w", ErrUnreachable, to, err)
}

// RequestVote envía una petición de voto a to.
func (t *GRPCTransport) RequestVote(ctx context.Context, to NodeID, req RequestVoteRequest) (RequestVoteResponse, error) {
	c, err := t.client(to)
	if err != nil {
		return RequestVoteResponse{}, err
	}
	resp, err := c.RequestVote(ctx, &raftv1.RequestVoteRequest{
		Term: req.Term, CandidateId: string(req.CandidateID),
		LastLogIndex: req.LastLogIndex, LastLogTerm: req.LastLogTerm,
	})
	if err != nil {
		return RequestVoteResponse{}, unreachable(ctx, to, err)
	}
	return RequestVoteResponse{Term: resp.GetTerm(), VoteGranted: resp.GetVoteGranted()}, nil
}

// PreVote envía un pre-voto a to.
func (t *GRPCTransport) PreVote(ctx context.Context, to NodeID, req PreVoteRequest) (PreVoteResponse, error) {
	c, err := t.client(to)
	if err != nil {
		return PreVoteResponse{}, err
	}
	resp, err := c.PreVote(ctx, &raftv1.PreVoteRequest{
		Term: req.Term, CandidateId: string(req.CandidateID),
		LastLogIndex: req.LastLogIndex, LastLogTerm: req.LastLogTerm,
	})
	if err != nil {
		return PreVoteResponse{}, unreachable(ctx, to, err)
	}
	return PreVoteResponse{Term: resp.GetTerm(), Granted: resp.GetGranted()}, nil
}

// AppendEntries envía un AppendEntries a to.
func (t *GRPCTransport) AppendEntries(ctx context.Context, to NodeID, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	c, err := t.client(to)
	if err != nil {
		return AppendEntriesResponse{}, err
	}
	resp, err := c.AppendEntries(ctx, &raftv1.AppendEntriesRequest{
		Term: req.Term, LeaderId: string(req.LeaderID),
		PrevLogIndex: req.PrevLogIndex, PrevLogTerm: req.PrevLogTerm,
		Entries: entriesToProto(req.Entries), LeaderCommit: req.LeaderCommit,
	})
	if err != nil {
		return AppendEntriesResponse{}, unreachable(ctx, to, err)
	}
	return AppendEntriesResponse{Term: resp.GetTerm(), Success: resp.GetSuccess(), LastLog: resp.GetLastLog()}, nil
}

func entriesToProto(es []Entry) []*raftv1.Entry {
	if len(es) == 0 {
		return nil
	}
	out := make([]*raftv1.Entry, len(es))
	for i, e := range es {
		out[i] = &raftv1.Entry{Index: e.Index, Term: e.Term, Type: raftv1.EntryType(e.Type), Command: e.Command}
	}
	return out
}

func entriesFromProto(es []*raftv1.Entry) []Entry {
	if len(es) == 0 {
		return nil
	}
	out := make([]Entry, len(es))
	for i, e := range es {
		out[i] = Entry{Index: e.GetIndex(), Term: e.GetTerm(), Type: EntryType(e.GetType()), Command: e.GetCommand()}
		if out[i].Type == EntryNoop {
			out[i].Command = nil
		}
	}
	return out
}
