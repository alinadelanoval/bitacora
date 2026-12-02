package raft

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// echoHandler responde a todo con el término que recibe y cuenta las llamadas.
type echoHandler struct{ calls atomic.Int64 }

func (h *echoHandler) HandleRequestVote(_ context.Context, req RequestVoteRequest) (RequestVoteResponse, error) {
	h.calls.Add(1)
	return RequestVoteResponse{Term: req.Term, VoteGranted: true}, nil
}

func (h *echoHandler) HandlePreVote(_ context.Context, req PreVoteRequest) (PreVoteResponse, error) {
	h.calls.Add(1)
	return PreVoteResponse{Term: req.Term, Granted: true}, nil
}

func (h *echoHandler) HandleAppendEntries(_ context.Context, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	h.calls.Add(1)
	return AppendEntriesResponse{Term: req.Term, Success: true}, nil
}

func newEchoNetwork() (*MemNetwork, Transport, *echoHandler) {
	net := NewMemNetwork()
	net.Register("n1", &echoHandler{})
	to := &echoHandler{}
	net.Register("n2", to)
	return net, net.Transport("n1"), to
}

func TestMemNetwork_Connected_DeliversAndReturnsResponse(t *testing.T) {
	_, tr, _ := newEchoNetwork()
	resp, err := tr.RequestVote(context.Background(), "n2", RequestVoteRequest{Term: 4, CandidateID: "n1"})
	if err != nil || resp != (RequestVoteResponse{Term: 4, VoteGranted: true}) {
		t.Errorf("respuesta = %+v, %v; quiero {Term:4 VoteGranted:true}, nil", resp, err)
	}
}

func TestMemNetwork_Partitioned_ReturnsUnreachableWithoutDelivering(t *testing.T) {
	net, tr, to := newEchoNetwork()
	net.Partition([]NodeID{"n1"}, []NodeID{"n2"})
	_, err := tr.AppendEntries(context.Background(), "n2", AppendEntriesRequest{Term: 1, LeaderID: "n1"})
	if !errors.Is(err, ErrUnreachable) {
		t.Errorf("error = %v; quiero ErrUnreachable", err)
	}
	if to.calls.Load() != 0 {
		t.Errorf("el destino recibió %d mensajes; quiero 0", to.calls.Load())
	}
	net.Heal()
	if _, err := tr.AppendEntries(context.Background(), "n2", AppendEntriesRequest{Term: 1, LeaderID: "n1"}); err != nil {
		t.Errorf("tras Heal, error = %v; quiero nil", err)
	}
}

func TestMemNetwork_Isolated_ReturnsUnreachable(t *testing.T) {
	net, tr, _ := newEchoNetwork()
	net.Isolate("n2")
	if _, err := tr.PreVote(context.Background(), "n2", PreVoteRequest{Term: 2}); !errors.Is(err, ErrUnreachable) {
		t.Errorf("error = %v; quiero ErrUnreachable", err)
	}
}

func TestMemNetwork_UnknownNode_ReturnsUnreachable(t *testing.T) {
	_, tr, _ := newEchoNetwork()
	if _, err := tr.PreVote(context.Background(), "n9", PreVoteRequest{Term: 2}); !errors.Is(err, ErrUnreachable) {
		t.Errorf("error = %v; quiero ErrUnreachable", err)
	}
}

func TestMemNetwork_DropAll_LosesEveryMessage(t *testing.T) {
	net, tr, to := newEchoNetwork()
	net.SetDropRate(1)
	for range 20 {
		if _, err := tr.RequestVote(context.Background(), "n2", RequestVoteRequest{Term: 1}); !errors.Is(err, ErrUnreachable) {
			t.Fatalf("error = %v; quiero ErrUnreachable", err)
		}
	}
	if to.calls.Load() != 0 {
		t.Errorf("el destino recibió %d mensajes; quiero 0", to.calls.Load())
	}
}

func TestMemNetwork_Delay_WaitsAndRespectsContext(t *testing.T) {
	net, tr, _ := newEchoNetwork()
	net.SetDelay(20*time.Millisecond, 20*time.Millisecond)

	start := time.Now()
	if _, err := tr.RequestVote(context.Background(), "n2", RequestVoteRequest{Term: 1}); err != nil {
		t.Fatalf("error = %v", err)
	}
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Errorf("ida y vuelta en %v; quiero al menos 40ms", elapsed)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	if _, err := tr.RequestVote(ctx, "n2", RequestVoteRequest{Term: 1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error = %v; quiero context.DeadlineExceeded", err)
	}
}
