package raft

import (
	"context"
	"errors"
	"net"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	raftv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/raft/v1"
)

// grpcNode es un nodo de prueba servido por gRPC en 127.0.0.1.
type grpcNode struct {
	node  *Node
	fsm   *recordFSM
	addr  string
	srv   *grpc.Server
	trans *GRPCTransport
}

// startGRPCCluster arranca size nodos que se comunican por gRPC en
// 127.0.0.1, cada uno con su puerto, y los detiene al acabar la prueba.
func startGRPCCluster(t *testing.T, size int) map[NodeID]*grpcNode {
	t.Helper()
	return startGRPCClusterWith(t, size, testConfig)
}

// defaultTimeouts es la configuración con los plazos por defecto. Los de
// testConfig, cinco veces más cortos, no bastan para enviar 1 MiB en una
// máquina lenta.
func defaultTimeouts(id NodeID, peers []NodeID, dir string) Config {
	cfg := DefaultConfig(id, peers, dir)
	cfg.Logger = discardLogger
	return cfg
}

// startGRPCClusterWith hace lo mismo con la configuración que da config.
func startGRPCClusterWith(t *testing.T, size int, config func(NodeID, []NodeID, string) Config) map[NodeID]*grpcNode {
	t.Helper()
	ids := make([]NodeID, size)
	lis := make(map[NodeID]net.Listener, size)
	addrs := make(map[NodeID]string, size)
	for i := range ids {
		ids[i] = NodeID("n" + string(rune('1'+i)))
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lis[ids[i]], addrs[ids[i]] = l, l.Addr().String()
	}
	nodes := make(map[NodeID]*grpcNode, size)
	for _, id := range ids {
		peers := map[NodeID]string{}
		var peerIDs []NodeID
		for _, other := range ids {
			if other != id {
				peers[other] = addrs[other]
				peerIDs = append(peerIDs, other)
			}
		}
		trans, err := NewGRPCTransport(peers)
		if err != nil {
			t.Fatal(err)
		}
		fsm := &recordFSM{node: id}
		node, err := NewNode(config(id, peerIDs, t.TempDir()), fsm, trans, NewStateStore(t.TempDir()))
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer()
		NewGRPCServer(node, node).Register(srv)
		go srv.Serve(lis[id])
		nodes[id] = &grpcNode{node: node, fsm: fsm, addr: addrs[id], srv: srv, trans: trans}
	}
	for _, n := range nodes {
		n.node.Start()
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.node.Stop()
			n.srv.Stop()
			n.trans.Close()
		}
	})
	return nodes
}

func waitGRPCLeader(t *testing.T, nodes map[NodeID]*grpcNode) NodeID {
	t.Helper()
	var leader NodeID
	waitFor(t, leaderWait, "un líder", func() bool {
		for id, n := range nodes {
			if n.node.Status().Role == Leader {
				leader = id
				return true
			}
		}
		return false
	})
	return leader
}

func TestGRPC_FiveNodes_ElectReplicateAndApply(t *testing.T) {
	nodes := startGRPCCluster(t, 5)
	leader := waitGRPCLeader(t, nodes)

	for _, cmd := range []string{"a", "b"} {
		if _, err := nodes[leader].node.Propose(context.Background(), []byte(cmd)); err != nil {
			t.Fatalf("Propose(%s): %v", cmd, err)
		}
	}
	waitFor(t, 3*time.Second, "los cinco aplican a y b", func() bool {
		for _, n := range nodes {
			if !reflect.DeepEqual(n.fsm.commands(), []string{"a", "b"}) {
				return false
			}
		}
		return true
	})
}

func TestGRPC_ProposeOnFollower_ReturnsNotLeaderWithLeader(t *testing.T) {
	nodes := startGRPCCluster(t, 3)
	leader := waitGRPCLeader(t, nodes)
	var follower NodeID
	for id := range nodes {
		if id != leader {
			follower = id
			break
		}
	}
	waitFor(t, 3*time.Second, "el seguidor conoce al líder", func() bool {
		return nodes[follower].node.Status().Leader == leader
	})

	conn, err := grpc.NewClient("passthrough:///"+nodes[follower].addr, grpcTestDialOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := raftv1.NewRaftClient(conn).Propose(ctx, &raftv1.ProposeRequest{Command: []byte("x")})
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if resp.GetStatus() != raftv1.ProposeStatus_PROPOSE_STATUS_NOT_LEADER || NodeID(resp.GetLeaderId()) != leader {
		t.Fatalf("respuesta = %v; se esperaba NOT_LEADER con el líder %s", resp, leader)
	}

	conn2, err := grpc.NewClient("passthrough:///"+nodes[leader].addr, grpcTestDialOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	defer conn2.Close()
	resp, err = raftv1.NewRaftClient(conn2).Propose(ctx, &raftv1.ProposeRequest{Command: []byte("x")})
	if err != nil || resp.GetStatus() != raftv1.ProposeStatus_PROPOSE_STATUS_OK || resp.GetIndex() == 0 {
		t.Fatalf("Propose en el líder = %v, %v; se esperaba OK con índice", resp, err)
	}
}

func TestGRPCTransport_PeerDown_ReturnsErrUnreachable(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // nadie escucha en addr

	trans, err := NewGRPCTransport(map[NodeID]string{"n2": addr})
	if err != nil {
		t.Fatal(err)
	}
	defer trans.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	_, err = trans.AppendEntries(ctx, "n2", AppendEntriesRequest{Term: 1, LeaderID: "n1"})
	if !errors.Is(err, ErrUnreachable) {
		t.Fatalf("AppendEntries = %v; se esperaba ErrUnreachable", err)
	}
	// Sin esperar a que la conexión esté lista, el error llega enseguida y
	// no al vencer el plazo.
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Fatalf("tardó %v en fallar", took)
	}
}

func TestGRPCTransport_UnknownPeer_ReturnsErrUnreachable(t *testing.T) {
	trans, err := NewGRPCTransport(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := trans.RequestVote(context.Background(), "n9", RequestVoteRequest{}); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("RequestVote = %v; se esperaba ErrUnreachable", err)
	}
}

// slowHandler no responde hasta que vence el contexto de la petición.
type slowHandler struct{ fakePeer }

func (*slowHandler) HandleAppendEntries(ctx context.Context, _ AppendEntriesRequest) (AppendEntriesResponse, error) {
	<-ctx.Done()
	return AppendEntriesResponse{}, ctx.Err()
}

func TestGRPCTransport_DeadlineExpires_ReturnsContextError(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	NewGRPCServer(&slowHandler{}, nil).Register(srv)
	go srv.Serve(l)
	defer srv.Stop()

	trans, err := NewGRPCTransport(map[NodeID]string{"n2": l.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer trans.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := trans.AppendEntries(ctx, "n2", AppendEntriesRequest{Term: 1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AppendEntries = %v; se esperaba DeadlineExceeded", err)
	}
}

// lateCtx es un contexto cuyo plazo ya pasó pero cuyo temporizador aún no lo
// ha marcado: Err sigue devolviendo nil.
type lateCtx struct{ context.Context }

func (lateCtx) Deadline() (time.Time, bool) { return time.Now().Add(-time.Millisecond), true }
func (lateCtx) Err() error                  { return nil }

func TestUnreachable_DeadlinePassedBeforeContextNotices_ReturnsDeadlineExceeded(t *testing.T) {
	err := unreachable(lateCtx{context.Background()}, "n2", errors.New("stream terminated by RST_STREAM"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unreachable = %v; se esperaba DeadlineExceeded", err)
	}
}

func TestUnreachable_DeadlineAhead_ReturnsErrUnreachable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := unreachable(ctx, "n2", errors.New("connection refused")); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("unreachable = %v; se esperaba ErrUnreachable", err)
	}
}

func TestEntriesProto_RoundTrip_KeepsEntries(t *testing.T) {
	in := []Entry{{Index: 1, Term: 1, Type: EntryNoop}, {Index: 2, Term: 1, Type: EntryCommand, Command: []byte("x")}}
	if out := entriesFromProto(entriesToProto(in)); !reflect.DeepEqual(out, in) {
		t.Fatalf("ida y vuelta = %+v; se esperaba %+v", out, in)
	}
}

func grpcTestDialOptions() []grpc.DialOption {
	return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
}

// El transporte rechaza un mensaje mayor que su límite, así que 64 entradas
// grandes no pueden viajar juntas: el seguidor recibiría siempre el mismo
// envío imposible.
func TestGRPC_FollowerMissedLargeEntries_CatchesUp(t *testing.T) {
	nodes := startGRPCClusterWith(t, 3, defaultTimeouts)
	leader := waitGRPCLeader(t, nodes)
	var behind *grpcNode
	for id, n := range nodes {
		if id != leader {
			behind = n
		}
	}
	behind.srv.Stop()
	const count = 64
	cmd := make([]byte, 100<<10) // 64 × 100 KiB son 6,4 MiB; gRPC admite 4
	for i := range count {
		if _, err := nodes[leader].node.Propose(t.Context(), cmd); err != nil {
			t.Fatalf("Propose %d: %v", i, err)
		}
	}
	lis, err := net.Listen("tcp", behind.addr)
	if err != nil {
		t.Fatal(err)
	}
	behind.srv = grpc.NewServer()
	NewGRPCServer(behind.node, behind.node).Register(behind.srv)
	go behind.srv.Serve(lis)
	waitFor(t, 10*time.Second, "el nodo que vuelve aplica las 64 entradas", func() bool {
		return len(behind.fsm.commands()) == count
	})
}

// Un comando que no cabe en un mensaje se rechaza antes de llegar al log: si
// llegara, ningún seguidor podría recibirlo y el líder perdería su mayoría.
func TestGRPC_CommandTooLarge_RejectedAndLeaderKept(t *testing.T) {
	nodes := startGRPCClusterWith(t, 3, defaultTimeouts)
	leader := nodes[waitGRPCLeader(t, nodes)].node
	term := leader.Status().Term
	max := leader.cfg.MaxAppendBytes - entryOverhead
	if _, err := leader.Propose(t.Context(), make([]byte, max+1)); !errors.Is(err, ErrCommandTooLarge) {
		t.Fatalf("Propose de %d bytes: %v; quiero ErrCommandTooLarge", max+1, err)
	}
	if _, err := leader.Propose(t.Context(), make([]byte, max)); err != nil {
		t.Fatalf("Propose de %d bytes: %v", max, err)
	}
	if st := leader.Status(); st.Role != Leader || st.Term != term {
		t.Errorf("papel %s en el término %d; quiero líder en el %d", st.Role, st.Term, term)
	}
}
