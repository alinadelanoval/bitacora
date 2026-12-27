package replica

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"testing"

	"google.golang.org/grpc"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

// leaderClient responde como el servicio Replication de una líder, sin red, y
// anota las llamadas que recibe.
type leaderClient struct {
	pb.ReplicationClient
	leader *Partition
	calls  []string
}

func (c *leaderClient) OffsetForLeaderEpoch(_ context.Context, req *pb.OffsetForLeaderEpochRequest, _ ...grpc.CallOption) (*pb.OffsetForLeaderEpochResponse, error) {
	c.calls = append(c.calls, fmt.Sprintf("época %d", req.GetLeaderEpoch()))
	if err := c.leader.CheckLeaderEpoch(req.GetCurrentLeaderEpoch()); err != nil {
		return &pb.OffsetForLeaderEpochResponse{Error: pb.ErrorCode_ERROR_CODE_NOT_LEADER, LeaderEpoch: -1, EndOffset: -1}, nil
	}
	e, end, err := c.leader.EndOffsetForEpoch(req.GetLeaderEpoch())
	if err != nil {
		return nil, err
	}
	return &pb.OffsetForLeaderEpochResponse{LeaderEpoch: e, EndOffset: end}, nil
}

var errNoStream = errors.New("sin stream")

func (c *leaderClient) ReplicaFetch(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[pb.ReplicaFetchRequest, pb.ReplicaFetchResponse], error) {
	c.calls = append(c.calls, "copia")
	return nil, errNoStream
}

// run es un tramo de lotes de un registro escritos en una época.
type run struct {
	epoch int32
	n     int
}

func openLogWith(t *testing.T, name string, runs ...run) storage.Log {
	t.Helper()
	l, err := storage.Open(storage.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	for _, r := range runs {
		write(t, l, name, r)
	}
	return l
}

func write(t *testing.T, l storage.Log, name string, r run) {
	t.Helper()
	for range r.n {
		v := fmt.Sprintf("%s-e%d-%d", name, r.epoch, l.LogEndOffset())
		if _, err := l.AppendAsLeader(context.Background(), batch(t, v), r.epoch); err != nil {
			t.Fatal(err)
		}
	}
}

// follow prepara la copia de log desde una líder con leaderLog en la época
// epoch.
func follow(log, leaderLog storage.Log, epoch int32) (*fetcher, *leaderClient) {
	c := &leaderClient{leader: NewLeader(leaderLog, epoch)}
	return &fetcher{k: key{"pedidos", 0}, node: "n2", leader: "n1", epoch: epoch, log: log, client: c,
		logger: slog.New(slog.DiscardHandler)}, c
}

func contents(t *testing.T, l storage.Log) []byte {
	t.Helper()
	r, err := l.Read(context.Background(), 0, 1<<24, storage.ReadUncommitted)
	if err != nil {
		t.Fatal(err)
	}
	return r.Batches
}

func TestFetcherAlign_CutsWhereTheLogsDiverge(t *testing.T) {
	// El valor de cada registro lleva su época y su offset: el contenido de los
	// dos logs solo coincide donde coinciden las dos cosas.
	for _, c := range []struct {
		name             string
		follower, leader []run
		hw               int64 // de la seguidora
		leo              int64 // tras alinear
		asks             int
	}{
		{"log vacío", nil, []run{{1, 3}}, 0, 0, 0},
		{"va por detrás", []run{{1, 2}}, []run{{1, 3}, {2, 1}}, 1, 2, 1},
		{"escribió sola tras la última copia", []run{{1, 5}}, []run{{1, 4}, {2, 2}}, 2, 4, 1},
		{"la líder aún no ha escrito en su época", []run{{1, 5}}, []run{{1, 3}}, 2, 3, 1},
		{"tiene una época que la líder no conoce", []run{{1, 2}, {2, 3}}, []run{{1, 4}, {3, 2}}, 1, 2, 1},
		{"cada una tiene una época que la otra no", []run{{1, 2}, {4, 4}}, []run{{1, 2}, {2, 2}, {5, 1}}, 2, 2, 2},
		{"épocas alternas", []run{{1, 1}, {3, 2}, {5, 2}}, []run{{1, 1}, {2, 1}, {4, 2}, {6, 1}}, 1, 1, 3},
		{"la líder no tiene nada", []run{{1, 3}}, nil, 0, 0, 1},
		{"ninguna época en común", []run{{1, 3}}, []run{{2, 2}}, 0, 0, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			own, leader := openLogWith(t, "v", c.follower...), openLogWith(t, "v", c.leader...)
			if err := own.SetHighWatermark(c.hw); err != nil {
				t.Fatal(err)
			}
			f, client := follow(own, leader, 9)
			if err := f.align(context.Background()); err != nil {
				t.Fatal(err)
			}
			if own.LogEndOffset() != c.leo || len(client.calls) != c.asks {
				t.Errorf("LEO %d tras preguntar %v; se esperaba %d tras %d preguntas", own.LogEndOffset(), client.calls, c.leo, c.asks)
			}
			if !bytes.HasPrefix(contents(t, leader), contents(t, own)) {
				t.Error("el log de la seguidora no es un prefijo del de la líder")
			}
		})
	}
}

// Si la líder no tiene algo que aquí consta como confirmado, no se borra nada
// ni se empieza a copiar.
func TestFetcherSession_LeaderLacksCommitted_KeepsItAndDoesNotCopy(t *testing.T) {
	own, leader := openLogWith(t, "v", run{1, 4}), openLogWith(t, "v", run{1, 2}, run{2, 1})
	if err := own.SetHighWatermark(3); err != nil {
		t.Fatal(err)
	}
	f, client := follow(own, leader, 2)
	if err := f.session(context.Background()); !errors.Is(err, storage.ErrBelowHighWatermark) {
		t.Fatalf("err = %v; se esperaba ErrBelowHighWatermark", err)
	}
	if own.LogEndOffset() != 4 || strings.Contains(strings.Join(client.calls, ","), "copia") {
		t.Fatalf("LEO %d, llamadas %v; se esperaba el log intacto y ninguna copia", own.LogEndOffset(), client.calls)
	}
}

// Una líder que aún sigue en una época anterior no puede responder: su log
// puede cambiar antes de liderar la época de la seguidora.
func TestFetcherSession_LeaderInEarlierEpoch_RetriesWithoutTruncating(t *testing.T) {
	own, leader := openLogWith(t, "v", run{1, 4}), openLogWith(t, "v", run{1, 2})
	f, client := follow(own, leader, 3)
	client.leader = NewLeader(leader, 1)
	if err := f.session(context.Background()); err == nil || errors.Is(err, errNoStream) {
		t.Fatalf("err = %v; se esperaba el rechazo de la líder", err)
	}
	if own.LogEndOffset() != 4 || len(client.calls) != 1 {
		t.Fatalf("LEO %d, llamadas %v; se esperaba el log intacto y una pregunta", own.LogEndOffset(), client.calls)
	}

	client.leader = NewLeader(leader, 3)
	for range 2 { // la segunda sesión ya está alineada
		if err := f.session(context.Background()); !errors.Is(err, errNoStream) {
			t.Fatalf("err = %v; se esperaba llegar a la copia", err)
		}
	}
	if got := strings.Join(client.calls, ", "); got != "época 1, época 1, copia, copia" || own.LogEndOffset() != 2 {
		t.Fatalf("llamadas %q, LEO %d; se esperaba preguntar antes de la primera copia y una sola vez", got, own.LogEndOffset())
	}
}

// Tres réplicas cambian de líder al azar, con copias a medias. Tras alinearse,
// cada seguidora es un prefijo de su líder y conserva todo lo confirmado.
func TestFetcherAlign_RandomLeaderChanges_PrefixOfTheLeaderAndNothingCommittedLost(t *testing.T) {
	ctx := context.Background()
	for seed := range uint64(40) {
		rnd := rand.New(rand.NewPCG(seed, 1))
		logs := make([]storage.Log, 3)
		for i := range logs {
			logs[i] = openLogWith(t, "")
		}
		var committed []byte // lo que han tenido las tres a la vez
		for epoch := int32(1); epoch <= 12; epoch++ {
			lead := rnd.IntN(3)
			leader := logs[lead]
			write(t, leader, fmt.Sprintf("n%d", lead), run{epoch, rnd.IntN(4)})
			aligned := 0
			low := leader.LogEndOffset()
			for i, own := range logs {
				if i == lead || rnd.IntN(3) == 0 { // esta seguidora no llega a copiar
					continue
				}
				f, _ := follow(own, leader, epoch)
				if err := f.align(ctx); err != nil {
					t.Fatalf("semilla %d, época %d, n%d: %v", seed, epoch, i, err)
				}
				if !bytes.HasPrefix(contents(t, leader), contents(t, own)) {
					t.Fatalf("semilla %d, época %d: n%d no es un prefijo de la líder n%d", seed, epoch, i, lead)
				}
				if !bytes.HasPrefix(contents(t, own), committed) {
					t.Fatalf("semilla %d, época %d: n%d perdió registros confirmados", seed, epoch, i)
				}
				for n := rnd.IntN(4); n > 0 && own.LogEndOffset() < leader.LogEndOffset(); n-- {
					r, err := leader.Read(ctx, own.LogEndOffset(), 1, storage.ReadUncommitted)
					if err != nil {
						t.Fatal(err)
					}
					if err := own.AppendAsFollower(ctx, r.Batches); err != nil {
						t.Fatal(err)
					}
				}
				aligned++
				low = min(low, own.LogEndOffset())
			}
			if aligned == 2 && low > leader.HighWatermark() {
				if err := leader.SetHighWatermark(low); err != nil {
					t.Fatal(err)
				}
				r, err := leader.Read(ctx, 0, 1<<24, storage.ReadCommitted)
				if err != nil {
					t.Fatal(err)
				}
				committed = r.Batches
			}
		}
	}
}
