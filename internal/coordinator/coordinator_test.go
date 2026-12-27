package coordinator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/group"
	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
)

// fakeLog es un log de metadatos de un solo nodo: aplica cada comando en
// cuanto se propone. before, si no es nil, se ejecuta antes de aplicar.
type fakeLog struct {
	mu       sync.Mutex
	fsm      *metadata.FSM
	index    uint64
	entries  int // comandos de grupo propuestos
	follower bool
	before   func()
}

func (l *fakeLog) Current() *metadata.Image                  { return l.fsm.Current() }
func (l *fakeLog) Watch(ctx context.Context) <-chan struct{} { return l.fsm.Watch(ctx) }
func (l *fakeLog) IsController() bool                        { return !l.follower }
func (l *fakeLog) Propose(_ context.Context, c metadata.Command) error {
	if b := l.before; b != nil {
		l.before = nil
		b()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	b, err := metadata.Encode(c)
	if err != nil {
		return err
	}
	l.index++
	l.entries++
	if err, ok := l.fsm.Apply(raft.CommittedEntry{Index: l.index, Term: 1, Command: b}).(error); ok {
		return err
	}
	return nil
}

// bench es un coordinador sobre un fakeLog con el tema «t», de 4 particiones,
// y un reloj que solo avanza cuando lo dice la prueba.
type bench struct {
	*Coordinator
	t    *testing.T
	log  *fakeLog
	at   time.Time
	term uint64
}

func newBench(t *testing.T) *bench {
	t.Helper()
	b := &bench{t: t, log: &fakeLog{fsm: metadata.NewFSM()}, at: time.Unix(1000, 0), term: 1}
	ctx := context.Background()
	parts := make([]metadata.PartitionAssignment, 4)
	for i := range parts {
		parts[i].Replicas = []string{"n1"}
	}
	for _, c := range []metadata.Command{
		metadata.RegisterBroker{Node: "n1", Addr: "a", Incarnation: "i"},
		metadata.CreateTopic{RequestID: "r", Topic: "t", Partitions: parts},
	} {
		if err := b.log.Propose(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	b.log.entries = 0
	b.restart()
	return b
}

// restart sustituye el coordinador por el de un controlador nuevo, que solo
// tiene lo que hay en los metadatos.
func (b *bench) restart() {
	b.Coordinator = New(DefaultConfig(), b.log, func() raft.Status { return raft.Status{ID: "n1", Term: b.term} },
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	b.now = func() time.Time { return b.at }
}

func (b *bench) beat(member string, epoch int32, owned ...int32) Assignment {
	b.t.Helper()
	var topics []string
	if epoch == EpochJoin {
		topics = []string{"t"}
	}
	a, err := b.Heartbeat(context.Background(), "g", member, epoch, topics, parts(owned...))
	if err != nil {
		b.t.Fatalf("latido de %s con la época %d: %v", member, epoch, err)
	}
	return a
}

func (b *bench) members() (ids []string) {
	for _, m := range b.log.Current().Group("g").State.Members {
		ids = append(ids, m.ID)
	}
	return ids
}

func (b *bench) expectMembers(want ...string) {
	b.t.Helper()
	if got := b.members(); !slices.Equal(got, want) {
		b.t.Fatalf("miembros %v; se esperaba %v", got, want)
	}
}

func parts(idx ...int32) (out []group.Partition) {
	for _, i := range idx {
		out = append(out, group.Partition{Topic: "t", Index: i})
	}
	return out
}

func TestHeartbeat_NothingChanges_WritesNothingToTheLog(t *testing.T) {
	b := newBench(t)
	a := b.beat("c1", EpochJoin)
	if !slices.Equal(a.Usable, parts(0, 1, 2, 3)) || a.MemberEpoch != 1 {
		t.Fatalf("primera asignación: %+v", a)
	}
	for range 20 {
		b.beat("c1", 1, 0, 1, 2, 3)
	}
	if b.log.entries != 1 {
		t.Fatalf("%d entradas en el log; se esperaba solo la de entrar", b.log.entries)
	}
}

func TestHeartbeat_InvalidRequest_Rejected(t *testing.T) {
	b := newBench(t)
	for name, c := range map[string]struct {
		group, member string
		epoch         int32
		topics        []string
	}{
		"grupo con barra":  {"a/b", "c1", 0, []string{"t"}},
		"grupo largo":      {strings.Repeat("g", 65), "c1", 0, []string{"t"}},
		"sin miembro":      {"g", "", 0, []string{"t"}},
		"entrar sin temas": {"g", "c1", 0, nil},
		"época negativa":   {"g", "c1", -2, nil},
		"tema con barra":   {"g", "c1", 0, []string{"a/b"}},
	} {
		if _, err := b.Heartbeat(context.Background(), c.group, c.member, c.epoch, c.topics, nil); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: %v; se esperaba ErrInvalidRequest", name, err)
		}
	}
	if b.log.entries != 0 {
		t.Errorf("%d entradas escritas por peticiones no válidas", b.log.entries)
	}
}
