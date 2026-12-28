package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// fakeGroup es un coordinador guionizado: da a quien late la asignación que
// fija la prueba, guarda los commits y puede responder un error una vez.
type fakeGroup struct {
	mu          sync.Mutex
	assignment  []*pb.TopicPartition
	pending     []*pb.TopicPartition // le tocan, pero otro no las ha dejado
	epoch       int32                // época de miembro que da; sube con cada entrada
	intervalMs  int32
	committed   map[TopicPartition]int64
	beats       []*pb.HeartbeatRequest
	commits     []*pb.CommitOffsetsRequest
	beatError   pb.ErrorCode // se responde una vez
	commitError pb.ErrorCode // se responde una vez
}

func newFakeGroup(parts ...int32) *fakeGroup {
	g := &fakeGroup{intervalMs: 20, committed: map[TopicPartition]int64{}}
	g.assign(parts...)
	return g
}

// assign fija la asignación del tema «t».
func (g *fakeGroup) assign(parts ...int32) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.assignment = nil
	for _, p := range parts {
		g.assignment = append(g.assignment, &pb.TopicPartition{Topic: "t", Partition: p})
	}
}

func (g *fakeGroup) failNextBeat(code pb.ErrorCode) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.beatError = code
}

func (g *fakeGroup) failNextCommit(code pb.ErrorCode) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.commitError = code
}

func (g *fakeGroup) beatsSent() []*pb.HeartbeatRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.beats)
}

func (g *fakeGroup) commitsSent() []*pb.CommitOffsetsRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.commits)
}

func (g *fakeGroup) committedOffset(p int32) (int64, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	off, ok := g.committed[TopicPartition{"t", p}]
	return off, ok
}

func (n *fakeNode) Heartbeat(_ context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	g := n.c.group
	g.mu.Lock()
	defer g.mu.Unlock()
	g.beats = append(g.beats, req)
	if code := g.beatError; code != pb.ErrorCode_ERROR_CODE_NONE {
		g.beatError = pb.ErrorCode_ERROR_CODE_NONE
		return &pb.HeartbeatResponse{Error: code}, nil
	}
	switch req.GetMemberEpoch() {
	case -1:
		return &pb.HeartbeatResponse{}, nil
	case 0:
		g.epoch++
	}
	return &pb.HeartbeatResponse{MemberEpoch: g.epoch, GroupEpoch: g.epoch, HeartbeatIntervalMs: g.intervalMs,
		Assignment: &pb.Assignment{Partitions: slices.Clone(g.assignment)},
		Pending:    &pb.Assignment{Partitions: slices.Clone(g.pending)}}, nil
}

func (n *fakeNode) CommitOffsets(_ context.Context, req *pb.CommitOffsetsRequest) (*pb.CommitOffsetsResponse, error) {
	g := n.c.group
	g.mu.Lock()
	defer g.mu.Unlock()
	g.commits = append(g.commits, req)
	if code := g.commitError; code != pb.ErrorCode_ERROR_CODE_NONE {
		g.commitError = pb.ErrorCode_ERROR_CODE_NONE
		return &pb.CommitOffsetsResponse{Error: code}, nil
	}
	if req.GetMemberEpoch() != g.epoch {
		return &pb.CommitOffsetsResponse{Error: pb.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION}, nil
	}
	for _, o := range req.GetOffsets() {
		tp := TopicPartition{o.GetTopicPartition().GetTopic(), o.GetTopicPartition().GetPartition()}
		g.committed[tp] = max(g.committed[tp], o.GetNextOffset())
	}
	return &pb.CommitOffsetsResponse{}, nil
}

func (n *fakeNode) FetchCommittedOffsets(_ context.Context, req *pb.FetchCommittedOffsetsRequest) (*pb.FetchCommittedOffsetsResponse, error) {
	g := n.c.group
	g.mu.Lock()
	defer g.mu.Unlock()
	resp := &pb.FetchCommittedOffsetsResponse{}
	for _, tp := range req.GetTopicPartitions() {
		if off, ok := g.committed[TopicPartition{tp.GetTopic(), tp.GetPartition()}]; ok {
			resp.Offsets = append(resp.Offsets, &pb.CommittedOffset{TopicPartition: tp, NextOffset: off})
		}
	}
	return resp, nil
}

// ListOffsets del nodo falso: el principio es 0 y el final, lo escrito.
func (n *fakeNode) ListOffsets(_ context.Context, req *pb.ListOffsetsRequest) (*pb.ListOffsetsResponse, error) {
	c := n.c
	c.mu.Lock()
	defer c.mu.Unlock()
	tp := topicPartition{req.GetTopicPartition().GetTopic(), req.GetTopicPartition().GetPartition()}
	if req.GetPosition() == pb.OffsetPosition_OFFSET_POSITION_LATEST {
		return &pb.ListOffsetsResponse{Offset: int64(len(c.logs[tp]))}, nil
	}
	return &pb.ListOffsetsResponse{Offset: 0}, nil
}

// groupBench es un clúster falso de un nodo con el tema «t» de dos
// particiones, diez registros en cada una, y su coordinador guionizado.
func groupBench(t *testing.T, parts ...int32) (*fakeCluster, *fakeGroup) {
	t.Helper()
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0, 0)
	for p := int32(0); p < 2; p++ {
		for i := range 10 {
			c.write("t", p, fmt.Sprintf("%d-%d", p, i))
		}
	}
	c.group = newFakeGroup(parts...)
	return c, c.group
}

func newTestGroupConsumer(t *testing.T, c *fakeCluster, cfg GroupConsumerConfig) *GroupConsumer {
	t.Helper()
	cfg.Seeds = []string{c.nodes[0].addr}
	if cfg.Group == "" {
		cfg.Group = "g"
	}
	if cfg.Topics == nil {
		cfg.Topics = []string{"t"}
	}
	if cfg.MaxWait == 0 {
		cfg.MaxWait = 20 * time.Millisecond
	}
	if cfg.MemberID == "" {
		cfg.MemberID = "m1"
	}
	g, err := NewGroupConsumer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { g.Close() })
	return g
}

// pollUntil llama a Poll hasta que cond se cumple o pasan 5 s, y devuelve
// los registros y los errores vistos.
func pollGroupUntil(t *testing.T, g *GroupConsumer, cond func(recs []ConsumerRecord) bool) ([]ConsumerRecord, []error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var recs []ConsumerRecord
	var errs []error
	for !cond(recs) {
		if time.Now().After(deadline) {
			t.Fatalf("no se cumplió en 5 s; %d registros, errores %v", len(recs), errs)
		}
		got, err := g.Poll(testCtx(t))
		recs = append(recs, got...)
		if err != nil {
			errs = append(errs, err)
		}
	}
	return recs, errs
}

func countOf(n int) func([]ConsumerRecord) bool {
	return func(recs []ConsumerRecord) bool { return len(recs) >= n }
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: no ocurrió en 5 s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Una partición con progreso confirmado empieza en él; una sin progreso, en
// el principio o en el final según OffsetReset.
func TestGroupConsumer_StartPositions_CommittedOrOffsetReset(t *testing.T) {
	for _, c := range []struct {
		name   string
		reset  OffsetReset
		first1 string // primer registro de la partición 1, sin commit
	}{{"earliest", ResetEarliest, "1-0"}, {"latest", ResetLatest, "1-10"}} {
		t.Run(c.name, func(t *testing.T) {
			fc, fg := groupBench(t, 0, 1)
			fg.committed[TopicPartition{"t", 0}] = 7
			g := newTestGroupConsumer(t, fc, GroupConsumerConfig{OffsetReset: c.reset})
			if c.reset == ResetLatest {
				recs, _ := pollGroupUntil(t, g, countOf(3))
				fc.write("t", 1, "1-10")
				more, _ := pollGroupUntil(t, g, countOf(1))
				recs = append(recs, more...)
				checkFirst(t, recs, "0-7", c.first1)
				return
			}
			recs, _ := pollGroupUntil(t, g, countOf(13))
			checkFirst(t, recs, "0-7", c.first1)
		})
	}
}

func checkFirst(t *testing.T, recs []ConsumerRecord, want0, want1 string) {
	t.Helper()
	first := map[int32]string{}
	for _, r := range recs {
		if _, ok := first[r.Partition]; !ok {
			first[r.Partition] = string(r.Value)
		}
	}
	if first[0] != want0 || first[1] != want1 {
		t.Fatalf("primeros registros %v; se esperaba 0: %s y 1: %s", first, want0, want1)
	}
}

// Con la confirmación automática, Poll confirma cada AutoCommitInterval lo
// que devolvió hasta el Poll anterior, y Close confirma lo último y sale.
func TestGroupConsumer_AutoCommit_ConfirmsReturnedPositionsAndCloseLeaves(t *testing.T) {
	fc, fg := groupBench(t, 0)
	g := newTestGroupConsumer(t, fc, GroupConsumerConfig{AutoCommitInterval: 30 * time.Millisecond})
	pollGroupUntil(t, g, countOf(10))
	pollGroupUntil(t, g, func([]ConsumerRecord) bool { off, _ := fg.committedOffset(0); return off == 10 })
	fc.write("t", 0, "0-10")
	pollGroupUntil(t, g, countOf(1))
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if off, _ := fg.committedOffset(0); off != 11 {
		t.Fatalf("tras Close, confirmado %d; se esperaba 11", off)
	}
	beats := fg.beatsSent()
	if last := beats[len(beats)-1]; last.GetMemberEpoch() != -1 || last.GetMemberId() != "m1" {
		t.Fatalf("último latido %+v; se esperaba la salida (época -1) de m1", last)
	}
}

// Sin la confirmación automática, solo se confirma con Commit o
// CommitOffsets, y Close no confirma.
func TestGroupConsumer_ManualCommit_OnlyWhenAsked(t *testing.T) {
	fc, fg := groupBench(t, 0)
	g := newTestGroupConsumer(t, fc, GroupConsumerConfig{ManualCommit: true, AutoCommitInterval: time.Millisecond})
	pollGroupUntil(t, g, countOf(10))
	pollGroupUntil(t, g, func([]ConsumerRecord) bool { return len(fg.beatsSent()) > 3 })
	if _, ok := fg.committedOffset(0); ok {
		t.Fatal("confirmó sin pedirlo")
	}
	if err := g.CommitOffsets(testCtx(t), map[TopicPartition]int64{{"t", 0}: 4}); err != nil {
		t.Fatal(err)
	}
	if off, _ := fg.committedOffset(0); off != 4 {
		t.Fatalf("confirmado %d; se esperaba 4", off)
	}
	if err := g.Commit(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	if off, _ := fg.committedOffset(0); off != 10 {
		t.Fatalf("confirmado %d; se esperaba la posición, 10", off)
	}
	fc.write("t", 0, "0-10")
	pollGroupUntil(t, g, countOf(1))
	g.Close()
	if off, _ := fg.committedOffset(0); off != 10 {
		t.Fatalf("Close confirmó %d sin la confirmación automática", off)
	}
}

// Una partición que el coordinador retira se confirma en el Poll siguiente,
// antes de dejarla; después no se lee y el latido ya no la incluye.
func TestGroupConsumer_Revoked_CommittedBeforeDroppingAndNotReportedAgain(t *testing.T) {
	fc, fg := groupBench(t, 0, 1)
	g := newTestGroupConsumer(t, fc, GroupConsumerConfig{ManualCommit: true})
	pollGroupUntil(t, g, countOf(20))
	fg.assign(0)
	n := len(fg.beatsSent())
	waitUntil(t, "un latido con la asignación nueva", func() bool { return len(fg.beatsSent()) > n+1 })
	g.Poll(testCtx(t))
	if off, _ := fg.committedOffset(1); off != 10 {
		t.Fatalf("la partición retirada se confirmó en %d; se esperaba su posición, 10", off)
	}
	if _, ok := fg.committedOffset(0); ok {
		t.Fatal("con confirmación manual, solo se confirma lo que se deja")
	}
	if got := g.Assignment(); len(got) != 1 || got[0].Partition != 0 {
		t.Fatalf("asignación %v; se esperaba solo la 0", got)
	}
	fc.write("t", 1, "1-10")
	fc.write("t", 0, "0-10")
	recs, _ := pollGroupUntil(t, g, countOf(1))
	for _, r := range recs {
		if r.Partition == 1 {
			t.Fatal("leyó la partición retirada")
		}
	}
	n = len(fg.beatsSent())
	waitUntil(t, "otro latido", func() bool { return len(fg.beatsSent()) > n })
	last := fg.beatsSent()[len(fg.beatsSent())-1]
	if len(last.GetOwnedPartitions()) != 1 || last.GetOwnedPartitions()[0].GetPartition() != 0 {
		t.Fatalf("el latido informa %v; se esperaba solo la 0", last.GetOwnedPartitions())
	}
}

// Si un latido recibe ILLEGAL_GENERATION o UNKNOWN_MEMBER, el miembro deja
// todo sin confirmar y vuelve a entrar con época 0 y el mismo identificador;
// Poll lo informa con ErrFenced y vuelve a empezar desde lo confirmado.
func TestGroupConsumer_FencedHeartbeat_DropsEverythingAndRejoins(t *testing.T) {
	for _, code := range []pb.ErrorCode{pb.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION, pb.ErrorCode_ERROR_CODE_UNKNOWN_MEMBER} {
		t.Run(code.String(), func(t *testing.T) {
			fc, fg := groupBench(t, 0)
			fg.committed[TopicPartition{"t", 0}] = 3
			g := newTestGroupConsumer(t, fc, GroupConsumerConfig{ManualCommit: true})
			pollGroupUntil(t, g, countOf(7))
			n := len(fg.beatsSent())
			fg.failNextBeat(code)
			waitUntil(t, "la vuelta a entrar", func() bool {
				for _, b := range fg.beatsSent()[n:] {
					if b.GetMemberEpoch() == 0 {
						return true
					}
				}
				return false
			})
			var rejoin *pb.HeartbeatRequest
			for _, b := range fg.beatsSent()[n:] {
				if b.GetMemberEpoch() == 0 {
					rejoin = b
					break
				}
			}
			if rejoin.GetMemberId() != "m1" || len(rejoin.GetOwnedPartitions()) != 0 || len(rejoin.GetTopics()) != 1 {
				t.Fatalf("entrada %+v; se esperaba m1, sin particiones y con su tema", rejoin)
			}
			recs, errs := pollGroupUntil(t, g, countOf(1))
			fenced := false
			for _, err := range errs {
				fenced = fenced || errors.Is(err, ErrFenced)
			}
			if !fenced {
				t.Fatalf("Poll no informó ErrFenced: %v", errs)
			}
			if recs[0].Offset != 3 {
				t.Fatalf("tras volver a entrar leyó desde %d; se esperaba lo confirmado, 3", recs[0].Offset)
			}
			if len(fg.commitsSent()) != 0 {
				t.Fatal("confirmó al ser cercado")
			}
		})
	}
}

// Un commit rechazado por la época cerca al miembro igual que un latido.
func TestGroupConsumer_FencedCommit_DropsEverythingAndRejoins(t *testing.T) {
	fc, fg := groupBench(t, 0)
	g := newTestGroupConsumer(t, fc, GroupConsumerConfig{ManualCommit: true})
	pollGroupUntil(t, g, countOf(10))
	fg.failNextCommit(pb.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION)
	if err := g.Commit(testCtx(t)); !errors.Is(err, ErrFenced) {
		t.Fatalf("Commit: %v; se esperaba ErrFenced", err)
	}
	if got := g.Assignment(); len(got) != 0 {
		t.Fatalf("sigue con %v tras ser cercado", got)
	}
	recs, _ := pollGroupUntil(t, g, countOf(1))
	if recs[0].Offset != 0 {
		t.Fatalf("tras volver a entrar leyó desde %d; sin nada confirmado se esperaba 0", recs[0].Offset)
	}
}

// El consumidor late con el intervalo que da el coordinador.
func TestGroupConsumer_HeartbeatInterval_FromTheCoordinator(t *testing.T) {
	fc, fg := groupBench(t, 0)
	fg.intervalMs = 100
	newTestGroupConsumer(t, fc, GroupConsumerConfig{})
	time.Sleep(550 * time.Millisecond)
	if n := len(fg.beatsSent()); n < 4 || n > 8 {
		t.Fatalf("%d latidos en 550 ms con un intervalo de 100 ms", n)
	}
}

// Una posición que ya no existe vuelve a empezar según OffsetReset, sin
// llegar a quien consume como error.
func TestGroupConsumer_OffsetOutOfRange_ResetsInsteadOfStopping(t *testing.T) {
	fc, fg := groupBench(t, 0)
	fg.committed[TopicPartition{"t", 0}] = 50 // más allá del final
	g := newTestGroupConsumer(t, fc, GroupConsumerConfig{})
	recs, errs := pollGroupUntil(t, g, countOf(1))
	if len(errs) != 0 {
		t.Fatalf("errores %v", errs)
	}
	if recs[0].Offset != 0 {
		t.Fatalf("leyó desde %d; se esperaba el principio", recs[0].Offset)
	}
}

func TestNewGroupConsumer_WithoutGroupOrTopics_Rejected(t *testing.T) {
	for _, cfg := range []GroupConsumerConfig{{Topics: []string{"t"}}, {Group: "g"}} {
		cfg.Seeds = []string{"127.0.0.1:1"}
		if _, err := NewGroupConsumer(cfg); err == nil {
			t.Errorf("%+v: aceptado", cfg)
		}
	}
}

// Entre el cercado y la vuelta al grupo, Poll no devuelve nada de las
// particiones que tenía: ya no son suyas.
func TestGroupConsumer_Fenced_NothingReadUntilAssignedAgain(t *testing.T) {
	fc, fg := groupBench(t, 0)
	g := newTestGroupConsumer(t, fc, GroupConsumerConfig{ManualCommit: true})
	pollGroupUntil(t, g, countOf(10))
	n := len(fg.beatsSent())
	fg.assign() // al volver a entrar no recibe nada
	fg.failNextBeat(pb.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION)
	waitUntil(t, "el cercado", func() bool { return len(fg.beatsSent()) > n+1 })
	fc.write("t", 0, "0-10")
	deadline := time.Now().Add(150 * time.Millisecond)
	for time.Now().Before(deadline) {
		if recs, _ := g.Poll(testCtx(t)); len(recs) > 0 {
			t.Fatalf("leyó %d registros de una partición que ya no tiene", len(recs))
		}
	}
	if got := g.Assignment(); len(got) != 0 {
		t.Fatalf("asignación %v tras el cercado", got)
	}
}

// En cuanto Poll cambia las particiones que tiene, late sin esperar al
// intervalo: el coordinador lo sabe pronto y el reparto avanza.
func TestGroupConsumer_AfterReconciling_BeatsAtOnce(t *testing.T) {
	fc, fg := groupBench(t, 0, 1)
	fg.intervalMs = 5000
	g := newTestGroupConsumer(t, fc, GroupConsumerConfig{ManualCommit: true})
	waitUntil(t, "la entrada", func() bool { return len(fg.beatsSent()) == 1 })
	start := time.Now()
	pollGroupUntil(t, g, countOf(1))
	waitUntil(t, "el latido con lo que tiene", func() bool { return len(fg.beatsSent()) >= 2 })
	if d := time.Since(start); d > time.Second {
		t.Fatalf("el latido llegó a los %v; el intervalo es de 5 s y debía ser en el acto", d)
	}
	if got := fg.beatsSent()[1].GetOwnedPartitions(); len(got) != 2 {
		t.Fatalf("el latido informa %v; se esperaban las dos", got)
	}
}

// Mientras espera particiones que otro no ha dejado, late cada 200 ms aunque
// el intervalo sea mayor, para tomarlas en cuanto quedan libres; después
// vuelve al intervalo.
func TestGroupConsumer_PendingPartitions_BeatsOftenUntilAssigned(t *testing.T) {
	fc, fg := groupBench(t)
	fg.intervalMs = 5000
	fg.pending = []*pb.TopicPartition{{Topic: "t", Partition: 0}}
	newTestGroupConsumer(t, fc, GroupConsumerConfig{})
	time.Sleep(700 * time.Millisecond)
	if n := len(fg.beatsSent()); n < 3 || n > 5 {
		t.Fatalf("%d latidos en 700 ms con particiones pendientes; se esperaban unos 4", n)
	}
	fg.mu.Lock()
	fg.pending = nil
	fg.mu.Unlock()
	time.Sleep(300 * time.Millisecond)
	n := len(fg.beatsSent())
	time.Sleep(500 * time.Millisecond)
	if more := len(fg.beatsSent()) - n; more != 0 {
		t.Fatalf("%d latidos en 500 ms sin pendientes y con un intervalo de 5 s", more)
	}
}

// events es un GroupObserver que anota lo que recibe, en orden.
type events struct {
	mu  sync.Mutex
	log []string
}

func (e *events) add(s string) { e.mu.Lock(); e.log = append(e.log, s); e.mu.Unlock() }
func (e *events) Acquired(tp TopicPartition, _ int32, off int64) {
	e.add(fmt.Sprintf("acquire %d@%d", tp.Partition, off))
}
func (e *events) Released(tp TopicPartition, _ int32) { e.add(fmt.Sprintf("release %d", tp.Partition)) }
func (e *events) Committed(offs map[TopicPartition]int64, _ int32, err error, _ time.Duration) {
	for tp, off := range offs {
		e.add(fmt.Sprintf("commit %d=%d ok=%v", tp.Partition, off, err == nil))
	}
}
func (e *events) snapshot() []string { e.mu.Lock(); defer e.mu.Unlock(); return slices.Clone(e.log) }

// El observador ve, en orden: la toma de cada partición con su posición, la
// confirmación de la que se deja antes de soltarla, y la suelta de todo al
// cerrar. Un Poll no devuelve registros de una partición ya soltada.
func TestGroupConsumer_Observer_AcquireCommitBeforeReleaseAndCloseReleases(t *testing.T) {
	fc, fg := groupBench(t, 0, 1)
	fg.committed[TopicPartition{"t", 1}] = 4
	obs := &events{}
	g := newTestGroupConsumer(t, fc, GroupConsumerConfig{ManualCommit: true, Observer: obs})
	pollGroupUntil(t, g, countOf(16))
	fg.assign(0)
	n := len(fg.beatsSent())
	waitUntil(t, "un latido con la asignación nueva", func() bool { return len(fg.beatsSent()) > n+1 })
	fc.write("t", 1, "1-10")
	for range 3 {
		for _, r := range func() []ConsumerRecord { recs, _ := g.Poll(testCtx(t)); return recs }() {
			if r.Partition == 1 {
				t.Fatalf("Poll devolvió %d-%d tras soltar la partición 1", r.Partition, r.Offset)
			}
		}
	}
	g.Close()
	got := obs.snapshot()
	want := []string{"acquire 0@0", "acquire 1@4", "commit 1=10 ok=true", "release 1", "release 0"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("eventos %v; se esperaban %v", got, want)
	}
}

// Al ser cercado, el observador recibe la suelta de todo lo que tenía.
func TestGroupConsumer_Observer_FenceReleasesEverything(t *testing.T) {
	fc, fg := groupBench(t, 0, 1)
	obs := &events{}
	g := newTestGroupConsumer(t, fc, GroupConsumerConfig{ManualCommit: true, Observer: obs})
	pollGroupUntil(t, g, countOf(20))
	fg.assign()
	fg.failNextBeat(pb.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION)
	waitUntil(t, "el cercado", func() bool { return len(obs.snapshot()) >= 4 })
	got := obs.snapshot()
	if fmt.Sprint(got[2:]) != "[release 0 release 1]" {
		t.Fatalf("eventos %v; tras las dos tomas se esperaba soltar 0 y 1", got)
	}
}

// Abort no confirma ni sale del grupo: el coordinador no recibe un latido de
// salida y el progreso no avanza; el observador recibe la suelta de todo.
func TestGroupConsumer_Abort_NeitherCommitsNorLeaves(t *testing.T) {
	fc, fg := groupBench(t, 0)
	obs := &events{}
	g := newTestGroupConsumer(t, fc, GroupConsumerConfig{AutoCommitInterval: time.Hour, Observer: obs})
	pollGroupUntil(t, g, countOf(10))
	g.Abort()
	for _, b := range fg.beatsSent() {
		if b.GetMemberEpoch() == -1 {
			t.Fatal("Abort envió un latido de salida")
		}
	}
	if _, ok := fg.committedOffset(0); ok || len(fg.commitsSent()) != 0 {
		t.Fatal("Abort confirmó")
	}
	if got := obs.snapshot(); fmt.Sprint(got) != "[acquire 0@0 release 0]" {
		t.Fatalf("eventos %v", got)
	}
	n := len(fg.beatsSent())
	time.Sleep(100 * time.Millisecond)
	if len(fg.beatsSent()) != n {
		t.Fatal("sigue latiendo tras Abort")
	}
	g.Close() // no hace nada
}

// silentAddr acepta conexiones y no contesta nunca, como un nodo pausado o uno
// vivo que retiene cada llamada intentando reenviarla a un controlador al que
// no llega.
func silentAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { c.Close() })
		}
	}()
	return lis.Addr().String()
}

// Si el primer nodo de la lista retiene los latidos, el miembro late a través
// del siguiente y después va directo a él: no se queda sin latir hasta que lo
// expulsan (EXP-033).
func TestGroupConsumer_FirstNodeNeverAnswers_BeatsThroughTheNext(t *testing.T) {
	fc, fg := groupBench(t, 0)
	g, err := NewGroupConsumer(GroupConsumerConfig{
		ConsumerConfig: ConsumerConfig{Seeds: []string{silentAddr(t), fc.nodes[0].addr}, MaxWait: 20 * time.Millisecond},
		Group:          "g", Topics: []string{"t"}, MemberID: "m1", RequestTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { g.Close() })
	start := time.Now()
	waitUntil(t, "el primer latido", func() bool { return len(fg.beatsSent()) > 0 })
	if d := time.Since(start); d > 900*time.Millisecond {
		t.Fatalf("primer latido a los %v: el nodo callado se quedó con todo el plazo de 1 s", d)
	}
	// Con un intervalo de 20 ms y el nodo que respondió en primer lugar, en
	// medio segundo caben muchos latidos; esperando 0,5 s al callado en cada
	// uno, como mucho uno.
	before := len(fg.beatsSent())
	time.Sleep(500 * time.Millisecond)
	if n := len(fg.beatsSent()) - before; n < 5 {
		t.Fatalf("%d latidos en 500 ms con un intervalo de 20 ms; se sigue esperando al nodo callado", n)
	}
}
