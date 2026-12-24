package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// Fetch del nodo falso: comprueba el líder y el rango y, si no hay registros
// desde el offset pedido, espera hasta max_wait_ms a que lleguen.
func (n *fakeNode) Fetch(ctx context.Context, req *pb.FetchRequest) (*pb.FetchResponse, error) {
	c := n.c
	tp := topicPartition{req.GetTopic(), req.GetPartition()}
	c.mu.Lock()
	c.fetchCalls = append(c.fetchCalls, attempt{node: n.idx, tp: tp, at: time.Now(), epoch: req.GetLeaderEpoch()})
	hook := c.fetchHook
	c.mu.Unlock()
	if hook != nil {
		if code := hook(n.idx, tp); code != pb.ErrorCode_ERROR_CODE_NONE {
			return &pb.FetchResponse{Error: code}, nil
		}
	}
	deadline := time.Now().Add(time.Duration(req.GetMaxWaitMs()) * time.Millisecond)
	for {
		c.mu.Lock()
		leaders, ok := c.leaders[tp.topic]
		if !ok || tp.partition < 0 || int(tp.partition) >= len(leaders) {
			c.mu.Unlock()
			return &pb.FetchResponse{Error: pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION}, nil
		}
		if c.announce && leaders[tp.partition] != n.idx {
			c.mu.Unlock()
			return &pb.FetchResponse{Error: pb.ErrorCode_ERROR_CODE_NOT_LEADER}, nil
		}
		if code := c.epochErrorLocked(tp, req.GetLeaderEpoch()); code != pb.ErrorCode_ERROR_CODE_NONE {
			c.mu.Unlock()
			return &pb.FetchResponse{Error: code}, nil
		}
		log := c.logs[tp]
		hw := int64(len(log))
		c.mu.Unlock()
		off := req.GetOffset()
		if off < 0 || off > hw {
			return &pb.FetchResponse{Error: pb.ErrorCode_ERROR_CODE_OFFSET_OUT_OF_RANGE, HighWatermark: hw}, nil
		}
		if off < hw {
			recs := log[off:min(hw, off+50)]
			b, err := record.Encode(recs, record.NoProducer)
			if err != nil {
				return nil, err
			}
			record.SetBaseOffset(b, off)
			return &pb.FetchResponse{RecordBatches: b, HighWatermark: hw}, nil
		}
		if !time.Now().Before(deadline) {
			return &pb.FetchResponse{HighWatermark: hw}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// write añade registros a una partición del clúster falso.
func (c *fakeCluster) write(topic string, partition int32, values ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	tp := topicPartition{topic, partition}
	for _, v := range values {
		c.logs[tp] = append(c.logs[tp], record.Record{TimestampMs: 1, Key: []byte("k"), Value: []byte(v)})
	}
}

func (c *fakeCluster) fetchesTo(node int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, a := range c.fetchCalls {
		if a.node == node {
			n++
		}
	}
	return n
}

func (c *fakeCluster) fetchesOf(topic string, partition int32) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, a := range c.fetchCalls {
		if a.tp == (topicPartition{topic, partition}) {
			n++
		}
	}
	return n
}

func newTestConsumer(t *testing.T, c *fakeCluster, cfg ConsumerConfig) *Consumer {
	t.Helper()
	if cfg.Seeds == nil {
		cfg.Seeds = []string{c.nodes[0].addr}
	}
	if cfg.MaxWait == 0 {
		cfg.MaxWait = 200 * time.Millisecond
	}
	if cfg.RetryBackoff == 0 {
		cfg.RetryBackoff = 5 * time.Millisecond
	}
	cons, err := NewConsumer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cons.Close() })
	return cons
}

// pollUntil llama a Poll hasta reunir n registros.
func pollUntil(t *testing.T, cons *Consumer, n int) []ConsumerRecord {
	t.Helper()
	var out []ConsumerRecord
	deadline := time.Now().Add(10 * time.Second)
	for len(out) < n {
		if time.Now().After(deadline) {
			t.Fatalf("tras 10 s solo llegaron %d de %d registros", len(out), n)
		}
		recs, err := cons.Poll(testCtx(t))
		if err != nil {
			t.Fatalf("Poll: %v", err)
		}
		out = append(out, recs...)
	}
	return out
}

func byPartition(recs []ConsumerRecord) map[int32][]string {
	out := map[int32][]string{}
	for _, r := range recs {
		out[r.Partition] = append(out[r.Partition], fmt.Sprintf("%d:%s", r.Offset, r.Value))
	}
	return out
}

func values(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%03d", prefix, i)
	}
	return out
}

// Criterio del issue: Assign, Seek y Poll devuelven registros en orden por
// partición.
func TestConsumer_AssignPollSeek_RecordsInOrderPerPartition(t *testing.T) {
	c := newFakeCluster(t, 3, true)
	c.topic("pedidos", 0, 1, 2)
	for p := range int32(3) {
		c.write("pedidos", p, values(fmt.Sprintf("p%d-", p), 120)...)
	}
	cons := newTestConsumer(t, c, ConsumerConfig{})
	all := []TopicPartition{{"pedidos", 0}, {"pedidos", 1}, {"pedidos", 2}}
	cons.Assign(all...)
	got := byPartition(pollUntil(t, cons, 360))
	for p := range int32(3) {
		if len(got[p]) != 120 {
			t.Fatalf("p%d: %d registros", p, len(got[p]))
		}
		for i, v := range got[p] {
			if want := fmt.Sprintf("%d:p%d-%03d", i, p, i); v != want {
				t.Fatalf("p%d posición %d: %s; se esperaba %s", p, i, v, want)
			}
		}
		if pos, _ := cons.Position(all[p]); pos != 120 {
			t.Fatalf("posición de p%d: %d", p, pos)
		}
	}

	// Seek hacia atrás: se vuelve a leer desde ahí, en orden.
	if err := cons.Seek(all[1], 100); err != nil {
		t.Fatal(err)
	}
	again := byPartition(pollUntil(t, cons, 20))
	if len(again[1]) != 20 || again[1][0] != "100:p1-100" || again[1][19] != "119:p1-119" {
		t.Fatalf("tras Seek(100) en p1: %v", again[1])
	}
	// Seek hacia delante: se salta lo anterior.
	c.write("pedidos", 2, values("nuevo-", 10)...)
	if err := cons.Seek(all[2], 125); err != nil {
		t.Fatal(err)
	}
	ahead := byPartition(pollUntil(t, cons, 5))
	if len(ahead[2]) != 5 || ahead[2][0] != "125:nuevo-005" {
		t.Fatalf("tras Seek(125) en p2: %v", ahead[2])
	}
	if err := cons.Seek(TopicPartition{"pedidos", 7}, 0); !errors.Is(err, ErrNotAssigned) {
		t.Fatalf("Seek de una partición no asignada: %v", err)
	}
}

// Criterio del issue: usa la espera de Fetch. Sin datos, Poll espera MaxWait;
// si llegan durante la espera, vuelve enseguida.
func TestConsumer_Poll_LongPollsAndReturnsAsSoonAsRecordsArrive(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0)
	cons := newTestConsumer(t, c, ConsumerConfig{MaxWait: 300 * time.Millisecond})
	cons.Assign(TopicPartition{"t", 0})

	start := time.Now()
	recs, err := cons.Poll(testCtx(t))
	if err != nil || len(recs) != 0 {
		t.Fatalf("sin datos: %v %v", recs, err)
	}
	if d := time.Since(start); d < 250*time.Millisecond || d > 3*time.Second {
		t.Fatalf("Poll vacío duró %v con MaxWait 300 ms", d)
	}
	calls := c.fetchesTo(0)

	cons2 := newTestConsumer(t, c, ConsumerConfig{MaxWait: 5 * time.Second})
	cons2.Assign(TopicPartition{"t", 0})
	time.AfterFunc(150*time.Millisecond, func() { c.write("t", 0, "llega") })
	start = time.Now()
	recs, err = cons2.Poll(testCtx(t))
	if err != nil || len(recs) != 1 || string(recs[0].Value) != "llega" {
		t.Fatalf("durante la espera: %v %v", recs, err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("tardó %v en devolver lo que llegó a los 150 ms", d)
	}
	if calls > 3 {
		t.Fatalf("%d Fetch durante una espera de 300 ms: el consumidor sondea", calls)
	}
}

// Criterio del issue: agrupa las particiones por líder; cada Fetch va al líder
// de su partición, con una sola consulta de metadatos.
func TestConsumer_Poll_EachPartitionFetchedFromItsLeader(t *testing.T) {
	c := newFakeCluster(t, 3, true)
	c.topic("t", 0, 0, 1, 2, 2, 2) // n1: p0 p1; n2: p2; n3: p3 p4 p5
	for p := range int32(6) {
		c.write("t", p, values("v", 10)...)
	}
	cons := newTestConsumer(t, c, ConsumerConfig{})
	var tps []TopicPartition
	for p := range int32(6) {
		tps = append(tps, TopicPartition{"t", p})
	}
	cons.Assign(tps...)
	pollUntil(t, cons, 60)
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, f := range c.fetchCalls {
		if want := c.leaders["t"][f.tp.partition]; f.node != want {
			t.Fatalf("Fetch de p%d a n%d; el líder es n%d", f.tp.partition, f.node+1, want+1)
		}
	}
	if c.metaCalls != 1 {
		t.Fatalf("%d llamadas a GetMetadata", c.metaCalls)
	}
}

func TestConsumer_LeaderMoved_RefreshesMetadataAndKeepsReading(t *testing.T) {
	c := newFakeCluster(t, 2, true)
	c.topic("t", 0)
	c.write("t", 0, values("a", 5)...)
	cons := newTestConsumer(t, c, ConsumerConfig{})
	cons.Assign(TopicPartition{"t", 0})
	pollUntil(t, cons, 5)
	c.setLeader("t", 0, 1) // los datos son los mismos: el clúster falso comparte el log
	c.write("t", 0, values("b", 5)...)
	got := pollUntil(t, cons, 5)
	if got[0].Offset != 5 || string(got[0].Value) != "b000" {
		t.Fatalf("tras el cambio de líder: %+v", got[0])
	}
	if c.fetchesTo(1) == 0 {
		t.Fatal("ninguna lectura fue al líder nuevo")
	}
}

// Una posición fuera de rango se devuelve como error de esa partición y la
// detiene hasta un Seek; el contrato no deja sustituirla por otra.
func TestConsumer_OffsetOutOfRange_StopsThatPartitionUntilSeek(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0, 0)
	c.write("t", 0, values("a", 3)...)
	c.write("t", 1, values("b", 3)...)
	cons := newTestConsumer(t, c, ConsumerConfig{})
	p0, p1 := TopicPartition{"t", 0}, TopicPartition{"t", 1}
	cons.Assign(p0, p1)
	cons.Seek(p0, 50)
	var good []ConsumerRecord
	var pe *PartitionError
	deadline := time.Now().Add(5 * time.Second)
	for len(good) < 3 || pe == nil {
		if time.Now().After(deadline) {
			t.Fatalf("registros %d, error %v", len(good), pe)
		}
		recs, err := cons.Poll(testCtx(t))
		good = append(good, recs...)
		if err != nil && !errors.As(err, &pe) {
			t.Fatal(err)
		}
	}
	if pe.TopicPartition != p0 || Code(pe) != pb.ErrorCode_ERROR_CODE_OFFSET_OUT_OF_RANGE {
		t.Fatalf("error %v", pe)
	}
	if pos, _ := cons.Position(p0); pos != 50 {
		t.Fatalf("la posición de p0 cambió a %d", pos)
	}
	for _, r := range good {
		if r.Partition != 1 {
			t.Fatalf("llegó un registro de p0: %+v", r)
		}
	}
	// Detenida: más Poll no la vuelven a pedir. Con Seek, sí.
	before := c.fetchesOf("t", 0)
	cons.Poll(testCtx(t))
	if after := c.fetchesOf("t", 0); after != before {
		t.Fatalf("p0 detenida se volvió a leer: %d lecturas, antes %d", after, before)
	}
	cons.Seek(p0, 1)
	got := pollUntil(t, cons, 2)
	if got[0].Partition != 0 || got[0].Offset != 1 {
		t.Fatalf("tras Seek(1): %+v", got[0])
	}
}

// Un Seek con una lectura en vuelo: lo que traiga esa lectura se descarta.
func TestConsumer_SeekWhileFetchInFlight_StaleRecordsDiscarded(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0)
	c.write("t", 0, values("v", 20)...)
	c.fetchHook = func(int, topicPartition) pb.ErrorCode {
		time.Sleep(100 * time.Millisecond) // la lectura tarda: da tiempo al Seek
		return pb.ErrorCode_ERROR_CODE_NONE
	}
	cons := newTestConsumer(t, c, ConsumerConfig{MaxWait: 20 * time.Millisecond})
	tp := TopicPartition{"t", 0}
	cons.Assign(tp)
	if recs, _ := cons.Poll(testCtx(t)); len(recs) != 0 {
		t.Fatalf("la primera lectura no debía llegar a tiempo: %v", recs)
	}
	cons.Seek(tp, 15) // la lectura desde 0 sigue en vuelo
	got := pollUntil(t, cons, 5)
	for _, r := range got {
		if r.Offset < 15 {
			t.Fatalf("llegó el offset %d, de antes del Seek(15)", r.Offset)
		}
	}
}

// Contra el prototipo no se anuncian nodos: todas las lecturas van a la semilla.
func TestConsumer_NoNodesAnnounced_ReadsFromTheSeed(t *testing.T) {
	c := newFakeCluster(t, 2, false)
	c.topic("t", 1, 1)
	c.write("t", 0, "a")
	c.write("t", 1, "b")
	cons := newTestConsumer(t, c, ConsumerConfig{Seeds: []string{c.nodes[0].addr}})
	cons.Assign(TopicPartition{"t", 0}, TopicPartition{"t", 1})
	pollUntil(t, cons, 2)
	if c.fetchesTo(1) != 0 {
		t.Fatal("una lectura fue a un nodo que no es la semilla")
	}
}

func TestConsumer_Records_IteratesUntilBreakOrCancel(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0)
	c.write("t", 0, values("v", 30)...)
	cons := newTestConsumer(t, c, ConsumerConfig{})
	cons.Assign(TopicPartition{"t", 0})
	n := 0
	for r, err := range cons.Records(testCtx(t)) {
		if err != nil {
			t.Fatal(err)
		}
		if r.Offset != int64(n) {
			t.Fatalf("offset %d en la posición %d", r.Offset, n)
		}
		n++
		if n == 10 {
			break
		}
	}
	if pos, _ := cons.Position(TopicPartition{"t", 0}); pos < 10 {
		t.Fatalf("posición %d tras leer 10", pos)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	for range cons.Records(ctx) {
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("Records no terminó al cancelar el contexto")
	}
}

// El productor y el consumidor juntos: lo que se publica con clave se lee en
// el mismo orden en su partición.
func TestConsumer_WithProducer_SameOrderPerKey(t *testing.T) {
	c := newFakeCluster(t, 3, true)
	c.topic("t", 0, 1, 2)
	p := newTestProducer(t, c, ProducerConfig{})
	var msgs []Message
	for i := range 150 {
		msgs = append(msgs, Message{Topic: "t", Key: []byte(fmt.Sprintf("k%d", i%10)), Value: []byte(fmt.Sprintf("%03d", i))})
	}
	sent := sendAll(t, p, msgs)
	cons := newTestConsumer(t, c, ConsumerConfig{})
	cons.Assign(TopicPartition{"t", 0}, TopicPartition{"t", 1}, TopicPartition{"t", 2})
	got := pollUntil(t, cons, 150)
	at := map[[2]int64]string{}
	for _, r := range got {
		at[[2]int64{int64(r.Partition), r.Offset}] = string(r.Value)
	}
	for i, s := range sent {
		if at[[2]int64{int64(s.Partition), s.Offset}] != fmt.Sprintf("%03d", i) {
			t.Fatalf("mensaje %d: el consumidor leyó %q en p%d/%d", i, at[[2]int64{int64(s.Partition), s.Offset}], s.Partition, s.Offset)
		}
	}
}

// Como en el productor: con la época vieja, la líder responde
// FENCED_LEADER_EPOCH; el consumidor refresca los metadatos, sigue desde su
// posición con la época nueva y Poll no devuelve error.
func TestConsumer_EpochBumped_FencedThenRefreshesAndKeepsReading(t *testing.T) {
	c := newFakeCluster(t, 2, true)
	c.topic("t", 0)
	c.write("t", 0, values("a", 5)...)
	cons := newTestConsumer(t, c, ConsumerConfig{})
	cons.Assign(TopicPartition{"t", 0})
	pollUntil(t, cons, 5)
	c.bumpEpoch("t", 0)
	c.write("t", 0, values("b", 5)...)
	got := pollUntil(t, cons, 5)
	if got[0].Offset != 5 || string(got[0].Value) != "b000" {
		t.Fatalf("tras subir la época: %+v", got[0])
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var epochs []int32
	for _, f := range c.fetchCalls {
		epochs = append(epochs, f.epoch)
	}
	if !slices.Contains(epochs, 1) || epochs[len(epochs)-1] != 2 {
		t.Fatalf("épocas enviadas %v; se esperaban lecturas con la 1 y después con la 2", epochs)
	}
}
