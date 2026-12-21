package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// fakeCluster son varios nodos gRPC en proceso que comparten el estado: qué
// nodo lidera cada partición y lo escrito en cada una. hook permite rechazar
// un intento para provocar reintentos.
type fakeCluster struct {
	t        *testing.T
	announce bool // false: GetMetadata no anuncia nodos, como el prototipo

	mu          sync.Mutex
	nodes       []*fakeNode
	leaders     map[string][]int // tema → índice del nodo líder de cada partición
	logs        map[topicPartition][]record.Record
	attempts    []attempt
	metaCalls   int
	inflight    map[topicPartition]int
	maxInflight int
	hook        func(node int, tp topicPartition, n int) pb.ErrorCode // n: intentos previos a esa partición
	delay       time.Duration
	fetchCalls  []attempt // lecturas recibidas (consumer_test.go)
	fetchHook   func(node int, tp topicPartition) pb.ErrorCode
}

type attempt struct {
	node int
	tp   topicPartition
	at   time.Time
}

type fakeNode struct {
	pb.UnimplementedLogServer
	pb.UnimplementedAdminServer
	c    *fakeCluster
	idx  int
	addr string
	srv  *grpc.Server
}

func newFakeCluster(t *testing.T, nodes int, announce bool) *fakeCluster {
	t.Helper()
	c := &fakeCluster{t: t, announce: announce, leaders: map[string][]int{},
		logs: map[topicPartition][]record.Record{}, inflight: map[topicPartition]int{}}
	for i := range nodes {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		n := &fakeNode{c: c, idx: i, addr: lis.Addr().String(), srv: grpc.NewServer()}
		pb.RegisterLogServer(n.srv, n)
		pb.RegisterAdminServer(n.srv, n)
		go n.srv.Serve(lis)
		t.Cleanup(n.srv.Stop)
		c.nodes = append(c.nodes, n)
	}
	return c
}

func nodeID(i int) string { return fmt.Sprintf("n%d", i+1) }

// topic crea un tema con un líder por partición.
func (c *fakeCluster) topic(name string, leaders ...int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leaders[name] = leaders
}

func (c *fakeCluster) setLeader(topic string, partition, node int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leaders[topic][partition] = node
}

func (c *fakeCluster) records(topic string, partition int32) []record.Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]record.Record(nil), c.logs[topicPartition{topic, partition}]...)
}

func (c *fakeCluster) attemptsTo(node int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, a := range c.attempts {
		if a.node == node {
			n++
		}
	}
	return n
}

func (n *fakeNode) GetMetadata(_ context.Context, req *pb.GetMetadataRequest) (*pb.GetMetadataResponse, error) {
	c := n.c
	c.mu.Lock()
	defer c.mu.Unlock()
	c.metaCalls++
	resp := &pb.GetMetadataResponse{}
	for _, name := range req.GetTopics() {
		leaders, ok := c.leaders[name]
		if !ok {
			return &pb.GetMetadataResponse{Error: pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION}, nil
		}
		tm := &pb.TopicMetadata{Topic: name}
		for p, l := range leaders {
			tm.Partitions = append(tm.Partitions, &pb.PartitionMetadata{Partition: int32(p), LeaderId: nodeID(l)})
		}
		resp.Topics = append(resp.Topics, tm)
	}
	if c.announce {
		for _, node := range c.nodes {
			resp.Nodes = append(resp.Nodes, &pb.NodeMetadata{NodeId: nodeID(node.idx), Address: node.addr})
		}
	}
	return resp, nil
}

func (n *fakeNode) Produce(ctx context.Context, req *pb.ProduceRequest) (*pb.ProduceResponse, error) {
	c := n.c
	tp := topicPartition{req.GetTopic(), req.GetPartition()}
	c.mu.Lock()
	prior := 0
	for _, a := range c.attempts {
		if a.tp == tp {
			prior++
		}
	}
	c.attempts = append(c.attempts, attempt{n.idx, tp, time.Now()})
	c.inflight[tp]++
	c.maxInflight = max(c.maxInflight, c.inflight[tp])
	hook, delay := c.hook, c.delay
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.inflight[tp]--
		c.mu.Unlock()
	}()
	if delay > 0 {
		time.Sleep(delay)
	}
	if hook != nil {
		if code := hook(n.idx, tp, prior); code != pb.ErrorCode_ERROR_CODE_NONE {
			return &pb.ProduceResponse{Error: code}, nil
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	leaders, ok := c.leaders[tp.topic]
	if !ok || tp.partition < 0 || int(tp.partition) >= len(leaders) {
		return &pb.ProduceResponse{Error: pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION}, nil
	}
	if c.announce && leaders[tp.partition] != n.idx {
		return &pb.ProduceResponse{Error: pb.ErrorCode_ERROR_CODE_NOT_LEADER}, nil
	}
	if _, err := record.Validate(req.GetRecordBatch()); err != nil {
		return &pb.ProduceResponse{Error: pb.ErrorCode_ERROR_CODE_CORRUPT_MESSAGE}, nil
	}
	_, recs, err := record.Decode(req.GetRecordBatch())
	if err != nil {
		return &pb.ProduceResponse{Error: pb.ErrorCode_ERROR_CODE_CORRUPT_MESSAGE}, nil
	}
	base := int64(len(c.logs[tp]))
	c.logs[tp] = append(c.logs[tp], recs...)
	if req.GetAcks() == pb.Acks_ACKS_NONE {
		base = -1
	}
	return &pb.ProduceResponse{BaseOffset: base}, nil
}

func newTestProducer(t *testing.T, c *fakeCluster, cfg ProducerConfig) *Producer {
	t.Helper()
	if cfg.Seeds == nil {
		cfg.Seeds = []string{c.nodes[0].addr}
	}
	if cfg.RetryBackoff == 0 {
		cfg.RetryBackoff, cfg.MaxRetryBackoff = 5*time.Millisecond, 40*time.Millisecond
	}
	p, err := NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	return p
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func part(p int32) *int32 { return &p }

// sendAll envía los mensajes y espera todos los resultados.
func sendAll(t *testing.T, p *Producer, msgs []Message) []DeliveryResult {
	t.Helper()
	ds := make([]*Delivery, len(msgs))
	for i, m := range msgs {
		ds[i] = p.Send(testCtx(t), m)
	}
	out := make([]DeliveryResult, len(ds))
	for i, d := range ds {
		out[i] = d.Wait(testCtx(t))
	}
	return out
}

// Criterio del issue: descubre líderes con GetMetadata y los guarda en caché.
func TestProducer_LeaderDiscovery_EachBatchGoesToItsLeaderWithOneMetadataCall(t *testing.T) {
	c := newFakeCluster(t, 3, true)
	c.topic("pedidos", 1, 2, 0) // p0 en n2, p1 en n3, p2 en n1
	p := newTestProducer(t, c, ProducerConfig{})
	var msgs []Message
	for i := range 90 {
		msgs = append(msgs, Message{Topic: "pedidos", Partition: part(int32(i % 3)), Value: []byte(fmt.Sprint(i))})
	}
	for _, r := range sendAll(t, p, msgs) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	for partition := range int32(3) {
		if n := len(c.records("pedidos", partition)); n != 30 {
			t.Fatalf("p%d tiene %d registros", partition, n)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range c.attempts {
		if want := c.leaders["pedidos"][a.tp.partition]; a.node != want {
			t.Fatalf("un lote de p%d fue a n%d; el líder es n%d", a.tp.partition, a.node+1, want+1)
		}
	}
	if c.metaCalls != 1 {
		t.Fatalf("%d llamadas a GetMetadata para un solo tema; la caché debía bastar con una", c.metaCalls)
	}
}

// Criterio del issue: murmur2(clave) mod N; cada clave en su partición y en
// el orden de Send.
func TestProducer_KeyedMessages_SamePartitionAsMurmur2AndInOrder(t *testing.T) {
	c := newFakeCluster(t, 3, true)
	c.topic("pedidos", 0, 1, 2, 0, 1, 2)
	p := newTestProducer(t, c, ProducerConfig{Linger: 2 * time.Millisecond, BatchSize: 300})
	var msgs []Message
	for i := range 600 {
		key := fmt.Sprintf("cliente-%d", i%20)
		msgs = append(msgs, Message{Topic: "pedidos", Key: []byte(key), Value: []byte(fmt.Sprintf("%s#%d", key, i/20))})
	}
	results := sendAll(t, p, msgs)
	for i, r := range results {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
		if want := keyPartition(msgs[i].Key, 6); r.Partition != want {
			t.Fatalf("clave %s en p%d; murmur2 dice p%d", msgs[i].Key, r.Partition, want)
		}
		got := c.records("pedidos", r.Partition)[r.Offset]
		if string(got.Value) != string(msgs[i].Value) || string(got.Key) != string(msgs[i].Key) {
			t.Fatalf("offset %d de p%d tiene %q; el resultado decía %q", r.Offset, r.Partition, got.Value, msgs[i].Value)
		}
	}
	// Orden por clave: dentro de cada partición, los valores de una clave en
	// orden creciente.
	for partition := range int32(6) {
		next := map[string]int{}
		for _, r := range c.records("pedidos", partition) {
			var seq int
			fmt.Sscanf(string(r.Value)[len(r.Key)+1:], "%d", &seq)
			if seq != next[string(r.Key)] {
				t.Fatalf("p%d: %s fuera de orden (%d, se esperaba %d)", partition, r.Value, seq, next[string(r.Key)])
			}
			next[string(r.Key)]++
		}
	}
}

// Criterio del issue: sin clave, reparto sticky: lotes grandes, cada uno en
// una partición, y a la larga en varias.
func TestProducer_NoKey_StickyBatchesSpreadOverAllPartitions(t *testing.T) {
	c := newFakeCluster(t, 2, true)
	c.topic("eventos", 0, 1, 0, 1)
	p := newTestProducer(t, c, ProducerConfig{Linger: time.Hour, BatchSize: 1000})
	var msgs []Message
	for i := range 400 {
		msgs = append(msgs, Message{Topic: "eventos", Value: []byte(fmt.Sprintf("valor-%03d", i))})
	}
	ds := make([]*Delivery, len(msgs))
	for i, m := range msgs {
		ds[i] = p.Send(testCtx(t), m)
	}
	if err := p.Flush(testCtx(t)); err != nil { // el último lote de cada partición no está lleno
		t.Fatal(err)
	}
	for _, d := range ds {
		if r := d.Result(); r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	used := 0
	for partition := range int32(4) {
		if len(c.records("eventos", partition)) > 0 {
			used++
		}
	}
	c.mu.Lock()
	batches := len(c.attempts)
	c.mu.Unlock()
	// El bucle elige la partición al añadir cada mensaje a un lote, así que
	// tras cerrar un lote el siguiente mensaje ya va a otra partición, por
	// deprisa que llegue la ráfaga. Con la elección en Send, una ráfaga más
	// rápida que el bucle iba entera a una partición (falla con -cpu 1).
	if used < 2 {
		t.Fatalf("solo se usó %d partición de 4", used)
	}
	// Unos 30 bytes por mensaje y lotes de 1000: unos 30 lotes, no 400.
	if batches > 40 {
		t.Fatalf("%d lotes para 400 mensajes sin clave: el reparto no es sticky", batches)
	}
}

// Criterio del issue: agrupa por linger y por tamaño.
func TestProducer_Batching_ByLingerAndBySize(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0)
	// Por linger: 50 mensajes pequeños seguidos salen en uno o dos lotes.
	p := newTestProducer(t, c, ProducerConfig{Linger: 50 * time.Millisecond, BatchSize: 1 << 20})
	var msgs []Message
	for i := range 50 {
		msgs = append(msgs, Message{Topic: "t", Partition: part(0), Value: []byte{byte(i)}})
	}
	start := time.Now()
	for _, r := range sendAll(t, p, msgs) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	if n := c.attemptsTo(0); n > 2 {
		t.Fatalf("%d lotes para 50 mensajes con linger 50 ms", n)
	}
	if d := time.Since(start); d < 40*time.Millisecond {
		t.Fatalf("el lote salió a los %v, antes de linger", d)
	}

	// Por tamaño: con linger de una hora, un lote lleno sale sin esperar.
	q := newTestProducer(t, c, ProducerConfig{Linger: time.Hour, BatchSize: 500})
	start = time.Now()
	var big []Message
	for range 20 {
		big = append(big, Message{Topic: "t", Partition: part(0), Value: make([]byte, 100)})
	}
	ds := make([]*Delivery, len(big))
	for i, m := range big {
		ds[i] = q.Send(testCtx(t), m)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if r := ds[0].Wait(ctx); r.Err != nil || time.Since(start) > 2*time.Second {
		t.Fatalf("el primer lote lleno no salió sin linger: %v tras %v", r.Err, time.Since(start))
	}
}

// Criterio del issue (F10): ante NOT_LEADER, refresca metadatos y reintenta en
// el líder nuevo.
func TestProducer_LeaderMoved_RefreshesMetadataAndRetries(t *testing.T) {
	c := newFakeCluster(t, 3, true)
	c.topic("pedidos", 0)
	p := newTestProducer(t, c, ProducerConfig{})
	if r := p.Produce(testCtx(t), Message{Topic: "pedidos", Value: []byte("antes")}); r.Err != nil || r.Offset != 0 {
		t.Fatalf("primer mensaje: %+v", r)
	}
	c.setLeader("pedidos", 0, 2) // el líder pasa de n1 a n3; la caché aún dice n1
	if r := p.Produce(testCtx(t), Message{Topic: "pedidos", Value: []byte("después")}); r.Err != nil || r.Offset != 1 {
		t.Fatalf("tras mover el líder: %+v", r)
	}
	if c.attemptsTo(0) != 2 || c.attemptsTo(2) != 1 {
		t.Fatalf("intentos: n1 %d, n3 %d; se esperaban 2 (uno rechazado) y 1", c.attemptsTo(0), c.attemptsTo(2))
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.metaCalls != 2 {
		t.Fatalf("%d llamadas a GetMetadata; se esperaban 2 (inicial y tras NOT_LEADER)", c.metaCalls)
	}
}

// ADR-011: justo después de crear un tema, su líder puede no tenerlo abierto.
func TestProducer_PartitionNotOpenYet_RetriedUntilWritten(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("nuevo", 0)
	c.hook = func(_ int, _ topicPartition, n int) pb.ErrorCode {
		if n < 3 {
			return pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION
		}
		return pb.ErrorCode_ERROR_CODE_NONE
	}
	p := newTestProducer(t, c, ProducerConfig{})
	if r := p.Produce(testCtx(t), Message{Topic: "nuevo", Value: []byte("x")}); r.Err != nil || r.Offset != 0 {
		t.Fatalf("%+v", r)
	}
	if n := c.attemptsTo(0); n != 4 {
		t.Fatalf("%d intentos; se esperaban 3 rechazos y 1 escritura", n)
	}
}

// Criterio del issue (F17): retroceso exponencial con jitter.
func TestProducer_Backoff_GrowsExponentiallyCappedWithJitter(t *testing.T) {
	p := &Producer{cfg: ProducerConfig{RetryBackoff: 100 * time.Millisecond, MaxRetryBackoff: time.Second}}
	p.jitter = func() float64 { return 0 }
	want := []time.Duration{50, 100, 200, 400, 500, 500}
	for i, w := range want {
		if got := p.backoff(i + 1); got != w*time.Millisecond {
			t.Errorf("intento %d sin jitter: %v; se esperaba %v", i+1, got, w*time.Millisecond)
		}
	}
	p.jitter = func() float64 { return 0.999 }
	if got := p.backoff(3); got < 399*time.Millisecond || got > 400*time.Millisecond {
		t.Errorf("intento 3 con jitter máximo: %v; se esperaba casi 400 ms", got)
	}
	// Con el jitter real, dos esperas del mismo intento casi nunca coinciden.
	p.jitter = func() float64 { return float64(time.Now().UnixNano()%1000) / 1000 }
	seen := map[time.Duration]bool{}
	for range 20 {
		seen[p.backoff(4)] = true
		time.Sleep(time.Microsecond)
	}
	if len(seen) < 5 {
		t.Errorf("el jitter dio solo %d esperas distintas en 20", len(seen))
	}
}

// Criterio del issue (F17): presupuesto de reintentos. Con un líder que
// siempre rechaza, los intentos reales no se disparan: como mucho los lotes
// nuevos más el presupuesto.
func TestProducer_LeaderAlwaysRejects_RetriesBoundedByBudget(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0, 0, 0, 0)
	c.hook = func(int, topicPartition, int) pb.ErrorCode { return pb.ErrorCode_ERROR_CODE_NOT_LEADER }
	p := newTestProducer(t, c, ProducerConfig{Linger: time.Millisecond, DeliveryTimeout: 5 * time.Second,
		RetryBackoff: time.Millisecond, MaxRetryBackoff: 2 * time.Millisecond})
	var msgs []Message
	for i := range 100 {
		msgs = append(msgs, Message{Topic: "t", Partition: part(int32(i % 4)), Value: []byte("x")})
		time.Sleep(200 * time.Microsecond) // lotes de pocos mensajes: muchos lotes nuevos
	}
	results := sendAll(t, p, msgs)
	budgetErrs := 0
	for _, r := range results {
		if r.Err == nil {
			t.Fatal("se escribió un mensaje que el líder rechaza siempre")
		}
		if errors.Is(r.Err, ErrRetryBudgetExhausted) {
			budgetErrs++
		}
	}
	if budgetErrs == 0 {
		t.Fatal("ningún mensaje falló por el presupuesto")
	}
	c.mu.Lock()
	attempts := len(c.attempts)
	c.mu.Unlock()
	if int64(attempts) != p.Attempts() {
		t.Fatalf("Attempts() = %d y el servidor vio %d", p.Attempts(), attempts)
	}
	// Cada lote hace su primer intento; los reintentos salen del presupuesto:
	// 10 de partida más un 10 % de los lotes. Hay como mucho un lote por
	// mensaje, así que los intentos no pasan de 100 + 10 + 10.
	if limit := 100 + retryBudgetMax + 100/10; attempts > limit {
		t.Fatalf("%d intentos para 100 mensajes; el presupuesto los limita a %d", attempts, limit)
	}
}

// Los resultados indeterminados no se reintentan: sin identidad de productor,
// reintentar podría duplicar el lote.
func TestProducer_RequestTimedOut_NotRetriedAndReportedIndeterminate(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0)
	c.hook = func(int, topicPartition, int) pb.ErrorCode { return pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT }
	p := newTestProducer(t, c, ProducerConfig{})
	r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("x")})
	if !errors.Is(r.Err, ErrIndeterminate) || Code(r.Err) != pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT {
		t.Fatalf("err %v; se esperaba ErrIndeterminate con REQUEST_TIMED_OUT", r.Err)
	}
	if n := c.attemptsTo(0); n != 1 {
		t.Fatalf("%d intentos; un resultado indeterminado no se reintenta", n)
	}
}

func TestProducer_LeaderDown_InFlightIndeterminateThenNewLeaderUsed(t *testing.T) {
	c := newFakeCluster(t, 2, true)
	c.topic("t", 0)
	p := newTestProducer(t, c, ProducerConfig{RequestTimeout: time.Second})
	if r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("a")}); r.Err != nil {
		t.Fatal(r.Err)
	}
	c.nodes[0].srv.Stop() // el líder cae
	c.setLeader("t", 0, 1)
	r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("b")})
	if !errors.Is(r.Err, ErrIndeterminate) {
		t.Fatalf("con el líder caído: %v; se esperaba ErrIndeterminate", r.Err)
	}
	// El fallo invalidó la caché: el siguiente va al líder nuevo.
	if r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("c")}); r.Err != nil {
		t.Fatalf("tras el cambio de líder: %v", r.Err)
	}
}

func TestProducer_NonRetriableError_ReportedAtOnce(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0)
	c.hook = func(int, topicPartition, int) pb.ErrorCode { return pb.ErrorCode_ERROR_CODE_INVALID_REQUEST }
	p := newTestProducer(t, c, ProducerConfig{})
	r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("x")})
	if Code(r.Err) != pb.ErrorCode_ERROR_CODE_INVALID_REQUEST || c.attemptsTo(0) != 1 {
		t.Fatalf("err %v tras %d intentos", r.Err, c.attemptsTo(0))
	}
}

// Pregunta de defensa: con un lote en vuelo por partición, un reintento no
// deja que el lote siguiente lo adelante.
func TestProducer_RetryWhileNextBatchWaits_OrderKeptAndOneInFlightPerPartition(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0, 0)
	c.delay = 5 * time.Millisecond
	c.hook = func(_ int, tp topicPartition, n int) pb.ErrorCode {
		if tp.partition == 0 && n%2 == 0 { // en p0, cada lote falla la primera vez
			return pb.ErrorCode_ERROR_CODE_NOT_LEADER
		}
		return pb.ErrorCode_ERROR_CODE_NONE
	}
	// Cada lote de p0 necesita un reintento: el presupuesto se sube para que
	// la prueba mida el orden, no el presupuesto.
	p := newTestProducer(t, c, ProducerConfig{Linger: time.Millisecond, BatchSize: 200, RetryBudget: 1})
	var msgs []Message
	for i := range 200 {
		msgs = append(msgs, Message{Topic: "t", Partition: part(int32(i % 2)), Value: []byte(fmt.Sprintf("%03d", i))})
	}
	for _, r := range sendAll(t, p, msgs) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	for partition := range int32(2) {
		recs := c.records("t", partition)
		if len(recs) != 100 {
			t.Fatalf("p%d tiene %d registros", partition, len(recs))
		}
		for i := 1; i < len(recs); i++ {
			if string(recs[i].Value) < string(recs[i-1].Value) {
				t.Fatalf("p%d fuera de orden: %s después de %s", partition, recs[i].Value, recs[i-1].Value)
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.maxInflight != 1 {
		t.Fatalf("hasta %d lotes de una partición en vuelo a la vez; se esperaba 1", c.maxInflight)
	}
}

// Contra el prototipo, GetMetadata no anuncia nodos: todo va al endpoint.
func TestProducer_NoNodesAnnounced_SendsEverythingToTheSeed(t *testing.T) {
	c := newFakeCluster(t, 2, false)
	c.topic("t", 1, 1) // el líder dice n2, pero no hay direcciones
	p := newTestProducer(t, c, ProducerConfig{Seeds: []string{c.nodes[0].addr}})
	for _, r := range sendAll(t, p, []Message{{Topic: "t", Key: []byte("a"), Value: []byte("1")},
		{Topic: "t", Key: []byte("b"), Value: []byte("2")}}) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	if c.attemptsTo(0) == 0 || c.attemptsTo(1) != 0 {
		t.Fatalf("intentos: semilla %d, otro nodo %d", c.attemptsTo(0), c.attemptsTo(1))
	}
}

func TestProducer_AcksNoneAndErrorsBeforeSending(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0)
	p := newTestProducer(t, c, ProducerConfig{Acks: pb.Acks_ACKS_NONE})
	if r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("x")}); r.Err != nil || r.Offset != -1 {
		t.Fatalf("ACKS_NONE: %+v", r)
	}
	if r := p.Produce(testCtx(t), Message{Topic: "nadie", Value: []byte("x")}); Code(r.Err) != pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION {
		t.Fatalf("tema inexistente: %v", r.Err)
	}
	if r := p.Produce(testCtx(t), Message{Topic: "t", Partition: part(5), Value: []byte("x")}); Code(r.Err) != pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION || r.Partition != 5 {
		t.Fatalf("partición inexistente: %+v", r)
	}
}

func TestProducer_FlushAndClose_DeliverPendingAndRefuseNewMessages(t *testing.T) {
	c := newFakeCluster(t, 1, true)
	c.topic("t", 0)
	p := newTestProducer(t, c, ProducerConfig{Linger: time.Hour})
	d1 := p.Send(testCtx(t), Message{Topic: "t", Value: []byte("1")})
	if err := p.Flush(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-d1.Done():
	default:
		t.Fatal("Flush volvió sin entregar el mensaje pendiente")
	}
	d2 := p.Send(testCtx(t), Message{Topic: "t", Value: []byte("2")})
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if r := d2.Wait(testCtx(t)); r.Err != nil || r.Offset != 1 {
		t.Fatalf("Close no entregó el pendiente: %+v", r)
	}
	if r := p.Produce(testCtx(t), Message{Topic: "t", Value: []byte("3")}); !errors.Is(r.Err, ErrProducerClosed) {
		t.Fatalf("tras Close: %v", r.Err)
	}
}

// Muchas goroutines publicando a la vez, con -race.
func TestProducer_ConcurrentSenders_AllDeliveredWithDistinctOffsets(t *testing.T) {
	c := newFakeCluster(t, 3, true)
	c.topic("t", 0, 1, 2)
	p := newTestProducer(t, c, ProducerConfig{Linger: time.Millisecond})
	var wg sync.WaitGroup
	var mu sync.Mutex
	seen := map[[2]int64]bool{}
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				r := p.Produce(testCtx(t), Message{Topic: "t", Key: []byte(fmt.Sprintf("%d-%d", w, i)), Value: []byte("v")})
				if r.Err != nil {
					t.Error(r.Err)
					return
				}
				mu.Lock()
				k := [2]int64{int64(r.Partition), r.Offset}
				if seen[k] {
					t.Errorf("offset repetido %v", k)
				}
				seen[k] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != 800 {
		t.Fatalf("%d entregas distintas de 800", len(seen))
	}
}
