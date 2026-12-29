package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// conns reutiliza una conexión gRPC por dirección: la caché de metadatos y el
// productor comparten la de cada nodo.
type conns struct {
	opts []grpc.DialOption
	mu   sync.Mutex
	byAd map[string]*grpc.ClientConn
}

func newConns(opts []grpc.DialOption) *conns {
	return &conns{opts: opts, byAd: map[string]*grpc.ClientConn{}}
}

func (c *conns) get(addr string) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn, ok := c.byAd[addr]; ok {
		return conn, nil
	}
	conn, err := newConn(addr, c.opts)
	if err != nil {
		return nil, err
	}
	c.byAd[addr] = conn
	return conn, nil
}

func (c *conns) close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var errs []error
	for addr, conn := range c.byAd {
		errs = append(errs, conn.Close())
		delete(c.byAd, addr)
	}
	return errors.Join(errs...)
}

// topicMeta es lo que la caché sabe de un tema: la dirección y la época del
// líder de cada partición, y cuándo se pidió.
type topicMeta struct {
	leaders []string // por partición; "" si el líder no tiene dirección conocida
	epochs  []int32  // por partición; 0 si la implementación no tiene épocas
	fetched time.Time
}

// metadataCache descubre con GetMetadata el líder de cada partición y su
// dirección (contrato 1.1, ADR-010) y lo guarda hasta que caduca o se
// invalida. Si la implementación no anuncia nodos, como el prototipo, todas
// las particiones van al endpoint que respondió.
type metadataCache struct {
	seeds  []string
	conns  *conns
	maxAge time.Duration
	now    func() time.Time

	mu       sync.Mutex
	topics   map[string]*topicMeta
	known    []string // direcciones de nodos anunciadas, para preguntar además de las semillas
	answered string   // último nodo que atendió una llamada de anyTargets
	// metaFrom es el último nodo que dio metadatos. Va aparte de answered: un nodo
	// aislado puede dar metadatos y retener los latidos.
	metaFrom string
	fetches  int // llamadas a GetMetadata; lo usan las pruebas
}

func newMetadataCache(seeds []string, c *conns, maxAge time.Duration) *metadataCache {
	return &metadataCache{seeds: seeds, conns: c, maxAge: maxAge, now: time.Now, topics: map[string]*topicMeta{}}
}

// errNoLeaderAddress: los metadatos no dan dirección para el líder de la
// partición (por ejemplo, porque está cercado). Se reintenta.
var errNoLeaderAddress = errors.New("el líder de la partición no tiene dirección conocida")

// partitions devuelve el número de particiones del tema.
func (m *metadataCache) partitions(ctx context.Context, topic string) (int, error) {
	t, err := m.topic(ctx, topic)
	if err != nil {
		return 0, err
	}
	return len(t.leaders), nil
}

// leader devuelve la dirección del líder de la partición y su época, que
// las peticiones llevan en leader_epoch para que una líder atrasada, o un
// cliente atrasado, se note (ADR-017).
func (m *metadataCache) leader(ctx context.Context, topic string, partition int32) (string, int32, error) {
	t, err := m.topic(ctx, topic)
	if err != nil {
		return "", 0, err
	}
	if partition < 0 || int(partition) >= len(t.leaders) {
		return "", 0, &Error{Op: "Produce", Code: pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION}
	}
	if t.leaders[partition] == "" {
		// Entre el cercado de una líder y el nombramiento de la siguiente. No se
		// guarda: quien reintente debe preguntar otra vez, no esperar a maxAge.
		m.invalidate(topic)
		return "", 0, fmt.Errorf("%w: %s-%d", errNoLeaderAddress, topic, partition)
	}
	return t.leaders[partition], t.epochs[partition], nil
}

// invalidate olvida el tema: la siguiente consulta vuelve a pedir metadatos.
func (m *metadataCache) invalidate(topic string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.topics, topic)
}

func (m *metadataCache) topic(ctx context.Context, topic string) (*topicMeta, error) {
	m.mu.Lock()
	t, ok := m.topics[topic]
	m.mu.Unlock()
	if ok && m.now().Sub(t.fetched) < m.maxAge {
		return t, nil
	}
	return m.refresh(ctx, topic)
}

// targets son las direcciones a las que preguntar algo que cualquier nodo
// atiende: los nodos conocidos y, después, las semillas.
func (m *metadataCache) targets() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Compact(slices.Concat(m.known, m.seeds))
}

// anyTargets es targets con el último nodo que respondió en primer lugar: si
// el primero de la lista no contesta, solo se le espera una vez.
func (m *metadataCache) anyTargets() []string {
	m.mu.Lock()
	last := m.answered
	m.mu.Unlock()
	return startingAt(m.targets(), last)
}

// startingAt es targets con addr en primer lugar, si está.
func startingAt(targets []string, addr string) []string {
	if i := slices.Index(targets, addr); i > 0 {
		return slices.Concat([]string{addr}, targets[:i], targets[i+1:])
	}
	return targets
}

// answeredBy anota el nodo que atendió una llamada de anyTargets.
func (m *metadataCache) answeredBy(addr string) {
	m.mu.Lock()
	m.answered = addr
	m.mu.Unlock()
}

// nodeContext acota lo que se espera a un nodo cuando quedan otros por
// probar: la mitad de lo que le queda a ctx. Un nodo que acepta la conexión y
// no contesta (pausado, o vivo pero sin camino al controlador al que reenvía)
// no agota así el plazo de los demás. El último nodo tiene todo lo que queda.
func nodeContext(ctx context.Context, last bool) (context.Context, context.CancelFunc) {
	if dl, ok := ctx.Deadline(); ok && !last {
		return context.WithTimeout(ctx, time.Until(dl)/2)
	}
	return context.WithCancel(ctx)
}

// metadataTimeout limita una petición de metadatos entera, contando todos los
// nodos. Hace falta aunque quien llama no ponga plazo, como Poll: sin él, un
// nodo que no contesta detendría la lectura sin fin.
const metadataTimeout = 5 * time.Second

// refresh pide los metadatos del tema al último nodo que los dio, a los nodos
// conocidos y a las semillas, en ese orden, y se queda con la primera
// respuesta. Mientras quedan otros, cada nodo tiene como mucho la mitad del
// plazo que queda (nodeContext).
func (m *metadataCache) refresh(ctx context.Context, topic string) (*topicMeta, error) {
	m.mu.Lock()
	m.fetches++
	last := m.metaFrom
	m.mu.Unlock()
	targets := startingAt(m.targets(), last)
	ctx, cancel := context.WithTimeout(ctx, metadataTimeout)
	defer cancel()

	var lastErr error
	for i, addr := range targets {
		conn, err := m.conns.get(addr)
		if err != nil {
			lastErr = err
			continue
		}
		nctx, cancelNode := nodeContext(ctx, i == len(targets)-1)
		resp, err := pb.NewAdminClient(conn).GetMetadata(nctx, &pb.GetMetadataRequest{Topics: []string{topic}})
		cancelNode()
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				break
			}
			continue
		}
		m.mu.Lock()
		m.metaFrom = addr
		m.mu.Unlock()
		if err := check("GetMetadata", resp.GetError()); err != nil {
			return nil, err // el nodo respondió: el tema no existe (o no todavía)
		}
		t := &topicMeta{fetched: m.now()}
		nodes := map[string]string{}
		for _, n := range resp.GetNodes() {
			nodes[n.GetNodeId()] = n.GetAddress()
		}
		for _, tm := range resp.GetTopics() {
			if tm.GetTopic() != topic {
				continue
			}
			t.leaders = make([]string, len(tm.GetPartitions()))
			t.epochs = make([]int32, len(tm.GetPartitions()))
			for _, p := range tm.GetPartitions() {
				if i := p.GetPartition(); i >= 0 && int(i) < len(t.leaders) {
					t.epochs[i] = p.GetLeaderEpoch()
					if len(nodes) == 0 {
						t.leaders[i] = addr // un solo endpoint atiende todas las particiones
					} else {
						t.leaders[i] = nodes[p.GetLeaderId()]
					}
				}
			}
		}
		if t.leaders == nil {
			return nil, &Error{Op: "GetMetadata", Code: pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION}
		}
		m.mu.Lock()
		m.topics[topic] = t
		m.known = m.known[:0]
		for _, a := range nodes {
			m.known = append(m.known, a)
		}
		slices.Sort(m.known)
		m.mu.Unlock()
		return t, nil
	}
	if lastErr == nil {
		lastErr = errors.New("sin semillas")
	}
	return nil, fmt.Errorf("GetMetadata de %s: ningún nodo respondió: %w", topic, lastErr)
}
