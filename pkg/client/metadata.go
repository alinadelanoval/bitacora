package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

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
	conn, err := grpc.NewClient(addr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials())}, c.opts...)...)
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

// topicMeta es lo que la caché sabe de un tema: la dirección del líder de
// cada partición y cuándo se pidió.
type topicMeta struct {
	leaders []string // por partición; "" si el líder no tiene dirección conocida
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

	mu      sync.Mutex
	topics  map[string]*topicMeta
	known   []string // direcciones de nodos anunciadas, para preguntar además de las semillas
	fetches int      // llamadas a GetMetadata; lo usan las pruebas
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

// leader devuelve la dirección del líder de la partición.
func (m *metadataCache) leader(ctx context.Context, topic string, partition int32) (string, error) {
	t, err := m.topic(ctx, topic)
	if err != nil {
		return "", err
	}
	if partition < 0 || int(partition) >= len(t.leaders) {
		return "", &Error{Op: "Produce", Code: pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION}
	}
	if t.leaders[partition] == "" {
		return "", fmt.Errorf("%w: %s-%d", errNoLeaderAddress, topic, partition)
	}
	return t.leaders[partition], nil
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

// refresh pide los metadatos del tema a los nodos conocidos y, si ninguno
// responde, a las semillas, en ese orden, y se queda con la primera
// respuesta.
func (m *metadataCache) refresh(ctx context.Context, topic string) (*topicMeta, error) {
	m.mu.Lock()
	m.fetches++
	targets := slices.Concat(m.known, m.seeds)
	m.mu.Unlock()

	var lastErr error
	for _, addr := range slices.Compact(targets) {
		conn, err := m.conns.get(addr)
		if err != nil {
			lastErr = err
			continue
		}
		resp, err := pb.NewAdminClient(conn).GetMetadata(ctx, &pb.GetMetadataRequest{Topics: []string{topic}})
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				break
			}
			continue
		}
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
			for _, p := range tm.GetPartitions() {
				if i := p.GetPartition(); i >= 0 && int(i) < len(t.leaders) {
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
