package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// errNoLeader indica que la operación no se envió: ningún nodo dio la
// dirección de la líder de la partición. No pudo tener efecto.
var errNoLeader = errors.New("sin líder conocido")

// router envía cada operación al nodo que lidera la partición. Aprende la
// líder con GetMetadata y la olvida ante cualquier error, para volver a
// preguntar en la operación siguiente. Nunca repite una operación por su
// cuenta: una repetición en el log es siempre un efecto del sistema.
//
// Si la implementación no anuncia nodos, como el prototipo, todas las
// particiones van al endpoint que respondió.
type router struct {
	seeds []string
	opts  []grpc.DialOption

	mu      sync.Mutex
	clients map[string]*client.Client // por dirección
	leaders map[int32]string          // dirección de la líder de cada partición de topic
	epochs  map[int32]int32           // época de esa líder, según los metadatos
	topic   string

	// value da el valor que se anota de un registro leído.
	value func([]byte) string
}

// newRouter devuelve un router que descubre el clúster desde seeds.
func newRouter(seeds []string, topic string, opts ...grpc.DialOption) *router {
	return &router{seeds: seeds, topic: topic, opts: opts, value: func(v []byte) string { return string(v) },
		clients: map[string]*client.Client{}, leaders: map[int32]string{}, epochs: map[int32]int32{}}
}

// parseVia lee «anunciada=real,…» y devuelve la opción que conecta con la
// dirección real cuando se pide la anunciada. Sirve para poner un intermediario
// entre la carga y los nodos sin que estos lo sepan.
func parseVia(s string) (grpc.DialOption, error) {
	if s == "" {
		return grpc.EmptyDialOption{}, nil
	}
	via := map[string]string{}
	for _, p := range strings.Split(s, ",") {
		from, to, ok := strings.Cut(p, "=")
		if !ok || from == "" || to == "" {
			return nil, fmt.Errorf("-via: %q no tiene la forma anunciada=real", p)
		}
		via[from] = to
	}
	return grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
		if to, ok := via[addr]; ok {
			addr = to
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}), nil
}

func (r *router) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.clients {
		c.Close()
	}
}

func (r *router) client(addr string) (*client.Client, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.clients[addr]; ok {
		return c, nil
	}
	// La espera entre reconexiones se limita a 1 s: por defecto crece hasta dos
	// minutos, y un nodo reiniciado seguiría pareciendo caído.
	c, err := client.Dial("passthrough:///"+addr, append([]grpc.DialOption{grpc.WithConnectParams(grpc.ConnectParams{
		Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
		MinConnectTimeout: time.Second,
	})}, r.opts...)...)
	if err != nil {
		return nil, err
	}
	r.clients[addr] = c
	return c, nil
}

// createTopic crea el tema por la primera semilla que lo consiga. Todas las
// peticiones llevan el mismo requestID, así que repetirla es seguro.
func (r *router) createTopic(ctx context.Context, requestID string, partitions, rf int32) error {
	var errs []error
	for _, addr := range r.seeds {
		c, err := r.client(addr)
		if err == nil {
			_, err = c.CreateTopic(ctx, requestID, r.topic, partitions, rf)
		}
		if err == nil {
			return nil
		}
		errs = append(errs, fmt.Errorf("%s: %w", addr, err))
	}
	return errors.Join(errs...)
}

// leader devuelve la conexión con la líder de part.
func (r *router) leader(ctx context.Context, part int32) (*client.Client, error) {
	r.mu.Lock()
	addr := r.leaders[part]
	r.mu.Unlock()
	if addr == "" {
		var err error
		if addr, err = r.discover(ctx, part); err != nil {
			return nil, err
		}
	}
	return r.client(addr)
}

// discover pregunta a las semillas por la líder de part. Elige la respuesta con
// mayor época: un nodo aislado sigue anunciando a la líder antigua.
func (r *router) discover(ctx context.Context, part int32) (string, error) {
	type answer struct {
		addr  string
		epoch int32
	}
	ctx, cancel := context.WithTimeout(ctx, discoverTimeout)
	defer cancel()
	answers := make(chan answer, len(r.seeds))
	for _, seed := range r.seeds {
		go func() {
			a := answer{epoch: -1}
			defer func() { answers <- a }()
			c, err := r.client(seed)
			if err != nil {
				return
			}
			resp, err := c.Admin.GetMetadata(ctx, &pb.GetMetadataRequest{Topics: []string{r.topic}})
			if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
				return
			}
			for _, p := range resp.GetTopics()[0].GetPartitions() {
				if p.GetPartition() != part {
					continue
				}
				if len(resp.GetNodes()) == 0 {
					a = answer{seed, p.GetLeaderEpoch()}
				}
				for _, n := range resp.GetNodes() {
					if n.GetNodeId() == p.GetLeaderId() {
						a = answer{n.GetAddress(), p.GetLeaderEpoch()}
					}
				}
			}
		}()
	}
	best := answer{epoch: -1}
	for range r.seeds {
		if a := <-answers; a.epoch > best.epoch {
			best = a
		}
	}
	if best.addr == "" {
		return "", fmt.Errorf("%w: %s-%d", errNoLeader, r.topic, part)
	}
	r.mu.Lock()
	r.leaders[part] = best.addr
	r.epochs[part] = best.epoch
	r.mu.Unlock()
	return best.addr, nil
}

// done olvida a la líder de part si la operación falló, y devuelve err.
func (r *router) done(part int32, err error) error {
	if err != nil {
		r.mu.Lock()
		delete(r.leaders, part)
		r.mu.Unlock()
	}
	return err
}

func (r *router) produce(ctx context.Context, part int32, acks pb.Acks, timeoutMs int32, recs []record.Record) (int64, error) {
	c, err := r.leader(ctx, part)
	if err != nil {
		return -1, err
	}
	off, err := c.Produce(ctx, r.topic, part, acks, timeoutMs, recs)
	return off, r.done(part, err)
}

func (r *router) fetch(ctx context.Context, part int32, offset int64) ([]record.Record, int64, error) {
	c, err := r.leader(ctx, part)
	if err != nil {
		return nil, 0, err
	}
	recs, hw, err := c.Fetch(ctx, r.topic, part, offset, fetchBytes, 0)
	return recs, hw, r.done(part, err)
}

// bounds devuelve el primer offset de part y su high watermark. Si la
// implementación no tiene ListOffsets, usa el high watermark de un Fetch desde
// el 0, que solo sirve mientras nadie borre el principio del log.
func (r *router) bounds(ctx context.Context, part int32) (start, hw int64, err error) {
	c, err := r.leader(ctx, part)
	if err != nil {
		return 0, 0, err
	}
	start, err = c.ListOffsets(ctx, r.topic, part, pb.OffsetPosition_OFFSET_POSITION_EARLIEST, 0)
	if status.Code(err) == codes.Unimplemented {
		_, hw, err = r.fetch(ctx, part, 0)
		return 0, hw, err
	}
	if err == nil {
		hw, err = c.ListOffsets(ctx, r.topic, part, pb.OffsetPosition_OFFSET_POSITION_LATEST, 0)
	}
	if start < 0 {
		start = hw // partición vacía
	}
	return start, hw, r.done(part, err)
}

// leaderEpoch devuelve la época de la líder conocida de part, y false si no se
// conoce ninguna.
func (r *router) leaderEpoch(part int32) (int32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.leaders[part]; !ok {
		return 0, false
	}
	return r.epochs[part], true
}
