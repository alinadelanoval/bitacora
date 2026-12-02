package raft

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

// MemNetwork es una red en memoria entre nodos de un mismo proceso, para
// pruebas. Puede retrasar y perder mensajes, aislar nodos y partir la red en
// grupos. Los fallos se aplican por mensaje y en los dos sentidos: una
// respuesta también puede perderse aunque la petición se procesara.
type MemNetwork struct {
	mu       sync.Mutex
	handlers map[NodeID]Handler
	group    map[NodeID]int // grupo de cada nodo; solo se comunican nodos del mismo grupo
	isolated map[NodeID]bool
	minDelay time.Duration
	maxDelay time.Duration
	dropRate float64 // probabilidad de perder cada mensaje, entre 0 y 1
}

// NewMemNetwork devuelve una red sin retrasos, sin pérdidas y sin particiones.
func NewMemNetwork() *MemNetwork {
	return &MemNetwork{
		handlers: make(map[NodeID]Handler),
		group:    make(map[NodeID]int),
		isolated: make(map[NodeID]bool),
	}
}

// Transport devuelve el Transport con el que envía el nodo id. Los mensajes
// dirigidos a id solo llegan después de Register.
func (n *MemNetwork) Transport(id NodeID) Transport {
	return &memTransport{net: n, from: id}
}

// Register conecta el nodo id a la red: los mensajes dirigidos a id los
// atiende h. Registrar de nuevo un id sustituye su Handler, como al reiniciar
// un nodo.
func (n *MemNetwork) Register(id NodeID, h Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
}

// SetDelay hace que cada mensaje tarde un tiempo aleatorio en [min, max].
func (n *MemNetwork) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.minDelay, n.maxDelay = min, max
}

// SetDropRate hace que cada mensaje se pierda con probabilidad p.
func (n *MemNetwork) SetDropRate(p float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = p
}

// Isolate corta todas las comunicaciones del nodo id.
func (n *MemNetwork) Isolate(id NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.isolated[id] = true
}

// Partition parte la red: los nodos de cada grupo solo se comunican entre sí.
// Los nodos que no aparecen en ningún grupo quedan juntos en uno aparte.
func (n *MemNetwork) Partition(groups ...[]NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.group)
	for i, g := range groups {
		for _, id := range g {
			n.group[id] = i + 1
		}
	}
}

// Heal deshace las particiones y los aislamientos.
func (n *MemNetwork) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.group)
	clear(n.isolated)
}

// route decide si un mensaje de from a to llega, y cuánto tarda. Devuelve el
// Handler del destino, o nil si el mensaje se pierde.
func (n *MemNetwork) route(from, to NodeID) (Handler, time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	h, ok := n.handlers[to]
	if !ok || n.isolated[from] || n.isolated[to] || n.group[from] != n.group[to] {
		return nil, 0
	}
	if n.dropRate > 0 && rand.Float64() < n.dropRate {
		return nil, 0
	}
	delay := n.minDelay
	if n.maxDelay > n.minDelay {
		delay += rand.N(n.maxDelay - n.minDelay + 1)
	}
	return h, delay
}

// memTransport es el Transport de un nodo conectado a un MemNetwork.
type memTransport struct {
	net  *MemNetwork
	from NodeID
}

func (t *memTransport) RequestVote(ctx context.Context, to NodeID, req RequestVoteRequest) (RequestVoteResponse, error) {
	return call(ctx, t, to, func(h Handler) (RequestVoteResponse, error) { return h.HandleRequestVote(ctx, req) })
}

func (t *memTransport) PreVote(ctx context.Context, to NodeID, req PreVoteRequest) (PreVoteResponse, error) {
	return call(ctx, t, to, func(h Handler) (PreVoteResponse, error) { return h.HandlePreVote(ctx, req) })
}

func (t *memTransport) AppendEntries(ctx context.Context, to NodeID, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	return call(ctx, t, to, func(h Handler) (AppendEntriesResponse, error) { return h.HandleAppendEntries(ctx, req) })
}

// call entrega una petición y espera su respuesta aplicando las condiciones de
// la red a la ida y a la vuelta.
func call[Resp any](ctx context.Context, t *memTransport, to NodeID, handle func(Handler) (Resp, error)) (Resp, error) {
	var zero Resp
	h, delay := t.net.route(t.from, to)
	if h == nil {
		return zero, ErrUnreachable
	}
	if err := sleep(ctx, delay); err != nil {
		return zero, err
	}
	resp, err := handle(h)
	if err != nil {
		return zero, err
	}
	back, delay := t.net.route(to, t.from)
	if back == nil {
		return zero, ErrUnreachable
	}
	if err := sleep(ctx, delay); err != nil {
		return zero, err
	}
	return resp, nil
}

// sleep espera d o hasta que ctx venza, lo que ocurra antes.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
