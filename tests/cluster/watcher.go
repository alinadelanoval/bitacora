package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	controllerpb "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// Watcher pregunta a los nodos por su estado. Usa conexiones directas, que los
// fallos de red no cortan: observa el clúster, no participa en él. Necesita
// Config.Clients.
type Watcher struct {
	c     *Cluster
	topic string
	conns []*grpc.ClientConn // dirección para clientes de cada nodo
}

// NewWatcher devuelve un Watcher de la partición 0 de topic, que puede no
// existir todavía. Quien lo crea lo cierra con Close.
func NewWatcher(c *Cluster, topic string) (*Watcher, error) {
	w := &Watcher{c: c, topic: topic}
	for _, n := range c.Nodes {
		conn, err := grpc.NewClient("passthrough:///"+n.ClientAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			w.Close()
			return nil, err
		}
		w.conns = append(w.conns, conn)
	}
	return w, nil
}

// Close cierra las conexiones.
func (w *Watcher) Close() {
	for _, c := range w.conns {
		c.Close()
	}
}

// ask llama a f con cada nodo a la vez y devuelve las respuestas de los que
// contestan en un segundo; uno caído o pausado no retrasa a los demás.
func ask[T any](ctx context.Context, w *Watcher, f func(ctx context.Context, i int) (T, error)) []T {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	type result struct {
		v   T
		err error
	}
	results := make(chan result, len(w.c.Nodes))
	for i := range w.c.Nodes {
		go func() {
			v, err := f(ctx, i)
			results <- result{v, err}
		}()
	}
	var out []T
	for range w.c.Nodes {
		if r := <-results; r.err == nil {
			out = append(out, r.v)
		}
	}
	return out
}

func (w *Watcher) status(ctx context.Context) []*controllerpb.ClusterStatusResponse {
	return ask(ctx, w, func(ctx context.Context, i int) (*controllerpb.ClusterStatusResponse, error) {
		return controllerpb.NewControllerClient(w.c.Nodes[i].Conn).ClusterStatus(ctx, &controllerpb.ClusterStatusRequest{})
	})
}

// Available indica si el controlador tiene registrados todos los nodos, y
// ninguno cercado.
func (w *Watcher) Available(ctx context.Context) bool {
	for _, s := range w.status(ctx) {
		live := 0
		for _, b := range s.GetBrokers() {
			if !b.GetFenced() {
				live++
			}
		}
		if s.GetIsController() && live == len(w.c.Nodes) {
			return true
		}
	}
	return false
}

// Resolve dice qué nodo tiene un papel; es el Resolver de los escenarios.
// Espera hasta diez segundos, porque durante una elección puede no haberlo.
func (w *Watcher) Resolve(ctx context.Context, role string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		var id string
		var err error
		if role == RoleController {
			id, err = controllerOf(w.status(ctx))
		} else {
			id, err = roleIn(role, w.partition(ctx), w.c)
		}
		if err == nil {
			return id, nil
		}
		select {
		case <-ctx.Done():
			return "", err
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// controllerOf elige al controlador de mayor término: uno aislado sigue
// creyéndose el activo hasta que descubre el término nuevo.
func controllerOf(all []*controllerpb.ClusterStatusResponse) (string, error) {
	var best *controllerpb.ClusterStatusResponse
	for _, s := range all {
		if s.GetIsController() && s.GetTerm() >= best.GetTerm() {
			best = s
		}
	}
	if best == nil {
		return "", errors.New("ningún nodo es el controlador activo")
	}
	return best.GetNodeId(), nil
}

// partition devuelve la vista más reciente de la partición 0, o nil.
func (w *Watcher) partition(ctx context.Context) *pb.PartitionMetadata {
	var best *pb.PartitionMetadata
	for _, r := range ask(ctx, w, func(ctx context.Context, i int) (*pb.GetMetadataResponse, error) {
		return pb.NewAdminClient(w.conns[i]).GetMetadata(ctx, &pb.GetMetadataRequest{Topics: []string{w.topic}})
	}) {
		for _, t := range r.GetTopics() {
			for _, p := range t.GetPartitions() {
				if p.GetPartition() == 0 && (best == nil || p.GetLeaderEpoch() > best.GetLeaderEpoch()) {
					best = p
				}
			}
		}
	}
	return best
}

// roleIn dice qué nodo tiene un papel según p, que puede ser nil.
func roleIn(role string, p *pb.PartitionMetadata, c *Cluster) (string, error) {
	switch role {
	case RoleLeader:
		if p.GetLeaderId() != "" {
			return p.GetLeaderId(), nil
		}
	case RoleFollower, RoleFollower2:
		skip := 0
		if role == RoleFollower2 {
			skip = 1
		}
		for _, id := range p.GetIsrIds() {
			if id == p.GetLeaderId() {
				continue
			}
			if skip == 0 {
				return id, nil
			}
			skip--
		}
	case RoleFollowers:
		out := slices.DeleteFunc(slices.Clone(p.GetReplicaIds()), func(id string) bool { return id == p.GetLeaderId() })
		if p.GetLeaderId() != "" && len(out) > 0 {
			return strings.Join(out, ","), nil
		}
	case RoleSpare:
		for _, n := range c.Nodes {
			if p != nil && !slices.Contains(p.GetReplicaIds(), n.ID) {
				return n.ID, nil
			}
		}
	}
	return "", fmt.Errorf("la partición no tiene %s: %v", role, p)
}
