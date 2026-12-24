package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	"github.com/alinadelanoval/bitacora/tests/cluster"
)

// snapshotTimeout acota lo que se espera a cada nodo en una instantánea: un
// nodo pausado no debe retrasar la siguiente.
const snapshotTimeout = 500 * time.Millisecond

// snapshot es el estado de todos los nodos en un instante del escenario, tal
// como lo cuenta cada uno: sus réplicas y contadores (Node.Status) y lo que ve
// del clúster (ClusterStatus).
type snapshot struct {
	Name  string                  `json:"name"`
	TS    string                  `json:"ts"`         // hora de pared, RFC 3339
	Ms    int64                   `json:"elapsed_ms"` // desde el inicio del escenario
	Step  string                  `json:"step,omitempty"`
	Nodes map[string]nodeSnapshot `json:"nodes"`
}

type nodeSnapshot struct {
	Status  json.RawMessage `json:"status,omitempty"`
	Cluster json.RawMessage `json:"cluster,omitempty"`
	Error   string          `json:"error,omitempty"` // por qué falta algo: un nodo muerto o pausado
}

// snapshotter guarda instantáneas en dir. take no espera: las de los pasos se
// toman mientras el escenario sigue, para no mover sus tiempos.
type snapshotter struct {
	c     *cluster.Cluster
	dir   string
	start time.Time

	wg   sync.WaitGroup
	mu   sync.Mutex
	errs []error
}

func newSnapshotter(c *cluster.Cluster, dir string) (*snapshotter, error) {
	if err := os.Mkdir(dir, 0o755); err != nil {
		return nil, err
	}
	return &snapshotter{c: c, dir: dir, start: time.Now()}, nil
}

// take toma la instantánea name en segundo plano.
func (s *snapshotter) take(name, step string) {
	at := time.Now()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.write(name, step, at); err != nil {
			s.mu.Lock()
			s.errs = append(s.errs, err)
			s.mu.Unlock()
		}
	}()
}

// wait espera a las instantáneas en curso y devuelve sus errores de escritura.
func (s *snapshotter) wait() error {
	s.wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	return errors.Join(s.errs...)
}

// write pregunta a todos los nodos a la vez y escribe name.json.
func (s *snapshotter) write(name, step string, at time.Time) error {
	snap := snapshot{Name: name, TS: at.UTC().Format(time.RFC3339Nano), Ms: at.Sub(s.start).Milliseconds(),
		Step: step, Nodes: map[string]nodeSnapshot{}}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, n := range s.c.Nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ns := askNode(n)
			mu.Lock()
			snap.Nodes[n.ID] = ns
			mu.Unlock()
		}()
	}
	wg.Wait()
	b, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(s.dir, name+".json"), append(b, '\n'), 0o644)
}

// askNode pide a n, por su dirección interna, Node.Status y ClusterStatus.
func askNode(n *cluster.Node) nodeSnapshot {
	ctx, cancel := context.WithTimeout(context.Background(), snapshotTimeout)
	defer cancel()
	var ns nodeSnapshot
	var errs []error
	if st, err := controllerv1.NewNodeClient(n.Conn).Status(ctx, &controllerv1.NodeStatusRequest{}); err != nil {
		errs = append(errs, fmt.Errorf("Node.Status: %w", err))
	} else {
		ns.Status = marshal(st)
	}
	if cs, err := controllerv1.NewControllerClient(n.Conn).ClusterStatus(ctx, &controllerv1.ClusterStatusRequest{}); err != nil {
		errs = append(errs, fmt.Errorf("ClusterStatus: %w", err))
	} else {
		ns.Cluster = marshal(cs)
	}
	if err := errors.Join(errs...); err != nil {
		ns.Error = err.Error()
	}
	return ns
}

// marshal escribe m en JSON con los nombres de campo del proto.
func marshal(m proto.Message) json.RawMessage {
	b, _ := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(m)
	return b
}
