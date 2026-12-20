package controller

import (
	"context"
	"testing"
	"time"
)

// startAgent arranca el agente de m contra los servicios de g y devuelve la
// función que lo detiene.
func startAgent(t *testing.T, g *group, m *member) (*Agent, func()) {
	t.Helper()
	peers := make(map[string]string)
	for _, o := range g.members {
		peers[o.id] = o.addr
	}
	cfg := DefaultAgentConfig(m.id, "client-"+m.id, peers, func() uint64 { return m.fsm.Current().Index() })
	cfg.Interval = 20 * time.Millisecond
	cfg.RPCTimeout = 500 * time.Millisecond
	cfg.Logger = discardLogger
	a, err := NewAgent(cfg)
	if err != nil {
		t.Fatalf("NewAgent: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return a, stop
}

// available indica si, en la imagen de m, node está registrado y disponible.
func available(m *member, node string) bool {
	b, ok := m.log.Current().Broker(node)
	return ok && !b.Fenced
}

func TestAgent_EveryNode_RegistersAndBecomesAvailable(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	agents := make(map[string]*Agent)
	for _, m := range g.members {
		agents[m.id], _ = startAgent(t, g, m)
	}
	for _, m := range g.members {
		for _, n := range g.members {
			eventually(t, m.id+" ve a "+n.id+" disponible", func() bool { return available(m, n.id) })
		}
		b := broker(t, m, m.id)
		if a := agents[m.id]; b.Incarnation != a.Incarnation() || b.Addr != "client-"+m.id {
			t.Errorf("fila de %s = %+v; quiero la encarnación %s", m.id, b, a.Incarnation())
		}
	}
}

func TestAgent_StopsAndComesBack_FencedThenRegisteredWithNewEpoch(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)
	quiet := g.other(c)
	stops := make(map[string]func())
	for _, m := range g.members {
		_, stops[m.id] = startAgent(t, g, m)
	}
	eventually(t, quiet.id+" disponible", func() bool { return available(c, quiet.id) })
	old := broker(t, c, quiet.id)

	// El agente de quiet se detiene: sin heartbeats, el controlador lo cerca
	// y los demás siguen disponibles.
	stops[quiet.id]()
	eventually(t, quiet.id+" cercado", func() bool { return broker(t, c, quiet.id).Fenced })
	if !available(c, c.id) {
		t.Errorf("%s se cercó aunque su agente sigue activo", c.id)
	}

	// Vuelve como un proceso nuevo: otra encarnación, epoch mayor.
	a, _ := startAgent(t, g, quiet)
	eventually(t, quiet.id+" disponible otra vez", func() bool {
		b := broker(t, c, quiet.id)
		return !b.Fenced && b.Incarnation == a.Incarnation()
	})
	if b := broker(t, c, quiet.id); b.Epoch <= old.Epoch {
		t.Errorf("epoch nuevo %d; quiero mayor que %d", b.Epoch, old.Epoch)
	}
}
