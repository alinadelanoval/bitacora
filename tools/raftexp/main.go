// Command raftexp mide la elección de líder de internal/raft con cinco nodos
// sobre la red en memoria y la configuración por defecto (plazo de elección
// en [500 ms, 1000 ms), latido cada 50 ms, retraso de red de 1 a 5 ms).
//
//	raftexp -out evidence/phase-2-native/EXP-NNN-…/ [-runs 30]
//
// Tres escenarios, cada uno repetido -runs veces con nodos y directorios
// nuevos:
//
//   - startup: tiempo hasta que los cinco nodos reconocen al mismo líder.
//   - failover: se detiene el líder; tiempo hasta que los otros cuatro
//     reconocen a uno nuevo con un término mayor.
//   - rejoin: se aísla un seguidor 3 s y se reconecta; se observa 2 s si el
//     líder o el término cambian. Se ejecuta con el pre-voto activado y
//     desactivado.
//
// Escribe runs.ndjson (una línea por repetición) y summary.json. Sale con 0 si
// todas las repeticiones terminan y con 1 si alguna supera su plazo.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/alinadelanoval/bitacora/internal/raft"
)

// result es una repetición de un escenario.
type result struct {
	Scenario      string  `json:"scenario"`
	Run           int     `json:"run"`
	PreVote       bool    `json:"prevote"`
	Millis        float64 `json:"ms,omitempty"`         // startup y failover
	LeaderChanged bool    `json:"leader_changed"`       // rejoin
	TermDelta     uint64  `json:"term_delta"`           // rejoin
	TimedOut      bool    `json:"timed_out,omitempty"`  // no terminó en su plazo
	FinalTerm     uint64  `json:"final_term,omitempty"` // término del líder al terminar
}

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("raftexp", flag.ContinueOnError)
	fs.SetOutput(stderr)
	out := fs.String("out", "", "carpeta de salida")
	runs := fs.Int("runs", 30, "repeticiones por escenario")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *out == "" || *runs < 1 {
		fmt.Fprintln(stderr, "raftexp: -out es obligatorio y -runs debe ser positivo")
		return 2
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		fmt.Fprintln(stderr, "raftexp:", err)
		return 2
	}

	var results []result
	for i := range *runs {
		results = append(results, startup(i), failover(i), rejoin(i, true), rejoin(i, false))
	}
	if err := write(*out, results); err != nil {
		fmt.Fprintln(stderr, "raftexp:", err)
		return 2
	}
	for _, r := range results {
		if r.TimedOut {
			return 1
		}
	}
	return 0
}

// group es un grupo de cinco nodos sobre una red en memoria.
type group struct {
	net   *raft.MemNetwork
	ids   []raft.NodeID
	nodes map[raft.NodeID]*raft.Node
	root  string
}

func newGroup(prevote bool) (*group, error) {
	root, err := os.MkdirTemp("", "raftexp-*")
	if err != nil {
		return nil, err
	}
	g := &group{net: raft.NewMemNetwork(), nodes: make(map[raft.NodeID]*raft.Node), root: root}
	g.net.SetDelay(time.Millisecond, 5*time.Millisecond)
	for i := 1; i <= 5; i++ {
		g.ids = append(g.ids, raft.NodeID(fmt.Sprintf("n%d", i)))
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, id := range g.ids {
		dir := filepath.Join(root, string(id))
		if err := os.Mkdir(dir, 0o755); err != nil {
			return nil, err
		}
		cfg := raft.DefaultConfig(id, others(g.ids, id), dir)
		cfg.PreVote = prevote
		cfg.Logger = quiet
		n, err := raft.NewNode(cfg, discardFSM{}, g.net.Transport(id), raft.NewStateStore(dir))
		if err != nil {
			return nil, err
		}
		g.net.Register(id, n)
		g.nodes[id] = n
	}
	for _, n := range g.nodes {
		n.Start()
	}
	return g, nil
}

// discardFSM es una máquina de estados que no hace nada: el experimento solo
// mide elecciones.
type discardFSM struct{}

func (discardFSM) Apply(raft.CommittedEntry) any { return nil }

func (g *group) close() {
	for _, n := range g.nodes {
		n.Stop()
	}
	os.RemoveAll(g.root)
}

// leader devuelve el líder reconocido por todos los nodos de ids, si lo hay.
func (g *group) leader(ids []raft.NodeID) (raft.Status, bool) {
	first := g.nodes[ids[0]].Status()
	if first.Leader == "" || !slices.Contains(ids, first.Leader) {
		return raft.Status{}, false
	}
	for _, id := range ids[1:] {
		st := g.nodes[id].Status()
		if st.Leader != first.Leader || st.Term != first.Term {
			return raft.Status{}, false
		}
	}
	st := g.nodes[first.Leader].Status()
	return st, st.Role == raft.Leader && st.Term == first.Term
}

// waitLeader espera un líder reconocido por ids que cumpla ok, como mucho
// timeout, y devuelve el líder y el tiempo transcurrido desde start.
func (g *group) waitLeader(ids []raft.NodeID, start time.Time, timeout time.Duration, ok func(raft.Status) bool) (raft.Status, time.Duration, bool) {
	for time.Since(start) < timeout {
		if st, found := g.leader(ids); found && ok(st) {
			return st, time.Since(start), true
		}
		time.Sleep(time.Millisecond)
	}
	return raft.Status{}, time.Since(start), false
}

func startup(run int) result {
	r := result{Scenario: "startup", Run: run, PreVote: true}
	g, err := newGroup(true)
	if err != nil {
		r.TimedOut = true
		return r
	}
	defer g.close()
	st, d, ok := g.waitLeader(g.ids, time.Now(), 10*time.Second, func(raft.Status) bool { return true })
	r.Millis, r.TimedOut, r.FinalTerm = ms(d), !ok, st.Term
	return r
}

func failover(run int) result {
	r := result{Scenario: "failover", Run: run, PreVote: true}
	g, err := newGroup(true)
	if err != nil {
		r.TimedOut = true
		return r
	}
	defer g.close()
	old, _, ok := g.waitLeader(g.ids, time.Now(), 10*time.Second, func(raft.Status) bool { return true })
	if !ok {
		r.TimedOut = true
		return r
	}
	time.Sleep(500 * time.Millisecond) // régimen estable antes del fallo
	start := time.Now()
	g.nodes[old.ID].Stop()
	st, d, ok := g.waitLeader(others(g.ids, old.ID), start, 10*time.Second, func(s raft.Status) bool { return s.Term > old.Term })
	r.Millis, r.TimedOut, r.FinalTerm = ms(d), !ok, st.Term
	return r
}

func rejoin(run int, prevote bool) result {
	r := result{Scenario: "rejoin", Run: run, PreVote: prevote}
	g, err := newGroup(prevote)
	if err != nil {
		r.TimedOut = true
		return r
	}
	defer g.close()
	before, _, ok := g.waitLeader(g.ids, time.Now(), 10*time.Second, func(raft.Status) bool { return true })
	if !ok {
		r.TimedOut = true
		return r
	}
	follower := others(g.ids, before.ID)[0]
	g.net.Isolate(follower)
	time.Sleep(3 * time.Second)
	g.net.Heal()
	time.Sleep(2 * time.Second)
	after, _, ok := g.waitLeader(g.ids, time.Now(), 10*time.Second, func(raft.Status) bool { return true })
	r.TimedOut = !ok
	r.LeaderChanged = after.ID != before.ID
	r.TermDelta = after.Term - before.Term
	r.FinalTerm = after.Term
	return r
}

// summary resume las repeticiones de un escenario.
type summary struct {
	Scenario      string  `json:"scenario"`
	PreVote       bool    `json:"prevote"`
	Runs          int     `json:"runs"`
	TimedOut      int     `json:"timed_out"`
	MinMs         float64 `json:"min_ms,omitempty"`
	MedianMs      float64 `json:"median_ms,omitempty"`
	P95Ms         float64 `json:"p95_ms,omitempty"`
	MaxMs         float64 `json:"max_ms,omitempty"`
	Over2s        int     `json:"over_2s,omitempty"`
	LeaderChanges int     `json:"leader_changes,omitempty"`
	TermIncreases int     `json:"term_increases,omitempty"`
	MaxTermDelta  uint64  `json:"max_term_delta,omitempty"`
}

func summarize(results []result) []summary {
	type key struct {
		scenario string
		prevote  bool
	}
	var order []key
	groups := make(map[key][]result)
	for _, r := range results {
		k := key{r.Scenario, r.PreVote}
		if _, seen := groups[k]; !seen {
			order = append(order, k)
		}
		groups[k] = append(groups[k], r)
	}
	var out []summary
	for _, k := range order {
		rs := groups[k]
		s := summary{Scenario: k.scenario, PreVote: k.prevote, Runs: len(rs)}
		var times []float64
		for _, r := range rs {
			if r.TimedOut {
				s.TimedOut++
			}
			if r.Millis > 0 {
				times = append(times, r.Millis)
				if r.Millis > 2000 {
					s.Over2s++
				}
			}
			if r.LeaderChanged {
				s.LeaderChanges++
			}
			if r.TermDelta > 0 {
				s.TermIncreases++
			}
			s.MaxTermDelta = max(s.MaxTermDelta, r.TermDelta)
		}
		if len(times) > 0 {
			slices.Sort(times)
			s.MinMs, s.MaxMs = times[0], times[len(times)-1]
			s.MedianMs = times[len(times)/2]
			s.P95Ms = times[(len(times)*95+99)/100-1]
		}
		out = append(out, s)
	}
	return out
}

func write(dir string, results []result) error {
	f, err := os.Create(filepath.Join(dir, "runs.ndjson"))
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	for _, r := range results {
		if err := enc.Encode(r); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	data, err := json.MarshalIndent(summarize(results), "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "summary.json"), append(data, '\n'), 0o644)
}

func others(ids []raft.NodeID, id raft.NodeID) []raft.NodeID {
	var out []raft.NodeID
	for _, p := range ids {
		if p != id {
			out = append(out, p)
		}
	}
	return out
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}
