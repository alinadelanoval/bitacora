package faults

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"
)

// TestEXP005 ejecuta el experimento EXP-005 sobre cinco procesos reales y
// escribe una línea NDJSON por repetición en $BITACORA_EXP005_OUT/runs.ndjson.
// Sin esa variable, no se ejecuta.
//
//	BITACORA_EXP005_OUT=evidence/phase-2-native/EXP-005-raft-processes \
//	BITACORA_EXP005_RUNS=20 go test -count=1 -run TestEXP005 -timeout 30m ./tests/faults
func TestEXP005(t *testing.T) {
	out := os.Getenv("BITACORA_EXP005_OUT")
	if out == "" {
		t.Skip("experimento: requiere BITACORA_EXP005_OUT")
	}
	if !filepath.IsAbs(out) {
		// go test ejecuta las pruebas en el directorio del paquete.
		out = filepath.Join("..", "..", out)
	}
	runs := 20
	if s := os.Getenv("BITACORA_EXP005_RUNS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			t.Fatal(err)
		}
		runs = n
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(out, "runs.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	enc := json.NewEncoder(f)

	for r := range runs {
		rec := runFailover(t, r)
		if err := enc.Encode(rec); err != nil {
			t.Fatal(err)
		}
	}
	for r := range max(runs/2, 1) {
		rec := runRestartAll(t, r)
		if err := enc.Encode(rec); err != nil {
			t.Fatal(err)
		}
	}
}

// expRun es una línea de runs.ndjson.
type expRun struct {
	Scenario      string    `json:"scenario"`
	Run           int       `json:"run"`
	Confirmed     int       `json:"confirmed"`   // comandos confirmados al cliente
	Unknown       int       `json:"unknown"`     // comandos con resultado desconocido
	Lost          int       `json:"lost"`        // confirmados que faltan en algún nodo al final
	RecoveryMs    float64   `json:"recovery_ms"` // de la caída al primer comando confirmado después
	ProposeMs     []float64 `json:"propose_ms"`  // latencia de cada propuesta confirmada en régimen estable
	ProposeP50Ms  float64   `json:"propose_p50_ms"`
	ProposeMaxMs  float64   `json:"propose_max_ms"`
	NewLeader     string    `json:"new_leader,omitempty"`
	KilledLeader  string    `json:"killed_leader,omitempty"`
	FinishedAtUTC time.Time `json:"finished_at"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// timedProposals propone count comandos y devuelve el último nodo que
// confirmó y la latencia de cada propuesta confirmada.
func timedProposals(c *cluster, prefix string, count int, confirmed map[string]bool, rec *expRun) string {
	var leader string
	for i := range count {
		cmd := fmt.Sprintf("%s-%03d", prefix, i)
		start := time.Now()
		by := c.propose(cmd)
		if by == "" {
			rec.Unknown++
			continue
		}
		confirmed[cmd] = true
		leader = by
		rec.ProposeMs = append(rec.ProposeMs, ms(time.Since(start)))
	}
	return leader
}

func summarize(rec *expRun, confirmed map[string]bool) {
	rec.Confirmed = len(confirmed)
	s := slices.Clone(rec.ProposeMs)
	slices.Sort(s)
	if len(s) > 0 {
		rec.ProposeP50Ms, rec.ProposeMaxMs = s[len(s)/2], s[len(s)-1]
	}
	rec.FinishedAtUTC = time.Now().UTC()
}

// runFailover: 20 comandos, SIGKILL al líder, tiempo hasta el primer comando
// confirmado por otro líder, 10 comandos más, el antiguo líder vuelve y todos
// los nodos deben tener todo lo confirmado.
func runFailover(t *testing.T, r int) expRun {
	c := newCluster(t)
	defer c.close()
	rec := expRun{Scenario: "leader_sigkill", Run: r}
	confirmed := map[string]bool{}
	timedProposals(c, "warm", 3, confirmed, &expRun{}) // espera al primer líder; no se mide
	leader := c.byID(timedProposals(c, "antes", 20, confirmed, &rec))

	c.kill(leader)
	start := time.Now()
	if by := c.propose("primero-tras-caida"); by != "" {
		confirmed["primero-tras-caida"] = true
		rec.NewLeader = by
	}
	rec.RecoveryMs = ms(time.Since(start))
	rec.KilledLeader = leader.id
	timedProposals(c, "despues", 10, confirmed, &expRun{})

	c.start(leader, false)
	c.checkApplied(confirmed) // falla la prueba si falta alguno
	summarize(&rec, confirmed)
	return rec
}

// runRestartAll: 20 comandos, SIGKILL a los cinco, se relanzan y se mide el
// tiempo hasta el primer comando confirmado; todo lo anterior debe seguir.
func runRestartAll(t *testing.T, r int) expRun {
	c := newCluster(t)
	defer c.close()
	rec := expRun{Scenario: "all_sigkill_restart", Run: r}
	confirmed := map[string]bool{}
	timedProposals(c, "warm", 3, confirmed, &expRun{})
	timedProposals(c, "antes", 20, confirmed, &rec)

	for _, n := range c.nodes {
		c.kill(n)
	}
	start := time.Now()
	for _, n := range c.nodes {
		c.start(n, false)
	}
	if by := c.propose("primero-tras-reinicio"); by != "" {
		confirmed["primero-tras-reinicio"] = true
		rec.NewLeader = by
	}
	rec.RecoveryMs = ms(time.Since(start))
	c.checkApplied(confirmed)
	summarize(&rec, confirmed)
	return rec
}
