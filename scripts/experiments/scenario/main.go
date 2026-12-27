// Command scenario ejecuta un escenario de fallos sobre un clúster de procesos
// bitacorad con carga, y guarda en una carpeta todo lo que hace falta para
// juzgarlo: configuración, fallos con su hora, historial, informe del Checker,
// registro de cada nodo e instantáneas del estado de los nodos antes, durante y
// después del escenario.
//
//	go run ./scripts/experiments/scenario -scenario f5.txt -out evidence/local/f5-1
//
// Sale con el código del Checker (0 si nada está violado, 1 si algo lo está), o
// con 2 si la ejecución no se completó y no se puede juzgar.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/alinadelanoval/bitacora/tests/cluster"
)

// loadClient es el nombre de la carga en los escenarios: «partition load | rest»
// la deja sin red.
const loadClient = "load"

// startTimeout es el plazo para que el clúster esté disponible y para que la
// carga confirme su primera escritura.
const startTimeout = time.Minute

type options struct {
	Scenario string   `json:"scenario"`
	Workload string   `json:"workload"`
	Nodes    int      `json:"nodes"`
	Acks     string   `json:"acks,omitempty"`     // vacío: el de la carga
	Duration int      `json:"duration,omitempty"` // segundos; 0: la de la carga
	NodeArgs []string `json:"node_args,omitempty"`
	Commit   string   `json:"commit"`
	Started  string   `json:"started"`
	out      string
}

func main() {
	var o options
	var nodeArgs string
	flag.StringVar(&o.Scenario, "scenario", "", "archivo con los pasos (scripts/experiments/README.md)")
	flag.StringVar(&o.out, "out", "", "carpeta de salida; no debe existir")
	flag.StringVar(&o.Workload, "workload", "tools/loadgen/workloads/w5.json", "definición de la carga")
	flag.StringVar(&o.Acks, "acks", "", "sustituye acks de la carga")
	flag.IntVar(&o.Duration, "duration", 0, "sustituye duration_s de la carga")
	flag.IntVar(&o.Nodes, "nodes", 5, "número de nodos")
	flag.StringVar(&nodeArgs, "node-args", "", "argumentos añadidos a todos los nodos, separados por espacios")
	flag.Parse()
	o.NodeArgs = strings.Fields(nodeArgs)
	if o.Scenario == "" || o.out == "" || flag.NArg() > 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	code, err := run(ctx, o)
	if err != nil {
		fmt.Fprintf(os.Stderr, "scenario: %v\n", err)
		code = 2
	}
	os.Exit(code)
}

func run(ctx context.Context, o options) (code int, err error) {
	text, err := os.ReadFile(o.Scenario)
	if err != nil {
		return 2, err
	}
	sc, err := cluster.ParseScenario(string(text), o.Nodes, loadClient)
	if err != nil {
		return 2, fmt.Errorf("%s: %w", o.Scenario, err)
	}
	// Mkdir falla si la carpeta existe: un resultado no se sobrescribe.
	if err := errors.Join(os.MkdirAll(filepath.Dir(o.out), 0o755), os.Mkdir(o.out, 0o755)); err != nil {
		return 2, err
	}
	o.Commit, o.Started = commit(), time.Now().UTC().Format(time.RFC3339)
	conf, _ := json.MarshalIndent(o, "", "  ")
	if err := errors.Join(os.WriteFile(o.path("config.json"), append(conf, '\n'), 0o644),
		os.WriteFile(o.path("scenario.txt"), text, 0o644)); err != nil {
		return 2, err
	}

	tmp, err := os.MkdirTemp("", "bitacora-scenario-")
	if err != nil {
		return 2, err
	}
	defer os.RemoveAll(tmp)
	for _, tool := range []string{"loadgen", "checker"} {
		if out, err := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(tmp, tool),
			"github.com/alinadelanoval/bitacora/tools/"+tool).CombinedOutput(); err != nil {
			return 2, fmt.Errorf("compilar %s: %w\n%s", tool, err, out)
		}
	}
	bin, err := cluster.Build(tmp, false)
	if err != nil {
		return 2, err
	}
	c, err := cluster.Start(cluster.Config{Binary: bin, Size: o.Nodes, Clients: true, Network: true, Args: o.NodeArgs,
		NewDir: func(id string) (string, error) {
			return filepath.Join(tmp, id), os.Mkdir(filepath.Join(tmp, id), 0o755)
		}})
	if err != nil {
		return 2, err
	}
	// Los registros se guardan siempre: son lo que explica una ejecución que
	// no se completó.
	defer func() { err = errors.Join(err, c.Close(), saveLogs(c, o.path("nodes"))) }()

	if err := play(ctx, o, c, sc, tmp); err != nil {
		return 2, err
	}
	return check(ctx, o, filepath.Join(tmp, "checker"))
}

// play espera al clúster, lanza la carga, ejecuta el escenario en cuanto hay
// escrituras confirmadas y espera a que la carga termine.
func play(ctx context.Context, o options, c *cluster.Cluster, sc *cluster.Scenario, tmp string) error {
	b, err := os.ReadFile(o.Workload)
	if err != nil {
		return err
	}
	var load struct{ Topic string }
	if err := json.Unmarshal(b, &load); err != nil {
		return fmt.Errorf("%s: %w", o.Workload, err)
	}
	w, err := cluster.NewWatcher(c, load.Topic)
	if err != nil {
		return err
	}
	defer w.Close()
	if err := waitUntil(ctx, startTimeout, "los nodos no están disponibles", w.Available); err != nil {
		return err
	}
	proxies, err := c.Net.Proxies(loadClient)
	if err != nil {
		return err
	}
	var endpoints, via []string
	for _, n := range c.Nodes {
		endpoints = append(endpoints, n.ClientAddr)
		via = append(via, n.ClientAddr+"="+proxies[n.ClientAddr])
	}
	args := []string{"-endpoint", strings.Join(endpoints, ","), "-via", strings.Join(via, ","),
		"-workload", o.Workload, "-history", o.path("history.ndjson"), "-summary", o.path("summary.json")}
	if o.Acks != "" {
		args = append(args, "-acks", o.Acks)
	}
	if o.Duration > 0 {
		args = append(args, "-duration", fmt.Sprint(o.Duration))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // si algo falla, la carga no se queda en marcha
	var out bytes.Buffer
	cmd := exec.CommandContext(ctx, filepath.Join(tmp, "loadgen"), args...)
	cmd.Stdout, cmd.Stderr = io.MultiWriter(os.Stdout, &out), io.MultiWriter(os.Stderr, &out)
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	err = waitUntil(ctx, startTimeout, "la carga no confirma ninguna escritura", func(context.Context) bool {
		b, _ := os.ReadFile(o.path("history.ndjson"))
		return bytes.Contains(b, []byte(`"result":"ok"`))
	})
	if err != nil {
		return err
	}
	snaps, err := newSnapshotter(c, o.path("metrics"))
	if err != nil {
		return err
	}
	snaps.take("before", "")
	if err := errors.Join(snaps.wait(), runSteps(ctx, o, c, sc, w, snaps)); err != nil {
		return err
	}
	select {
	case <-done:
		return errors.New("la carga terminó antes que el escenario: hace falta una -duration mayor")
	default:
	}
	err = <-done
	// Al terminar la carga, con el clúster ya en calma.
	snaps.take("after", "")
	if werr := errors.Join(snaps.wait(), os.WriteFile(o.path("loadgen.txt"), out.Bytes(), 0o644)); werr != nil {
		return werr
	}
	if err != nil {
		return fmt.Errorf("la carga no completó la lectura final: %w", err)
	}
	return nil
}

// runSteps ejecuta el escenario, anota cada paso en faults.ndjson y toma una
// instantánea al terminar cada uno.
func runSteps(ctx context.Context, o options, c *cluster.Cluster, sc *cluster.Scenario, w *cluster.Watcher,
	snaps *snapshotter) error {
	f, err := os.Create(o.path("faults.ndjson"))
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	enc.SetEscapeHTML(false) // «n1->n2» se escribe tal cual
	var werr error
	n := 0
	err = sc.Run(ctx, c, w.Resolve, func(ft cluster.Fault) {
		n++
		snaps.take(fmt.Sprintf("step-%02d", n), ft.Step)
		werr = errors.Join(werr, enc.Encode(ft))
		fmt.Printf("%7.3f s  %s %v\n", float64(ft.Ms)/1000, ft.Step, ft.Nodes)
	})
	return errors.Join(err, werr, f.Close())
}

// check ejecuta el Checker sobre el historial y devuelve su código de salida.
func check(ctx context.Context, o options, bin string) (int, error) {
	out, err := exec.CommandContext(ctx, bin, "-history", o.path("history.ndjson"),
		"-json", o.path("checker.json")).CombinedOutput()
	os.Stdout.Write(out)
	code := 0
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			return 2, fmt.Errorf("checker: %w", err)
		}
		code = 1
	}
	return code, os.WriteFile(o.path("checker.txt"), out, 0o644)
}

func saveLogs(c *cluster.Cluster, dir string) error {
	err := os.Mkdir(dir, 0o755)
	for _, n := range c.Nodes {
		b, rerr := os.ReadFile(n.Log())
		err = errors.Join(err, rerr, os.WriteFile(filepath.Join(dir, n.ID+".log"), b, 0o644))
	}
	return err
}

func (o options) path(name string) string { return filepath.Join(o.out, name) }

// waitUntil repite cond hasta que se cumple.
func waitUntil(ctx context.Context, limit time.Duration, what string, cond func(context.Context) bool) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	for !cond(ctx) {
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", what, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

// commit identifica la versión del código, con «-dirty» si hay cambios sin
// confirmar.
func commit() string {
	out, err := exec.Command("git", "describe", "--always", "--dirty", "--exclude=*").Output()
	if err != nil {
		return "desconocido"
	}
	return strings.TrimSpace(string(out))
}
