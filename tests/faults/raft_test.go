package faults

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	raftv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/raft/v1"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// Las pruebas de este archivo lanzan cinco procesos bitacorad reales en
// 127.0.0.1, los matan con SIGKILL y los reinician sobre sus directorios.
// Comprueban que ningún comando confirmado se pierde y que todos los nodos
// aplican la misma secuencia.

// binary es el bitacorad que compila TestMain, con el detector de carreras si
// la prueba se ejecuta con él.
var binary string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "bitacorad-faults-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	binary = filepath.Join(dir, "bitacorad")
	args := []string{"build", "-o", binary}
	if raceEnabled {
		args = append(args, "-race")
	}
	cmd := exec.Command("go", append(args, "github.com/alinadelanoval/bitacora/cmd/bitacorad")...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "compilar bitacorad:", err)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// waitLong acota las esperas de estas pruebas: un proceso compilado con el
// detector de carreras y cinco procesos en una máquina compartida pueden
// tardar varios segundos en elegir líder tras una caída.
const waitLong = 30 * time.Second

// node es un proceso bitacorad de la prueba.
type node struct {
	id   string
	addr string
	// clientAddr, si no está vacía, se pasa como --addr: el nodo se registra
	// en el controlador y envía heartbeats.
	clientAddr string
	dir        string
	cmd        *exec.Cmd
	conn       *grpc.ClientConn
}

// cluster son los cinco procesos de una prueba.
type cluster struct {
	t     *testing.T
	nodes []*node
	last  int // posición del último nodo que confirmó una propuesta
	// auth, si no es nil, arranca los nodos con autenticación por token, y
	// las conexiones de la prueba envían el token de clúster.
	auth *clusterAuth
}

// freeAddrs reserva n puertos libres y distintos de 127.0.0.1. Todos siguen
// abiertos hasta tener los n: si cada uno se cerrara antes de pedir el
// siguiente, el sistema podría devolver el mismo puerto dos veces, y dos
// procesos chocarían. Se cierran antes de lanzar los procesos, así que otro
// programa podría ocuparlos entre medias; en una máquina de pruebas es
// improbable.
func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	out := make([]string, n)
	ls := make([]net.Listener, 0, n)
	defer func() {
		for _, l := range ls {
			l.Close()
		}
	}()
	for i := range out {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		out[i] = l.Addr().String()
	}
	return out
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	return newClusterWith(t, false)
}

// newClusterWith arranca los cinco procesos. Con register, cada uno recibe
// una dirección para clientes y se registra en el controlador.
func newClusterWith(t *testing.T, register bool) *cluster {
	t.Helper()
	return newClusterAuth(t, register, nil)
}

// newClusterAuth es newClusterWith con autenticación si a no es nil.
func newClusterAuth(t *testing.T, register bool, a *clusterAuth) *cluster {
	t.Helper()
	if testing.Short() {
		t.Skip("lanza cinco procesos reales")
	}
	addrs := freeAddrs(t, 10)
	c := &cluster{t: t, auth: a}
	for i, addr := range addrs[:5] {
		n := &node{id: fmt.Sprintf("n%d", i+1), addr: addr, dir: dataDir(t)}
		if register {
			n.clientAddr = addrs[5+i]
		}
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
			c.nodeToken())
		if err != nil {
			t.Fatal(err)
		}
		n.conn = conn
		c.nodes = append(c.nodes, n)
	}
	for _, n := range c.nodes {
		c.start(n, true)
	}
	t.Cleanup(func() {
		c.close()
		if t.Failed() {
			c.dumpLogs()
		}
	})
	return c
}

// dumpLogs muestra el final del registro de cada nodo, para diagnosticar una
// prueba fallida sin repetirla: los directorios de datos se borran al acabar.
func (c *cluster) dumpLogs() {
	const tail = 40
	for _, n := range c.nodes {
		b, err := os.ReadFile(filepath.Join(n.dir, "bitacorad.log"))
		if err != nil {
			c.t.Logf("%s: sin registro: %v", n.id, err)
			continue
		}
		lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
		if len(lines) > tail {
			lines = lines[len(lines)-tail:]
		}
		c.t.Logf("%s: últimas %d líneas de bitacorad.log:\n%s", n.id, len(lines), strings.Join(lines, "\n"))
	}
}

// close mata los procesos que sigan vivos y cierra las conexiones. Se puede
// llamar más de una vez.
func (c *cluster) close() {
	for _, n := range c.nodes {
		c.kill(n)
		n.conn.Close()
	}
}

// dataDir devuelve un directorio vacío para un nodo, que se borra al acabar la
// prueba. Por defecto es el temporal de la prueba; con BITACORA_FAULTS_DATA se
// crea dentro de esa carpeta, para medir sobre un disco concreto (el temporal
// puede estar en memoria, donde fsync no escribe en ningún disco).
func dataDir(t *testing.T) string {
	t.Helper()
	base := os.Getenv("BITACORA_FAULTS_DATA")
	if base == "" {
		return t.TempDir()
	}
	dir, err := os.MkdirTemp(base, "node-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// start lanza el proceso de n. init indica si se crea su identidad.
func (c *cluster) start(n *node, init bool) {
	c.t.Helper()
	var peers []string
	for _, o := range c.nodes {
		if o != n {
			peers = append(peers, o.id+"="+o.addr)
		}
	}
	args := []string{"--node-id", n.id, "--cluster-id", "faults", "--raft-addr", n.addr,
		"--peers", strings.Join(peers, ","), "--data-dir", n.dir}
	if init {
		args = append(args, "--init")
	}
	if n.clientAddr != "" {
		args = append(args, "--addr", n.clientAddr)
	}
	if c.auth != nil {
		args = append(args, "--tokens", c.auth.tokensPath, "--cluster-token-file", c.auth.clusterTokenPath)
	}
	logf, err := os.OpenFile(filepath.Join(n.dir, "bitacorad.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		c.t.Fatal(err)
	}
	n.cmd = exec.Command(binary, args...)
	n.cmd.Stdout, n.cmd.Stderr = logf, logf
	if err := n.cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	logf.Close() // el proceso hijo conserva su copia del descriptor
}

// kill mata el proceso de n con SIGKILL, sin darle ocasión de cerrar nada.
func (c *cluster) kill(n *node) {
	if n.cmd == nil {
		return
	}
	n.cmd.Process.Kill()
	n.cmd.Wait()
	n.cmd = nil
}

// propose envía cmd al grupo hasta que un líder lo confirma, siguiendo las
// pistas de NOT_LEADER y empezando por el último líder conocido, como haría
// un cliente real. Devuelve el nodo que lo confirmó, o "" si el
// resultado quedó desconocido: ese comando puede aplicarse o no.
func (c *cluster) propose(cmd string) string {
	c.t.Helper()
	deadline := time.Now().Add(waitLong)
	target := c.last
	for time.Now().Before(deadline) {
		n := c.nodes[target%len(c.nodes)]
		target++
		if n.cmd == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := raftv1.NewRaftClient(n.conn).Propose(ctx, &raftv1.ProposeRequest{Command: encodeCommand(c.t, cmd)})
		cancel()
		switch {
		case err != nil:
			time.Sleep(50 * time.Millisecond) // nodo caído o arrancando
		case resp.GetStatus() == raftv1.ProposeStatus_PROPOSE_STATUS_OK:
			c.last = (target - 1) % len(c.nodes)
			return n.id
		case resp.GetStatus() == raftv1.ProposeStatus_PROPOSE_STATUS_RESULT_UNKNOWN:
			return ""
		case resp.GetLeaderId() != "":
			for i, o := range c.nodes {
				if o.id == resp.GetLeaderId() {
					target = i
				}
			}
		default:
			time.Sleep(50 * time.Millisecond) // sin líder conocido: elección en curso
		}
	}
	c.t.Fatalf("ningún líder confirmó %q en %v", cmd, waitLong)
	return ""
}

// proposeMany propone count comandos con el prefijo dado y devuelve los
// confirmados y el último nodo que confirmó.
func (c *cluster) proposeMany(prefix string, count int, confirmed map[string]bool) string {
	var leader string
	for i := range count {
		cmd := fmt.Sprintf("%s-%03d", prefix, i)
		if by := c.propose(cmd); by != "" {
			confirmed[cmd] = true
			leader = by
		}
	}
	return leader
}

func (c *cluster) byID(id string) *node {
	for _, n := range c.nodes {
		if n.id == id {
			return n
		}
	}
	c.t.Fatalf("nodo %s desconocido", id)
	return nil
}

type appliedLine struct {
	Index   uint64 `json:"index"`
	Command string `json:"command"`
}

// encodeCommand devuelve el comando de metadatos que identifica a name en el
// log: el registro de un nodo ficticio con ese nombre. Cada nombre da un
// comando distinto, así que se puede comprobar que ninguno se aplica dos
// veces.
func encodeCommand(t *testing.T, name string) []byte {
	t.Helper()
	b, err := metadata.Encode(metadata.RegisterBroker{Node: name, Addr: "faults", Incarnation: name})
	if err != nil {
		t.Fatalf("Encode(%s): %v", name, err)
	}
	return b
}

// applied lee lo que ha aplicado n desde su último arranque: el nombre de
// cada comando propuesto por la prueba, en Command. Omite las demás entradas,
// como la barrera que escribe cada líder nuevo, que se repite en el log.
func applied(n *node) ([]appliedLine, error) {
	f, err := os.Open(filepath.Join(n.dir, "applied.ndjson"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []appliedLine
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var l appliedLine
		if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
			return nil, err
		}
		cmd, err := metadata.Decode([]byte(l.Command))
		if err != nil {
			return nil, fmt.Errorf("%s aplicó un comando ilegible en %d: %w", n.id, l.Index, err)
		}
		reg, ok := cmd.(metadata.RegisterBroker)
		if !ok || reg.Addr != "faults" {
			continue
		}
		l.Command = reg.Node
		out = append(out, l)
	}
	return out, sc.Err()
}

// checkApplied espera a que cada nodo vivo haya aplicado todos los comandos
// confirmados y comprueba que ninguno aplica dos comandos distintos en un
// índice en que otro aplicó otro, ni aplica dos veces el mismo comando.
func (c *cluster) checkApplied(confirmed map[string]bool) {
	c.t.Helper()
	deadline := time.Now().Add(waitLong)
	for {
		missing, err := c.missing(confirmed)
		if err != nil {
			c.t.Fatal(err)
		}
		if missing == "" {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("tras %v: %s", waitLong, missing)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (c *cluster) missing(confirmed map[string]bool) (string, error) {
	at := map[uint64]string{}
	for _, n := range c.nodes {
		if n.cmd == nil {
			continue
		}
		lines, err := applied(n)
		if err != nil {
			return "", err
		}
		seen := map[string]bool{}
		for _, l := range lines {
			if prev, ok := at[l.Index]; ok && prev != l.Command {
				return "", fmt.Errorf("índice %d: un nodo aplicó %q y %s aplicó %q", l.Index, prev, n.id, l.Command)
			}
			at[l.Index] = l.Command
			if seen[l.Command] {
				return "", fmt.Errorf("%s aplicó dos veces %q", n.id, l.Command)
			}
			seen[l.Command] = true
		}
		for cmd := range confirmed {
			if !seen[cmd] {
				return fmt.Sprintf("%s todavía no ha aplicado %q (lleva %d)", n.id, cmd, len(lines)), nil
			}
		}
	}
	return "", nil
}

// F1 y F2: el líder muere con SIGKILL; el grupo elige otro y sigue
// confirmando, y el antiguo líder vuelve con su log de disco.
func TestRaftProcesses_LeaderKilled_NoCommittedCommandLost(t *testing.T) {
	c := newCluster(t)
	confirmed := map[string]bool{}
	leader := c.byID(c.proposeMany("antes", 10, confirmed))

	c.kill(leader)
	c.proposeMany("sin-lider-viejo", 10, confirmed)

	c.start(leader, false)
	c.checkApplied(confirmed)
}

// F2: con dos nodos caídos, entre ellos el líder, los tres restantes son
// mayoría y siguen confirmando.
func TestRaftProcesses_TwoNodesKilled_ThreeStillCommit(t *testing.T) {
	c := newCluster(t)
	confirmed := map[string]bool{}
	leader := c.byID(c.proposeMany("antes", 5, confirmed))
	var other *node
	for _, n := range c.nodes {
		if n != leader {
			other = n
			break
		}
	}

	c.kill(leader)
	c.kill(other)
	c.proposeMany("con-tres", 10, confirmed)
	c.checkApplied(confirmed)

	c.start(leader, false)
	c.start(other, false)
	c.checkApplied(confirmed)
}

// F15: los cinco mueren a la vez y vuelven sobre sus directorios; todo lo
// confirmado antes sigue ahí y el grupo sigue confirmando.
func TestRaftProcesses_AllKilledAndRestarted_NoCommittedCommandLost(t *testing.T) {
	c := newCluster(t)
	confirmed := map[string]bool{}
	c.proposeMany("antes", 10, confirmed)

	for _, n := range c.nodes {
		c.kill(n)
	}
	for _, n := range c.nodes {
		c.start(n, false)
	}
	c.proposeMany("despues", 1, confirmed)
	c.checkApplied(confirmed)
}

// Un nodo cuyo directorio se ha vaciado no vuelve sin una inicialización
// explícita.
func TestRaftProcesses_EmptyDirWithoutInit_ProcessRefusesToStart(t *testing.T) {
	if testing.Short() {
		t.Skip("lanza un proceso real")
	}
	dir := t.TempDir()
	out, err := exec.Command(binary, "--node-id", "n1", "--cluster-id", "faults",
		"--raft-addr", "127.0.0.1:0", "--data-dir", dir).CombinedOutput()
	var exit *exec.ExitError
	if err == nil || !errorsAs(err, &exit) || exit.ExitCode() != 2 {
		t.Fatalf("bitacorad sin --init = %v; se esperaba salir con código 2\n%s", err, out)
	}
	if !strings.Contains(string(out), "identidad") {
		t.Fatalf("la salida no explica la falta de identidad:\n%s", out)
	}
}
