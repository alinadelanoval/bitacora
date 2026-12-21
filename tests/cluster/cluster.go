// Package cluster arranca un clúster de procesos bitacorad reales en
// 127.0.0.1 y permite provocarles fallos: matarlos, pausarlos, reiniciarlos y
// cortar, retrasar o descartar lo que se envían.
//
// Lo usan las pruebas de tests/faults y los experimentos. No depende del
// paquete testing: cada operación devuelve su error.
package cluster

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// LogFile es el archivo, en la carpeta de cada nodo, con su salida.
const LogFile = "bitacorad.log"

// Config describe el clúster que arranca Start.
type Config struct {
	// Binary es la ruta de bitacorad; Build lo compila.
	Binary string
	// Size es el número de nodos, que se llaman n1, n2… Por defecto, 5.
	Size int
	// NewDir da una carpeta de datos vacía para cada nodo. Quien la crea la
	// borra.
	NewDir func(id string) (string, error)
	// Clients da a cada nodo una dirección para clientes: se registra en el
	// controlador y sirve temas. Sin ella, solo forma parte del grupo Raft.
	Clients bool
	// Network hace pasar el tráfico entre nodos por intermediarios, para poder
	// cortarlo o retrasarlo con Cluster.Net.
	Network bool
	// Args son argumentos que se añaden a todos los nodos.
	Args []string
	// DialOptions se añaden a la conexión interna de cada nodo (Node.Conn).
	DialOptions []grpc.DialOption
}

// Node es un nodo del clúster: su identidad y sus direcciones no cambian al
// reiniciarlo; su proceso, sí.
type Node struct {
	ID         string
	RaftAddr   string // dirección interna
	ClientAddr string // dirección para clientes; vacía sin Config.Clients
	Dir        string
	Conn       *grpc.ClientConn // conexión con la dirección interna

	mu  sync.Mutex
	cmd *exec.Cmd // nil si no hay proceso
}

// Running indica si el nodo tiene un proceso, aunque esté pausado.
func (n *Node) Running() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.cmd != nil
}

// Log es la ruta del archivo con la salida del nodo, de todos sus arranques.
func (n *Node) Log() string { return filepath.Join(n.Dir, LogFile) }

// Cluster es un clúster en marcha.
type Cluster struct {
	Nodes []*Node
	Net   *Network // nil sin Config.Network
	cfg   Config
}

// Build compila bitacorad en dir y devuelve la ruta del ejecutable; con race,
// con el detector de carreras.
func Build(dir string, race bool) (string, error) {
	bin := filepath.Join(dir, "bitacorad")
	args := []string{"build", "-o", bin}
	if race {
		args = append(args, "-race")
	}
	out, err := exec.Command("go", append(args, "github.com/alinadelanoval/bitacora/cmd/bitacorad")...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("compilar bitacorad: %w\n%s", err, out)
	}
	return bin, nil
}

// Start arranca los nodos y vuelve sin esperar a que haya líder. Si algo
// falla, no deja procesos en marcha.
func Start(cfg Config) (*Cluster, error) {
	if cfg.Size == 0 {
		cfg.Size = 5
	}
	addrs, err := freeAddrs(2 * cfg.Size)
	if err != nil {
		return nil, err
	}
	c := &Cluster{cfg: cfg}
	for i := range cfg.Size {
		n := &Node{ID: fmt.Sprintf("n%d", i+1), RaftAddr: addrs[i]}
		if cfg.Clients {
			n.ClientAddr = addrs[cfg.Size+i]
		}
		if n.Dir, err = cfg.NewDir(n.ID); err == nil {
			n.Conn, err = grpc.NewClient("passthrough:///"+n.RaftAddr, append([]grpc.DialOption{
				grpc.WithTransportCredentials(insecure.NewCredentials())}, cfg.DialOptions...)...)
		}
		if err != nil {
			return nil, errors.Join(err, c.Close())
		}
		c.Nodes = append(c.Nodes, n)
	}
	if cfg.Network {
		c.Net = newNetwork()
		for _, to := range c.Nodes {
			c.Net.targets[to.ID] = to.ClientAddr
			for _, from := range c.Nodes {
				if from == to {
					continue
				}
				if _, err := c.Net.link(from.ID, to.ID, to.RaftAddr); err != nil {
					return nil, errors.Join(err, c.Close())
				}
			}
		}
	}
	for _, n := range c.Nodes {
		if err := c.run(n, "--init"); err != nil {
			return nil, errors.Join(err, c.Close())
		}
	}
	return c, nil
}

// Node devuelve el nodo id, o nil si no existe.
func (c *Cluster) Node(id string) *Node {
	for _, n := range c.Nodes {
		if n.ID == id {
			return n
		}
	}
	return nil
}

// run lanza el proceso de n, con extra detrás de los argumentos comunes.
func (c *Cluster) run(n *Node, extra ...string) error {
	var peers []string
	for _, o := range c.Nodes {
		if o == n {
			continue
		}
		addr := o.RaftAddr
		if c.Net != nil {
			addr = c.Net.Link(n.ID, o.ID).Addr()
		}
		peers = append(peers, o.ID+"="+addr)
	}
	args := []string{"--node-id", n.ID, "--cluster-id", "tests", "--raft-addr", n.RaftAddr,
		"--peers", strings.Join(peers, ","), "--data-dir", n.Dir}
	if n.ClientAddr != "" {
		args = append(args, "--addr", n.ClientAddr)
	}
	args = append(append(args, c.cfg.Args...), extra...)
	out, err := os.OpenFile(n.Log(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer out.Close() // el proceso hijo conserva su copia del descriptor
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd != nil {
		return fmt.Errorf("%s ya está en marcha", n.ID)
	}
	cmd := exec.Command(c.cfg.Binary, args...)
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("arrancar %s: %w", n.ID, err)
	}
	n.cmd = cmd
	return nil
}

// Kill mata el proceso de n con SIGKILL, sin darle ocasión de cerrar nada, y
// espera a que termine. Si no tiene proceso, no hace nada.
func (c *Cluster) Kill(n *Node) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil {
		return
	}
	n.cmd.Process.Kill()
	n.cmd.Wait() // el error es el propio SIGKILL
	n.cmd = nil
}

// Restart relanza n sobre su carpeta; si seguía en marcha, lo mata antes. args
// se añaden a los argumentos con que arrancó y, si repiten uno, lo sustituyen.
func (c *Cluster) Restart(n *Node, args ...string) error {
	c.Kill(n)
	return c.run(n, args...)
}

// Stop pausa el proceso de n con SIGSTOP: conserva su memoria y sus conexiones
// abiertas, pero no hace nada hasta Cont.
func (c *Cluster) Stop(n *Node) error { return n.signal(syscall.SIGSTOP) }

// Cont reanuda el proceso de n.
func (c *Cluster) Cont(n *Node) error { return n.signal(syscall.SIGCONT) }

func (n *Node) signal(s syscall.Signal) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil {
		return fmt.Errorf("%s no está en marcha", n.ID)
	}
	return n.cmd.Process.Signal(s)
}

// Close mata todos los procesos y cierra las conexiones. Se puede llamar más
// de una vez.
func (c *Cluster) Close() error {
	for _, n := range c.Nodes {
		c.Kill(n)
		n.Conn.Close()
	}
	if c.Net != nil {
		return c.Net.close()
	}
	return nil
}

// Tail devuelve las últimas lines líneas de la salida de n.
func (n *Node) Tail(lines int) string {
	b, err := os.ReadFile(n.Log())
	if err != nil {
		return fmt.Sprintf("sin registro: %v", err)
	}
	all := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	return strings.Join(all[max(0, len(all)-lines):], "\n")
}

// freeAddrs reserva n direcciones libres y distintas de 127.0.0.1. Todas
// siguen abiertas hasta tener las n: si cada una se cerrara antes de pedir la
// siguiente, el sistema podría devolver el mismo puerto dos veces. Se cierran
// antes de lanzar los procesos, así que otro programa podría ocuparlas entre
// medias; en una máquina de pruebas es improbable.
func freeAddrs(n int) ([]string, error) {
	out := make([]string, n)
	for i := range out {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		defer l.Close()
		out[i] = l.Addr().String()
	}
	return out, nil
}
