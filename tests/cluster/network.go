package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"
)

// Network lleva el tráfico entre los nodos, y el de los clientes que se lo
// pidan, por intermediarios TCP: un Link por cada par (quien llama, a quién).
// Los nodos no lo saben; reciben la dirección del intermediario como si fuera
// la de su par.
type Network struct {
	mu      sync.Mutex
	links   map[linkKey]*Link
	targets map[string]string // nodo → dirección para clientes
}

type linkKey struct{ from, to string }

func newNetwork() *Network {
	return &Network{links: map[linkKey]*Link{}, targets: map[string]string{}}
}

// link crea el intermediario de from hacia to, que está en target.
func (n *Network) link(from, to, target string) (*Link, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	k := &Link{From: from, To: to, target: target, lis: l,
		changed: make(chan struct{}), conns: map[*proxyConn]bool{}}
	n.mu.Lock()
	n.links[linkKey{from, to}] = k
	n.mu.Unlock()
	go k.serve()
	return k, nil
}

// Proxies crea los intermediarios de un cliente llamado name, uno por nodo, y
// devuelve su dirección por la dirección para clientes de cada nodo. Así se le
// puede cortar la red a él solo, aunque sea otro proceso.
func (n *Network) Proxies(name string) (map[string]string, error) {
	addrs := map[string]string{}
	for to, target := range n.targets {
		l, err := n.link(name, to, target)
		if err != nil {
			return nil, err
		}
		addrs[target] = l.Addr()
	}
	return addrs, nil
}

// Dialer da a un cliente llamado name una forma de conectar con los nodos a
// través de sus Proxies. Se pasa a gRPC con grpc.WithContextDialer. El cliente
// sigue usando las direcciones que publican los nodos.
func (n *Network) Dialer(name string) (func(context.Context, string) (net.Conn, error), error) {
	addrs, err := n.Proxies(name)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, addr string) (net.Conn, error) {
		via, ok := addrs[addr]
		if !ok {
			return nil, fmt.Errorf("%s no es la dirección de ningún nodo", addr)
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", via)
	}, nil
}

// Link devuelve el intermediario por el que from llama a to, o nil. Lleva las
// peticiones de from y las respuestas de to; las llamadas de to a from van
// por otro.
func (n *Network) Link(from, to string) *Link {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.links[linkKey{from, to}]
}

// Partition corta, en los dos sentidos, toda comunicación entre un miembro de
// a y uno de b. Los nombres son de nodos o de clientes con Dialer.
func (n *Network) Partition(a, b []string) {
	n.each(func(l *Link) {
		if slices.Contains(a, l.From) && slices.Contains(b, l.To) ||
			slices.Contains(b, l.From) && slices.Contains(a, l.To) {
			l.Cut()
		}
	})
}

// Heal quita todos los cortes, retrasos y descartes.
func (n *Network) Heal() { n.each((*Link).Heal) }

func (n *Network) each(f func(*Link)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, l := range n.links {
		f(l)
	}
}

func (n *Network) close() error {
	var errs []error
	n.each(func(l *Link) { errs = append(errs, l.close()) })
	return errors.Join(errs...)
}

// Link es el intermediario de un par.
type Link struct {
	From, To string
	target   string
	lis      net.Listener

	mu      sync.Mutex
	cut     bool
	drop    bool // descartar las respuestas
	delay   time.Duration
	changed chan struct{} // se cierra con cada cambio de los anteriores
	conns   map[*proxyConn]bool
	closed  bool
}

// Addr es la dirección a la que llama From.
func (l *Link) Addr() string { return l.lis.Addr().String() }

// Cut retiene lo que se envíe en cualquier sentido, sin cerrar las conexiones:
// como en una partición real, ninguno de los dos extremos recibe un error, solo
// silencio. Al sanar, lo retenido llega, como harían las retransmisiones de TCP.
func (l *Link) Cut() { l.set(func() { l.cut = true }) }

// Delay retrasa d cada envío, en los dos sentidos y sin cambiar el orden.
func (l *Link) Delay(d time.Duration) { l.set(func() { l.delay = d }) }

// DropResponses descarta lo que To responde: las peticiones llegan y se
// ejecutan, pero From no se entera. Afecta a las conexiones ya abiertas; una
// nueva no llega a establecerse, porque también se pierde su saludo.
func (l *Link) DropResponses() { l.set(func() { l.drop = true }) }

// Heal vuelve al funcionamiento normal. Las conexiones de las que se descartó
// algo se cierran: les faltan bytes y no pueden continuar.
func (l *Link) Heal() {
	l.set(func() { l.cut, l.drop, l.delay = false, false, 0 })
	l.mu.Lock()
	defer l.mu.Unlock()
	for c := range l.conns {
		if c.lossy {
			c.close()
		}
	}
}

func (l *Link) set(change func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	change()
	close(l.changed)
	l.changed = make(chan struct{})
}

func (l *Link) close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	for c := range l.conns {
		c.close()
	}
	return l.lis.Close()
}

func (l *Link) serve() {
	for {
		in, err := l.lis.Accept()
		if err != nil {
			return
		}
		go l.handle(in)
	}
}

// proxyConn es una conexión de From y la que el intermediario abre con To.
type proxyConn struct {
	in, out net.Conn
	done    chan struct{} // se cierra al cerrar las dos
	once    sync.Once
	lossy   bool // se descartó algo; lo protege Link.mu
}

func (c *proxyConn) close() {
	c.once.Do(func() {
		close(c.done)
		c.in.Close()
		c.out.Close()
	})
}

func (l *Link) handle(in net.Conn) {
	out, err := net.Dial("tcp", l.target)
	if err != nil {
		in.Close() // el nodo no está: quien llama lo ve como conexión rechazada
		return
	}
	c := &proxyConn{in: in, out: out, done: make(chan struct{})}
	l.mu.Lock()
	l.conns[c] = true
	closed := l.closed
	l.mu.Unlock()
	if closed {
		c.close()
	}
	var wg sync.WaitGroup
	wg.Go(func() { l.pump(c, in, out, false) })
	wg.Go(func() { l.pump(c, out, in, true) })
	wg.Wait()
	l.mu.Lock()
	delete(l.conns, c)
	l.mu.Unlock()
}

// chunk son bytes leídos y el momento desde el que se pueden entregar.
type chunk struct {
	data []byte
	due  time.Time
}

// pump lleva los bytes de src a dst. Leer y entregar van por separado, para que
// un retraso alargue el viaje de cada envío sin limitar cuántos hay en camino.
func (l *Link) pump(c *proxyConn, src, dst net.Conn, response bool) {
	defer c.close()
	queue := make(chan chunk, 256)
	go func() {
		defer close(queue)
		for {
			buf := make([]byte, 32<<10)
			n, err := src.Read(buf)
			if n > 0 {
				l.mu.Lock()
				due := time.Now().Add(l.delay)
				l.mu.Unlock()
				select {
				case queue <- chunk{buf[:n], due}:
				case <-c.done:
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	for ch := range queue {
		select {
		case <-time.After(time.Until(ch.due)):
		case <-c.done:
			return
		}
		deliver, ok := l.wait(c, response)
		if !ok {
			return
		}
		if !deliver {
			continue
		}
		if _, err := dst.Write(ch.data); err != nil {
			return
		}
	}
	l.wait(c, response) // un cierre tampoco atraviesa un corte
}

// wait espera a que el intermediario no esté cortado. deliver es false si hay
// que descartar lo que se iba a entregar; ok es false si la conexión se cerró.
func (l *Link) wait(c *proxyConn, response bool) (deliver, ok bool) {
	for {
		l.mu.Lock()
		cut, drop, changed := l.cut, l.drop && response, l.changed
		if drop && !cut {
			c.lossy = true
		}
		l.mu.Unlock()
		if !cut {
			return !drop, true
		}
		select {
		case <-changed:
		case <-c.done:
			return false, false
		}
	}
}
