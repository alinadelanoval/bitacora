package cluster

import (
	"bufio"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// upper es un servidor que devuelve cada línea que recibe y las cuenta.
type upper struct {
	lis   net.Listener
	lines atomic.Int64
}

func newUpper(t *testing.T) *upper {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	u := &upper{lis: l}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					u.lines.Add(1)
					io.WriteString(c, line)
				}
			}()
		}
	}()
	return u
}

// dialLink conecta con u a través de un intermediario a→b.
func dialLink(t *testing.T, u *upper) (*Network, *Link, net.Conn, *bufio.Reader) {
	t.Helper()
	n := newNetwork()
	t.Cleanup(func() { n.close() })
	l, err := n.link("a", "b", u.lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	c, err := net.Dial("tcp", l.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	r := bufio.NewReader(c)
	roundTrip(t, c, r, "hola\n")
	return n, l, c, r
}

func roundTrip(t *testing.T, c net.Conn, r *bufio.Reader, line string) time.Duration {
	t.Helper()
	start := time.Now()
	if _, err := io.WriteString(c, line); err != nil {
		t.Fatal(err)
	}
	expect(t, c, r, line)
	return time.Since(start)
}

func expect(t *testing.T, c net.Conn, r *bufio.Reader, line string) {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	if got, err := r.ReadString('\n'); err != nil || got != line {
		t.Fatalf("respuesta %q, %v; se esperaba %q", got, err, line)
	}
}

// expectSilence comprueba que no llega nada ni se cierra la conexión.
func expectSilence(t *testing.T, c net.Conn, r *bufio.Reader) {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	_, err := r.ReadByte()
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("error %v; se esperaba silencio", err)
	}
}

func TestLinkCut_SilenceUntilHeal_ThenDelivered(t *testing.T) {
	u := newUpper(t)
	n, _, c, r := dialLink(t, u)
	n.Partition([]string{"a"}, []string{"b"})
	io.WriteString(c, "uno\n")
	expectSilence(t, c, r)
	if got := u.lines.Load(); got != 1 {
		t.Fatalf("llegaron %d líneas con la red cortada; se esperaba solo la primera", got)
	}
	n.Heal()
	expect(t, c, r, "uno\n")
}

func TestNetworkPartition_SameGroup_StaysConnected(t *testing.T) {
	n, _, c, r := dialLink(t, newUpper(t))
	n.Partition([]string{"a", "b"}, []string{"c"})
	roundTrip(t, c, r, "uno\n")
}

func TestLinkDelay_DelaysBothWays(t *testing.T) {
	_, l, c, r := dialLink(t, newUpper(t))
	l.Delay(50 * time.Millisecond)
	if took := roundTrip(t, c, r, "uno\n"); took < 100*time.Millisecond {
		t.Fatalf("ida y vuelta en %v; se esperaban al menos 100 ms", took)
	}
	l.Heal()
	roundTrip(t, c, r, "dos\n")
}

// La petición se ejecuta y la respuesta no llega. Al sanar, la conexión se
// cierra, porque le faltan bytes, y una nueva funciona.
func TestLinkDropResponses_RequestArrivesAndAnswerIsLost(t *testing.T) {
	u := newUpper(t)
	_, l, c, r := dialLink(t, u)
	l.DropResponses()
	io.WriteString(c, "uno\n")
	expectSilence(t, c, r)
	if got := u.lines.Load(); got != 2 {
		t.Fatalf("el servidor recibió %d líneas; se esperaban 2", got)
	}
	l.Heal()
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := r.ReadByte(); err != io.EOF {
		t.Fatalf("error %v; se esperaba la conexión cerrada", err)
	}
	c2, err := net.Dial("tcp", l.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	roundTrip(t, c2, bufio.NewReader(c2), "dos\n")
}
