package cluster

import (
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func port(t *testing.T, addr string) int {
	t.Helper()
	_, p, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	n, err := strconv.Atoi(p)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// Los puertos son distintos, están libres y quedan fuera del rango efímero:
// los que el sistema da a net.Listen(":0"), como los intermediarios de
// Network, nunca coinciden con ellos.
func TestFreeAddrs_DistinctFreeAndOutsideTheEphemeralRange(t *testing.T) {
	addrs, err := freeAddrs(30)
	if err != nil {
		t.Fatal(err)
	}
	hi := ephemeralLow()
	seen := map[int]bool{}
	for _, a := range addrs {
		p := port(t, a)
		if p < minPort || p >= hi {
			t.Errorf("%s fuera de [%d, %d)", a, minPort, hi)
		}
		if seen[p] {
			t.Errorf("%s repetido", a)
		}
		seen[p] = true
		l, err := net.Listen("tcp", a)
		if err != nil {
			t.Errorf("%s no está libre tras reservarlo: %v", a, err)
			continue
		}
		l.Close()
	}
	var held []net.Listener
	for range 200 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, l)
		if p := port(t, l.Addr().String()); seen[p] {
			t.Errorf("el sistema dio a :0 el puerto reservado %d", p)
		}
	}
	for _, l := range held {
		l.Close()
	}
}

// Un puerto ocupado se salta.
func TestFreeAddrs_SkipsBusyPorts(t *testing.T) {
	first, err := freeAddrs(1)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", first[0])
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for range 50 {
		addrs, err := freeAddrs(5)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range addrs {
			if a == first[0] {
				t.Fatalf("devolvió %s, ocupado", a)
			}
		}
	}
}

// Con el rango efímero del sistema ilegible, se toma el de Linux por defecto;
// con uno que no deja sitio por debajo, es un error, no un puerto efímero.
func TestFreeAddrs_EphemeralRangeUnreadableOrTooLow(t *testing.T) {
	old := ephemeralRangeFile
	t.Cleanup(func() { ephemeralRangeFile = old })
	ephemeralRangeFile = filepath.Join(t.TempDir(), "no-existe")
	if got := ephemeralLow(); got != defaultEphemeralLow {
		t.Errorf("sin archivo: %d; se esperaba %d", got, defaultEphemeralLow)
	}
	low := filepath.Join(t.TempDir(), "rango")
	if err := os.WriteFile(low, []byte("20003\t60999\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	ephemeralRangeFile = low
	if _, err := freeAddrs(5); err == nil {
		t.Error("con el rango efímero desde 20003 devolvió 5 puertos por debajo")
	}
}
