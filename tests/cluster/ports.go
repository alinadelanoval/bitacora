package cluster

import (
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"strings"
)

// Puertos de los nodos. Se eligen fuera del rango efímero del sistema, el que
// usa para net.Listen(":0") y como puerto de origen de las conexiones
// salientes. freeAddrs debe soltar los puertos antes de lanzar los procesos,
// y, si estuvieran en ese rango, en el hueco el sistema podría dárselos a un
// intermediario de Network o a una conexión de un nodo que ya arrancó; el
// nodo que los esperaba no podría escuchar («address already in use»).
// Fuera del rango, solo los toma quien los pide por número.
const (
	minPort = 20000
	// defaultEphemeralLow es el principio del rango efímero de Linux por
	// defecto, por si no se puede leer el del sistema. Por debajo también
	// queda fuera del de macOS (49152–65535).
	defaultEphemeralLow = 32768
)

// ephemeralRangeFile es donde Linux publica el rango efímero; las pruebas lo
// cambian.
var ephemeralRangeFile = "/proc/sys/net/ipv4/ip_local_port_range"

// ephemeralLow es el primer puerto del rango efímero del sistema.
func ephemeralLow() int {
	data, err := os.ReadFile(ephemeralRangeFile)
	if err != nil {
		return defaultEphemeralLow
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return defaultEphemeralLow
	}
	lo, err := strconv.Atoi(fields[0])
	if err != nil {
		return defaultEphemeralLow
	}
	return lo
}

// freeAddrs reserva n direcciones libres y distintas de 127.0.0.1, con
// puertos entre minPort y el principio del rango efímero. Empieza en un
// puerto al azar, para que dos paquetes de prueba que arrancan clústeres a la
// vez casi nunca elijan los mismos. Todas siguen abiertas hasta tener las n,
// y se cierran antes de lanzar los procesos.
func freeAddrs(n int) ([]string, error) {
	hi := ephemeralLow()
	if hi-minPort < n {
		return nil, fmt.Errorf("el rango efímero empieza en %d: no quedan %d puertos por debajo desde %d", hi, n, minPort)
	}
	span := hi - minPort
	start := rand.IntN(span)
	var out []string
	var held []net.Listener
	defer func() {
		for _, l := range held {
			l.Close()
		}
	}()
	for i := 0; i < span && len(out) < n; i++ {
		addr := fmt.Sprintf("127.0.0.1:%d", minPort+(start+i)%span)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			continue // ocupado
		}
		held = append(held, l)
		out = append(out, addr)
	}
	if len(out) < n {
		return nil, fmt.Errorf("solo %d de %d puertos libres entre %d y %d", len(out), n, minPort, hi)
	}
	return out, nil
}
