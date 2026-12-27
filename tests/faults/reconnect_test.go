package faults

import (
	"testing"
	"time"
)

// TestControllerProcesses_NodeBackAfterLongOutage_AvailableAtOnce comprueba que
// un nodo que vuelve tras una caída larga queda disponible enseguida: los demás
// no han ido espaciando sus intentos de conexión mientras no estaba.
func TestControllerProcesses_NodeBackAfterLongOutage_AvailableAtOnce(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	var victim *node
	for _, n := range c.Nodes {
		if n != ctrl {
			victim = n
			break
		}
	}
	c.Kill(victim)
	// Con los plazos por defecto de gRPC, a los 17 s las esperas entre intentos
	// ya son de unos 10 s.
	time.Sleep(17 * time.Second)
	back := time.Now()
	c.restart(victim)
	waitFor(t, "el nodo disponible otra vez", func() bool {
		fenced, found := fencedIn(status(ctrl), victim.ID)
		return found && !fenced
	})
	took := time.Since(back)
	t.Logf("disponible %v después de volver", took)
	if took > 5*time.Second {
		t.Errorf("tardó %v en volver a estar disponible; se esperaban menos de 5 s", took)
	}
}
