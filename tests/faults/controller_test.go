package faults

// Pruebas del controlador de metadatos con cinco procesos bitacorad, cada uno
// registrado con una dirección para clientes: registro al arrancar, cercado
// tras 6 s sin heartbeats, respuesta NOT_CONTROLLER con la dirección del
// controlador y cambio de controlador.

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	grpcmd "google.golang.org/grpc/metadata"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/controller"
)

// status pregunta a n por el estado del clúster; nil si no responde.
func status(n *node) *controllerv1.ClusterStatusResponse {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := controllerv1.NewControllerClient(n.conn).ClusterStatus(ctx, &controllerv1.ClusterStatusRequest{})
	if err != nil {
		return nil
	}
	return resp
}

// fencedIn devuelve, según la respuesta r, si id está cercado y si aparece.
func fencedIn(r *controllerv1.ClusterStatusResponse, id string) (fenced, found bool) {
	for _, b := range r.GetBrokers() {
		if b.GetNodeId() == id {
			return b.GetFenced(), true
		}
	}
	return false, false
}

// waitFor espera hasta que cond se cumpla o pase waitLong.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitLong)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("no se cumplió en %v: %s", waitLong, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// controllerNode espera a que algún nodo vivo, distinto de except, diga ser
// el controlador activo y lo devuelve.
func (c *cluster) controllerNode(except *node) *node {
	c.t.Helper()
	var found *node
	waitFor(c.t, "un controlador activo", func() bool {
		for _, n := range c.nodes {
			if n != except && n.cmd != nil {
				if r := status(n); r.GetIsController() {
					found = n
					return true
				}
			}
		}
		return false
	})
	return found
}

// allAvailable indica si, según n, los cinco nodos están registrados y
// disponibles.
func (c *cluster) allAvailable(n *node) bool {
	r := status(n)
	for _, o := range c.nodes {
		if fenced, found := fencedIn(r, o.id); !found || fenced {
			return false
		}
	}
	return true
}

// logged indica si el log de n tiene un mensaje msg de nivel INFO.
func logged(t *testing.T, n *node, msg string) bool {
	t.Helper()
	f, err := os.Open(filepath.Join(n.dir, "bitacorad.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var rec struct{ Level, Msg string }
		if json.Unmarshal(sc.Bytes(), &rec) == nil && rec.Level == "INFO" && rec.Msg == msg {
			return true
		}
	}
	return false
}

func TestControllerProcesses_FiveNodes_RegisteredAndFollowerAnswersNotController(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	for _, n := range c.nodes {
		waitFor(t, n.id+" ve a los cinco disponibles", func() bool { return c.allAvailable(n) })
	}

	var follower *node
	for _, n := range c.nodes {
		if n != ctrl {
			follower = n
			break
		}
	}
	var trailer grpcmd.MD
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := controllerv1.NewControllerClient(follower.conn).RegisterBroker(ctx,
		&controllerv1.RegisterBrokerRequest{NodeId: "n9", ClientAddr: "127.0.0.1:1", IncarnationId: "x"},
		grpc.Trailer(&trailer))
	if err != nil {
		t.Fatalf("RegisterBroker en %s: %v", follower.id, err)
	}
	if resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER || resp.GetControllerId() != ctrl.id {
		t.Errorf("respuesta de %s = %v; quiero NOT_CONTROLLER con controller_id %s", follower.id, resp, ctrl.id)
	}
	if got := trailer.Get(controller.ControllerTrailer); len(got) != 1 || got[0] != ctrl.clientAddr {
		t.Errorf("trailer %s = %v; quiero [%s], la dirección para clientes de %s",
			controller.ControllerTrailer, got, ctrl.clientAddr, ctrl.id)
	}
	if !logged(t, ctrl, "controlador activo") {
		t.Errorf("el log de %s no tiene «controlador activo» en nivel INFO", ctrl.id)
	}
}

func TestControllerProcesses_NodeStopped_FencedAfterSixSecondsAndBackWhenResumed(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "los cinco disponibles", func() bool { return c.allAvailable(ctrl) })
	var quiet *node
	for _, n := range c.nodes {
		if n != ctrl {
			quiet = n
			break
		}
	}

	// SIGSTOP congela el proceso: no envía heartbeats ni contesta, pero no
	// muere.
	if err := quiet.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	stopped := time.Now()
	waitFor(t, quiet.id+" cercado", func() bool {
		fenced, _ := fencedIn(status(ctrl), quiet.id)
		return fenced
	})
	took := time.Since(stopped)
	t.Logf("%s cercado %v después de parar", quiet.id, took.Round(10*time.Millisecond))
	if took < controller.DefaultConfig().SessionTimeout-time.Second {
		// El último heartbeat pudo salir hasta 1 s antes de SIGSTOP.
		t.Errorf("cercado a los %v; quiero tras unos 6 s sin heartbeats", took)
	}

	if err := quiet.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	waitFor(t, quiet.id+" disponible otra vez", func() bool {
		fenced, found := fencedIn(status(ctrl), quiet.id)
		return found && !fenced
	})
}

func TestControllerProcesses_ControllerKilled_AnotherTakesOverAndFencesIt(t *testing.T) {
	c := newClusterWith(t, true)
	old := c.controllerNode(nil)
	waitFor(t, "los cinco disponibles", func() bool { return c.allAvailable(old) })

	c.kill(old)
	next := c.controllerNode(old)
	active := time.Now()
	waitFor(t, "el controlador nuevo cerca al anterior", func() bool {
		fenced, _ := fencedIn(status(next), old.id)
		return fenced
	})
	took := time.Since(active)
	t.Logf("%s cercado %v después de que %s fuera controlador", old.id, took.Round(10*time.Millisecond), next.id)
	if took < controller.DefaultConfig().SessionTimeout-time.Second {
		t.Errorf("cercado a los %v; quiero tras el periodo de gracia de 6 s", took)
	}
	for _, msg := range []string{"controlador activo", "tabla de sesiones nueva; periodo de gracia", "nodo cercado por falta de heartbeats"} {
		if !logged(t, next, msg) {
			t.Errorf("el log de %s no tiene %q en nivel INFO", next.id, msg)
		}
	}
}
