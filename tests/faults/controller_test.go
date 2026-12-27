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
	resp, err := controllerv1.NewControllerClient(n.Conn).ClusterStatus(ctx, &controllerv1.ClusterStatusRequest{})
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
		for _, n := range c.Nodes {
			if n != except && n.Running() {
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

// electLeader pide que la partición pase a target y devuelve la respuesta y el
// nodo que la dio. Si el controlador cambia entre medias, contesta
// NOT_CONTROLLER sin haber hecho nada, y la petición se repite al nuevo.
func (c *cluster) electLeader(ctx context.Context, topic string, partition int32, target *node) (*controllerv1.ElectLeaderResponse, *node) {
	c.t.Helper()
	var resp *controllerv1.ElectLeaderResponse
	var from *node
	waitFor(c.t, "el controlador atiende ElectLeader", func() bool {
		from = c.controllerNode(nil)
		var err error
		resp, err = controllerv1.NewControllerClient(from.Conn).ElectLeader(ctx,
			&controllerv1.ElectLeaderRequest{Topic: topic, Partition: partition, LeaderId: target.ID})
		if err != nil {
			c.t.Fatalf("ElectLeader: %v", err)
		}
		return resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER
	})
	if resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		c.t.Fatalf("ElectLeader: %v", resp)
	}
	return resp, from
}

// allAvailable indica si, según n, los cinco nodos están registrados y
// disponibles.
func (c *cluster) allAvailable(n *node) bool {
	r := status(n)
	for _, o := range c.Nodes {
		if fenced, found := fencedIn(r, o.ID); !found || fenced {
			return false
		}
	}
	return true
}

// logged indica si el log de n tiene un mensaje msg de nivel INFO.
func logged(t *testing.T, n *node, msg string) bool {
	t.Helper()
	f, err := os.Open(n.Log())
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
	for _, n := range c.Nodes {
		waitFor(t, n.ID+" ve a los cinco disponibles", func() bool { return c.allAvailable(n) })
	}

	var follower *node
	for _, n := range c.Nodes {
		if n != ctrl {
			follower = n
			break
		}
	}
	var trailer grpcmd.MD
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := controllerv1.NewControllerClient(follower.Conn).RegisterBroker(ctx,
		&controllerv1.RegisterBrokerRequest{NodeId: "n9", ClientAddr: "127.0.0.1:1", IncarnationId: "x"},
		grpc.Trailer(&trailer))
	if err != nil {
		t.Fatalf("RegisterBroker en %s: %v", follower.ID, err)
	}
	if resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER || resp.GetControllerId() != ctrl.ID {
		t.Errorf("respuesta de %s = %v; quiero NOT_CONTROLLER con controller_id %s", follower.ID, resp, ctrl.ID)
	}
	if got := trailer.Get(controller.ControllerTrailer); len(got) != 1 || got[0] != ctrl.ClientAddr {
		t.Errorf("trailer %s = %v; quiero [%s], la dirección para clientes de %s",
			controller.ControllerTrailer, got, ctrl.ClientAddr, ctrl.ID)
	}
	if !logged(t, ctrl, "controlador activo") {
		t.Errorf("el log de %s no tiene «controlador activo» en nivel INFO", ctrl.ID)
	}
}

func TestControllerProcesses_NodeStopped_FencedAfterSixSecondsAndBackWhenResumed(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "los cinco disponibles", func() bool { return c.allAvailable(ctrl) })
	var quiet *node
	for _, n := range c.Nodes {
		if n != ctrl {
			quiet = n
			break
		}
	}

	// SIGSTOP congela el proceso: no envía heartbeats ni contesta, pero no
	// muere.
	if err := c.Stop(quiet); err != nil {
		t.Fatal(err)
	}
	stopped := time.Now()
	waitFor(t, quiet.ID+" cercado", func() bool {
		fenced, _ := fencedIn(status(ctrl), quiet.ID)
		return fenced
	})
	took := time.Since(stopped)
	t.Logf("%s cercado %v después de parar", quiet.ID, took.Round(10*time.Millisecond))
	if took < controller.DefaultConfig().SessionTimeout-time.Second {
		// El último heartbeat pudo salir hasta 1 s antes de SIGSTOP.
		t.Errorf("cercado a los %v; quiero tras unos 6 s sin heartbeats", took)
	}

	if err := c.Cont(quiet); err != nil {
		t.Fatal(err)
	}
	waitFor(t, quiet.ID+" disponible otra vez", func() bool {
		fenced, found := fencedIn(status(ctrl), quiet.ID)
		return found && !fenced
	})
}

func TestControllerProcesses_ControllerKilled_AnotherTakesOverAndFencesIt(t *testing.T) {
	c := newClusterWith(t, true)
	old := c.controllerNode(nil)
	waitFor(t, "los cinco disponibles", func() bool { return c.allAvailable(old) })

	c.Kill(old)
	next := c.controllerNode(old)
	active := time.Now()
	waitFor(t, "el controlador nuevo cerca al anterior", func() bool {
		fenced, _ := fencedIn(status(next), old.ID)
		return fenced
	})
	took := time.Since(active)
	t.Logf("%s cercado %v después de que %s fuera controlador", old.ID, took.Round(10*time.Millisecond), next.ID)
	if took < controller.DefaultConfig().SessionTimeout-time.Second {
		t.Errorf("cercado a los %v; quiero tras el periodo de gracia de 6 s", took)
	}
	for _, msg := range []string{"controlador activo", "tabla de sesiones nueva; periodo de gracia", "nodo cercado por falta de heartbeats"} {
		if !logged(t, next, msg) {
			t.Errorf("el log de %s no tiene %q en nivel INFO", next.ID, msg)
		}
	}
}
