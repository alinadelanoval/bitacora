package faults

import (
	"testing"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	clustertest "github.com/alinadelanoval/bitacora/tests/cluster"
)

// Una petición repetida en otro nodo, tras morir el controlador que la atendió,
// recibe el mismo identificador, y una nueva, otro.
func TestProducerIDProcesses_ControllerKilled_RetryKeepsItsID(t *testing.T) {
	c := startCluster(t, clustertest.Config{Clients: true, Args: []string{"--producer-ids"}})
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ask := func(n *node, request string) int64 {
		t.Helper()
		resp, err := bitacorav1.NewAdminClient(public(t, n)).InitProducerId(prodCtx(t), &bitacorav1.InitProducerIdRequest{RequestId: request})
		if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
			t.Fatalf("InitProducerId en %s: %v, %v", n.ID, resp.GetError(), err)
		}
		return resp.GetProducerId()
	}
	a, b := ask(ctrl, "a"), ask(ctrl, "b")
	c.Kill(ctrl)
	seen := map[int64]string{a: "a", b: "b"}
	for _, n := range c.Nodes {
		if n == ctrl {
			continue
		}
		if again := ask(n, "a"); again != a {
			t.Errorf("reintento en %s: %d; se esperaba %d", n.ID, again, a)
		}
		id := ask(n, n.ID)
		if owner, dup := seen[id]; dup {
			t.Errorf("%s y %s tienen el mismo identificador, %d", owner, n.ID, id)
		}
		seen[id] = n.ID
	}
}
