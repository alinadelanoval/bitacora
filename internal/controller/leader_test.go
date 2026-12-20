package controller

import (
	"errors"
	"testing"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// withPedidos deja n1…n5 disponibles y crea pedidos con dos particiones de
// tres réplicas: p0 = n1, n2, n3 y p1 = n2, n3, n4.
func withPedidos(t *testing.T) (*group, *member) {
	t.Helper()
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	makeAvailable(t, c, "n1", "n2", "n3", "n4", "n5")
	if _, _, err := c.c.CreateTopic(t.Context(), "r1", "pedidos", 2, 3); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	return g, c
}

func TestControllerElectLeader_ISRMember_BecomesLeaderWithNextEpoch(t *testing.T) {
	_, c := withPedidos(t)
	p, applied, err := c.c.ElectLeader(t.Context(), "pedidos", 0, "n3")
	if err != nil {
		t.Fatalf("ElectLeader: %v", err)
	}
	if p.Leader != "n3" || p.LeaderEpoch != 1 {
		t.Fatalf("partición %+v; quiero líder n3 con epoch 1", p)
	}
	if applied == 0 {
		t.Fatalf("índice aplicado %d", applied)
	}
	tp, _ := c.log.Current().Topic("pedidos")
	if q := tp.Partitions[1]; q.Leader != "n2" || q.LeaderEpoch != 0 {
		t.Fatalf("p1 cambió: %+v", q)
	}
}

func TestControllerElectLeader_AlreadyLeader_WritesNothing(t *testing.T) {
	_, c := withPedidos(t)
	before := c.log.Current().Index()
	p, _, err := c.c.ElectLeader(t.Context(), "pedidos", 0, "n1")
	if err != nil || p.Leader != "n1" || p.LeaderEpoch != 0 {
		t.Fatalf("ElectLeader = %+v, %v; quiero n1 con epoch 0", p, err)
	}
	if got := c.log.Current().Index(); got != before {
		t.Fatalf("índice %d tras ElectLeader; quiero %d, sin escribir", got, before)
	}
}

func TestControllerElectLeader_Ineligible_Rejected(t *testing.T) {
	_, c := withPedidos(t)
	tests := []struct {
		name      string
		topic     string
		partition int32
		leader    string
		want      error
	}{
		{"fuera del ISR", "pedidos", 0, "n4", ErrIneligibleLeader},
		{"nodo desconocido", "pedidos", 0, "n9", ErrIneligibleLeader},
		{"tema desconocido", "otro", 0, "n1", ErrUnknownPartition},
		{"partición fuera de rango", "pedidos", 2, "n1", ErrUnknownPartition},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, _, err := c.c.ElectLeader(t.Context(), tt.topic, tt.partition, tt.leader); !errors.Is(err, tt.want) {
				t.Fatalf("err = %v; quiero %v", err, tt.want)
			}
		})
	}
}

func TestControllerElectLeader_OnFollower_NotController(t *testing.T) {
	g, c := withPedidos(t)
	f := g.other(c)
	var nc *metadata.NotControllerError
	if _, _, err := f.c.ElectLeader(t.Context(), "pedidos", 0, "n2"); !errors.As(err, &nc) {
		t.Fatalf("err = %v; quiero NotControllerError", err)
	}
}

func TestGRPCServerElectLeader_Codes(t *testing.T) {
	g, c := withPedidos(t)
	cli := call(t, c.addr)
	resp, err := cli.ElectLeader(t.Context(), &controllerv1.ElectLeaderRequest{Topic: "pedidos", Partition: 1, LeaderId: "n4"})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("ElectLeader = %v, %v", resp, err)
	}
	if p := resp.GetPartition(); p.GetLeaderId() != "n4" || p.GetLeaderEpoch() != 1 || resp.GetAppliedIndex() == 0 {
		t.Fatalf("respuesta %v; quiero líder n4, epoch 1 e índice aplicado", resp)
	}
	for _, tt := range []struct {
		addr string
		req  *controllerv1.ElectLeaderRequest
		want bitacorav1.ErrorCode
	}{
		{c.addr, &controllerv1.ElectLeaderRequest{Topic: "pedidos", Partition: 0, LeaderId: "n5"}, bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{c.addr, &controllerv1.ElectLeaderRequest{Topic: "nada", LeaderId: "n1"}, bitacorav1.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION},
		{c.addr, &controllerv1.ElectLeaderRequest{Topic: "pedidos"}, bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{g.other(c).addr, &controllerv1.ElectLeaderRequest{Topic: "pedidos", LeaderId: "n2"}, bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER},
	} {
		resp, err := call(t, tt.addr).ElectLeader(t.Context(), tt.req)
		if err != nil || resp.GetError() != tt.want {
			t.Errorf("ElectLeader(%v) = %v, %v; quiero %v", tt.req, resp.GetError(), err, tt.want)
		}
	}
}
