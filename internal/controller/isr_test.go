package controller

import (
	"errors"
	"slices"
	"testing"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// alterP0 pide para pedidos-0 el ISR isr, como su líder n1, con las épocas
// de la imagen actual.
func alterP0(t *testing.T, c *member, isr ...string) (metadata.Partition, error) {
	t.Helper()
	p := partition0(c)
	return c.c.AlterPartition(t.Context(), AlterPartitionRequest{Topic: "pedidos", Partition: 0, Leader: p.Leader,
		LeaderEpoch: p.LeaderEpoch, PartitionEpoch: p.PartitionEpoch, ISR: isr})
}

func TestControllerAlterPartition_ShrinkThenExpand_EachRaisesThePartitionEpoch(t *testing.T) {
	_, c := withPedidos(t)
	before := partition0(c)
	p, err := alterP0(t, c, "n1", "n2")
	if err != nil {
		t.Fatalf("sacar a n3: %v", err)
	}
	if !slices.Equal(p.ISR, []string{"n1", "n2"}) || p.PartitionEpoch != before.PartitionEpoch+1 || p.LeaderEpoch != before.LeaderEpoch {
		t.Fatalf("tras sacar a n3: %+v (antes %+v)", p, before)
	}
	p, err = alterP0(t, c, "n1", "n2", "n3")
	if err != nil {
		t.Fatalf("readmitir a n3: %v", err)
	}
	if len(p.ISR) != 3 || p.PartitionEpoch != before.PartitionEpoch+2 {
		t.Fatalf("tras readmitir a n3: %+v", p)
	}
	if got := partition0(c); got.PartitionEpoch != p.PartitionEpoch || len(got.ISR) != 3 {
		t.Fatalf("la imagen dice %+v", got)
	}
}

func TestControllerAlterPartition_StaleOrInvalid_RejectedWithoutWriting(t *testing.T) {
	_, c := withPedidos(t)
	cur := partition0(c)
	base := AlterPartitionRequest{Topic: "pedidos", Partition: 0, Leader: cur.Leader,
		LeaderEpoch: cur.LeaderEpoch, PartitionEpoch: cur.PartitionEpoch, ISR: []string{"n1", "n2"}}
	with := func(f func(*AlterPartitionRequest)) AlterPartitionRequest {
		r := base
		f(&r)
		return r
	}
	for _, tt := range []struct {
		name string
		req  AlterPartitionRequest
		want error
	}{
		{"no la pide la líder", with(func(r *AlterPartitionRequest) { r.Leader = "n2" }), ErrStaleLeader},
		{"época de líder antigua", with(func(r *AlterPartitionRequest) { r.LeaderEpoch-- }), ErrStaleLeader},
		{"época de líder futura", with(func(r *AlterPartitionRequest) { r.LeaderEpoch++ }), ErrStaleLeader},
		{"época de partición antigua", with(func(r *AlterPartitionRequest) { r.PartitionEpoch-- }), ErrStalePartitionEpoch},
		{"sin la líder", with(func(r *AlterPartitionRequest) { r.ISR = []string{"n2", "n3"} }), ErrInvalidISR},
		{"nodo repetido", with(func(r *AlterPartitionRequest) { r.ISR = []string{"n1", "n2", "n2"} }), ErrInvalidISR},
		{"nodo que no es réplica", with(func(r *AlterPartitionRequest) { r.ISR = []string{"n1", "n4"} }), ErrInvalidISR},
		{"partición desconocida", with(func(r *AlterPartitionRequest) { r.Partition = 9 }), ErrUnknownPartition},
	} {
		t.Run(tt.name, func(t *testing.T) {
			before := c.log.Current().Index()
			if _, err := c.c.AlterPartition(t.Context(), tt.req); !errors.Is(err, tt.want) {
				t.Fatalf("err = %v; quiero %v", err, tt.want)
			}
			if got := partition0(c); got.PartitionEpoch != cur.PartitionEpoch || len(got.ISR) != 3 {
				t.Fatalf("la partición cambió: %+v", got)
			}
			if tt.want != ErrInvalidISR && c.log.Current().Index() != before {
				t.Fatal("un rechazo por época escribió en el log de metadatos")
			}
		})
	}
}

// Dos peticiones decididas sobre la misma imagen: solo se aplica la primera.
func TestControllerAlterPartition_TwoOnTheSameImage_OnlyOneApplied(t *testing.T) {
	_, c := withPedidos(t)
	cur := partition0(c)
	req := AlterPartitionRequest{Topic: "pedidos", Partition: 0, Leader: cur.Leader,
		LeaderEpoch: cur.LeaderEpoch, PartitionEpoch: cur.PartitionEpoch, ISR: []string{"n1", "n2"}}
	if _, err := c.c.AlterPartition(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	req.ISR = []string{"n1", "n3"}
	if _, err := c.c.AlterPartition(t.Context(), req); !errors.Is(err, ErrStalePartitionEpoch) {
		t.Fatalf("segunda petición: %v; quiero ErrStalePartitionEpoch", err)
	}
	if got := partition0(c); !slices.Equal(got.ISR, []string{"n1", "n2"}) {
		t.Fatalf("ISR %v; quiero el de la primera petición", got.ISR)
	}
}

func TestGRPCServerAlterPartition_Codes(t *testing.T) {
	g, c := withPedidos(t)
	cur := partition0(c)
	req := func(f func(*controllerv1.AlterPartitionRequest)) *controllerv1.AlterPartitionRequest {
		r := &controllerv1.AlterPartitionRequest{Topic: "pedidos", Partition: 0, LeaderId: cur.Leader,
			LeaderEpoch: cur.LeaderEpoch, PartitionEpoch: cur.PartitionEpoch, IsrIds: []string{"n1", "n2"}}
		f(r)
		return r
	}
	for _, tt := range []struct {
		name string
		addr string
		req  *controllerv1.AlterPartitionRequest
		want bitacorav1.ErrorCode
	}{
		{"sin ISR", c.addr, req(func(r *controllerv1.AlterPartitionRequest) { r.IsrIds = nil }), bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"otra líder", c.addr, req(func(r *controllerv1.AlterPartitionRequest) { r.LeaderId = "n3" }), bitacorav1.ErrorCode_ERROR_CODE_FENCED_LEADER_EPOCH},
		{"época de partición antigua", c.addr, req(func(r *controllerv1.AlterPartitionRequest) { r.PartitionEpoch-- }), bitacorav1.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION},
		{"ISR sin la líder", c.addr, req(func(r *controllerv1.AlterPartitionRequest) { r.IsrIds = []string{"n2"} }), bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"tema desconocido", c.addr, req(func(r *controllerv1.AlterPartitionRequest) { r.Topic = "nada" }), bitacorav1.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION},
		{"en otro nodo", g.other(c).addr, req(func(*controllerv1.AlterPartitionRequest) {}), bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER},
		{"válida", c.addr, req(func(*controllerv1.AlterPartitionRequest) {}), bitacorav1.ErrorCode_ERROR_CODE_NONE},
	} {
		resp, err := call(t, tt.addr).AlterPartition(t.Context(), tt.req)
		if err != nil || resp.GetError() != tt.want {
			t.Errorf("%s: %v, %v; quiero %v", tt.name, resp.GetError(), err, tt.want)
		}
		if tt.want == bitacorav1.ErrorCode_ERROR_CODE_NONE && len(resp.GetPartition().GetIsrIds()) != 2 {
			t.Errorf("%s: partición %v; quiero el ISR nuevo", tt.name, resp.GetPartition())
		}
	}
}
