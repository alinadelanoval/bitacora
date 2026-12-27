package controller

import (
	"fmt"
	"testing"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	grp "github.com/alinadelanoval/bitacora/internal/group"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// Cualquier nodo responde con su copia: los miembros en orden, lo que tiene
// y lo que deja cada uno, y el progreso confirmado por tema y partición.
func TestGRPCServer_DescribeGroup_AnyNodeAnswersFromItsImage(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)
	p := func(topic string, i int32) grp.Partition { return grp.Partition{Topic: topic, Index: i} }
	state := grp.State{Epoch: 4, Members: []grp.Member{
		{ID: "a", Topics: []string{"t"}, Epoch: 3, Current: []grp.Partition{p("t", 0), p("t", 1)}, Revoking: []grp.Partition{p("t", 1)}},
		{ID: "b", Topics: []string{"t", "u"}, Epoch: 4, Current: []grp.Partition{p("u", 0)}},
	}}
	if err := c.log.Propose(t.Context(), metadata.GroupChange{Group: "g", State: state}); err != nil {
		t.Fatal(err)
	}
	rev := c.log.Current().Group("g").Revision
	if err := c.log.Propose(t.Context(), metadata.CommitOffsets{Group: "g", Revision: rev, Offsets: []metadata.PartitionOffset{
		{Partition: p("u", 0), Next: 7}, {Partition: p("t", 1), Next: 3}, {Partition: p("t", 0), Next: 12}}}); err != nil {
		t.Fatal(err)
	}
	f := g.other(c)
	eventually(t, "el seguidor aplica el progreso", func() bool { return len(f.log.Current().Group("g").Offsets) == 3 })

	resp, err := call(t, f.addr).DescribeGroup(t.Context(), &controllerv1.DescribeGroupRequest{GroupId: "g"})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("DescribeGroup: %v, %v", resp.GetError(), err)
	}
	if resp.GetNodeId() != f.id || resp.GetAppliedIndex() == 0 || resp.GetGroupEpoch() != 4 {
		t.Errorf("respuesta de %s, índice %d, época %d; quiero %s, índice > 0, época 4",
			resp.GetNodeId(), resp.GetAppliedIndex(), resp.GetGroupEpoch(), f.id)
	}
	members := resp.GetMembers()
	if len(members) != 2 || members[0].GetMemberId() != "a" || members[1].GetMemberId() != "b" {
		t.Fatalf("miembros %v; quiero a y b", members)
	}
	a := members[0]
	if a.GetMemberEpoch() != 3 || len(a.GetCurrent()) != 2 || len(a.GetRevoking()) != 1 || a.GetRevoking()[0].GetPartition() != 1 {
		t.Errorf("miembro a = %v; quiero época 3, t-0 y t-1, dejando t-1", a)
	}
	if b := members[1]; len(b.GetTopics()) != 2 || b.GetCurrent()[0].GetTopic() != "u" || len(b.GetRevoking()) != 0 {
		t.Errorf("miembro b = %v; quiero temas t y u, con u-0 y nada que dejar", b)
	}
	var got []string
	for _, o := range resp.GetOffsets() {
		got = append(got, fmt.Sprintf("%s-%d=%d", o.GetTopicPartition().GetTopic(), o.GetTopicPartition().GetPartition(),
			o.GetNextOffset()))
	}
	if want := "[t-0=12 t-1=3 u-0=7]"; fmt.Sprint(got) != want {
		t.Errorf("progreso %v; quiero %s, ordenado por tema y partición", got, want)
	}
}

// Un grupo en el que nadie ha entrado no es un error; un identificador no
// válido, sí.
func TestGRPCServer_DescribeGroup_UnknownEmptyInvalidRejected(t *testing.T) {
	g := startGroup(t, 3, testConfig())
	c := g.controller(t)
	resp, err := call(t, c.addr).DescribeGroup(t.Context(), &controllerv1.DescribeGroupRequest{GroupId: "nadie"})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE || len(resp.GetMembers()) != 0 ||
		len(resp.GetOffsets()) != 0 || resp.GetGroupEpoch() != 0 {
		t.Errorf("grupo desconocido: %v, %v; quiero vacío y sin error", resp, err)
	}
	long := make([]byte, groupIDMax+1)
	for i := range long {
		long[i] = 'x'
	}
	for _, id := range []string{"", "con espacio", "../fuera", string(long)} {
		resp, err := call(t, c.addr).DescribeGroup(t.Context(), &controllerv1.DescribeGroupRequest{GroupId: id})
		if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST {
			t.Errorf("%q: %v, %v; quiero INVALID_REQUEST", id, resp.GetError(), err)
		}
	}
}
