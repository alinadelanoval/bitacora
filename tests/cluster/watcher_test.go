package cluster

import (
	"testing"

	controllerpb "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

func TestControllerOf_TwoClaimIt_HighestTermWins(t *testing.T) {
	old := &controllerpb.ClusterStatusResponse{NodeId: "n1", IsController: true, Term: 3}
	current := &controllerpb.ClusterStatusResponse{NodeId: "n2", IsController: true, Term: 4}
	other := &controllerpb.ClusterStatusResponse{NodeId: "n3", Term: 5}
	for _, all := range [][]*controllerpb.ClusterStatusResponse{{old, current, other}, {other, current, old}} {
		if got, err := controllerOf(all); err != nil || got != "n2" {
			t.Errorf("controllerOf = %q, %v; se esperaba n2", got, err)
		}
	}
	if got, err := controllerOf([]*controllerpb.ClusterStatusResponse{other}); err == nil {
		t.Errorf("controllerOf = %q sin controlador activo; se esperaba un error", got)
	}
}

func TestRoleIn_PartitionState_ChoosesTheNode(t *testing.T) {
	c := &Cluster{Nodes: []*Node{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}, {ID: "n4"}}}
	p := &pb.PartitionMetadata{LeaderId: "n2", ReplicaIds: []string{"n1", "n2", "n3"}, IsrIds: []string{"n2", "n3"}}
	four := &pb.PartitionMetadata{LeaderId: "n2", ReplicaIds: []string{"n1", "n2", "n3", "n4"}, IsrIds: []string{"n2", "n3", "n4"}}
	alone := &pb.PartitionMetadata{LeaderId: "n2", ReplicaIds: p.ReplicaIds, IsrIds: []string{"n2"}}
	for _, tc := range []struct {
		role string
		p    *pb.PartitionMetadata
		want string // vacío: ningún nodo tiene el papel
	}{
		{RoleLeader, p, "n2"},
		{RoleFollower, p, "n3"}, // n1 no está en el ISR
		{RoleFollowers, p, "n1,n3"},
		{RoleSpare, p, "n4"},
		{RoleFollower2, four, "n4"},
		{RoleFollower2, p, ""}, // el ISR solo tiene una seguidora
		{RoleFollower, alone, ""},
		{RoleLeader, &pb.PartitionMetadata{}, ""},
		{RoleSpare, nil, ""}, // el tema aún no existe
	} {
		got, err := roleIn(tc.role, tc.p, c)
		if got != tc.want || (err == nil) != (tc.want != "") {
			t.Errorf("roleIn(%s) = %q, %v; se esperaba %q", tc.role, got, err, tc.want)
		}
	}
}
