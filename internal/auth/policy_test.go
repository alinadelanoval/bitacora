package auth

import (
	"strings"
	"testing"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	raftv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/raft/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var allRoles = []Role{RoleProducer, RoleConsumer, RoleAdmin, RoleNode}

// allMethods devuelve todos los métodos gRPC de los tres protos del proyecto,
// de la forma "/paquete.Servicio/Método".
func allMethods() []string {
	var out []string
	for _, fd := range []protoreflect.FileDescriptor{pb.File_bitacora_v1_bitacora_proto,
		raftv1.File_bitacora_raft_v1_raft_proto, controllerv1.File_bitacora_controller_v1_controller_proto,
		controllerv1.File_bitacora_controller_v1_groups_proto} {
		for i := range fd.Services().Len() {
			s := fd.Services().Get(i)
			for j := range s.Methods().Len() {
				out = append(out, "/"+string(s.FullName())+"/"+string(s.Methods().Get(j).Name()))
			}
		}
	}
	return out
}

func isPublic(method string) bool {
	return strings.HasPrefix(method, "/bitacora.v1.Log/") || strings.HasPrefix(method, "/bitacora.v1.Groups/") ||
		strings.HasPrefix(method, "/bitacora.v1.Admin/")
}

// Ninguna RPC se queda sin dueño por olvido: si un proto gana un método, esta
// prueba obliga a decidir quién puede llamarlo.
func TestPermissions_EveryMethodOfEveryService_HasARole(t *testing.T) {
	methods := allMethods()
	if len(methods) < 20 {
		t.Fatalf("solo %d métodos: no se leyeron los protos", len(methods))
	}
	for _, m := range methods {
		var roles []Role
		for _, r := range allRoles {
			if Allowed(r, m) {
				roles = append(roles, r)
			}
		}
		if len(roles) == 0 {
			t.Errorf("%s no lo puede llamar ningún rol", m)
		}
	}
}

// adminInternal son las RPC internas que también usa la CLI de
// administración: las consultas de estado y el cambio de líder.
var adminInternal = map[string]bool{
	"/bitacora.controller.v1.Controller/ClusterStatus": true,
	"/bitacora.controller.v1.Controller/DescribeGroup": true,
	"/bitacora.controller.v1.Controller/ElectLeader":   true,
	"/bitacora.controller.v1.Node/Status":              true,
}

// Ningún rol concede las capacidades de otro: los clientes no llegan a los
// servicios internos (salvo esas dos de la administración) y los nodos no
// usan la API pública.
func TestPermissions_ClientsAndNodes_StayOnTheirSideOfTheBoundary(t *testing.T) {
	for _, m := range allMethods() {
		for _, r := range []Role{RoleProducer, RoleConsumer, RoleAdmin} {
			if !isPublic(m) && Allowed(r, m) && !(r == RoleAdmin && adminInternal[m]) {
				t.Errorf("el rol %s puede llamar al servicio interno %s", r, m)
			}
		}
		if isPublic(m) && Allowed(RoleNode, m) {
			t.Errorf("el rol node puede llamar a la API pública %s", m)
		}
	}
}

// La tabla del contrato («Administración y autenticación»), operación por
// operación.
func TestPermissions_ContractTable(t *testing.T) {
	cases := []struct {
		method string
		roles  []Role
	}{
		{"/bitacora.v1.Log/Produce", []Role{RoleProducer}},
		{"/bitacora.v1.Admin/InitProducerId", []Role{RoleProducer}},
		{"/bitacora.v1.Log/Fetch", []Role{RoleConsumer}},
		{"/bitacora.v1.Log/ListOffsets", []Role{RoleConsumer, RoleAdmin}},
		{"/bitacora.v1.Groups/Heartbeat", []Role{RoleConsumer}},
		{"/bitacora.v1.Groups/CommitOffsets", []Role{RoleConsumer}},
		{"/bitacora.v1.Groups/FetchCommittedOffsets", []Role{RoleConsumer}},
		{"/bitacora.v1.Admin/CreateTopic", []Role{RoleAdmin}},
		{"/bitacora.v1.Admin/ResetGroupOffsets", []Role{RoleAdmin}},
		{"/bitacora.v1.Admin/GetMetadata", []Role{RoleProducer, RoleConsumer, RoleAdmin}},
		{"/bitacora.v1.Replication/ReplicaFetch", []Role{RoleNode}},
		{"/bitacora.raft.v1.Raft/AppendEntries", []Role{RoleNode}},
		{"/bitacora.controller.v1.Controller/CreateTopic", []Role{RoleNode}},
		{"/bitacora.controller.v1.Controller/ClusterStatus", []Role{RoleAdmin, RoleNode}},
		{"/bitacora.controller.v1.Controller/DescribeGroup", []Role{RoleAdmin, RoleNode}},
		{"/bitacora.controller.v1.Node/Status", []Role{RoleAdmin, RoleNode}},
		{"/bitacora.controller.v1.Controller/ElectLeader", []Role{RoleAdmin, RoleNode}},
		{"/bitacora.controller.v1.Controller/RegisterBroker", []Role{RoleNode}},
		{"/bitacora.controller.v1.Controller/AlterPartition", []Role{RoleNode}},
		{"/bitacora.controller.v1.GroupCoordinator/ResetGroupOffsets", []Role{RoleNode}},
	}
	for _, c := range cases {
		for _, r := range allRoles {
			want := false
			for _, ok := range c.roles {
				want = want || ok == r
			}
			if got := Allowed(r, c.method); got != want {
				t.Errorf("Allowed(%s, %s) = %v; se esperaba %v", r, c.method, got, want)
			}
		}
	}
}

// Un método que no está en la tabla, o que solo se parece a uno que sí, está
// prohibido para todos.
func TestPermissions_UnknownOrLookalikeMethods_DeniedToEveryone(t *testing.T) {
	for _, m := range []string{"/bitacora.v1.Log/ProduceAll", "/bitacora.v1.GroupsAdmin/Heartbeat",
		"/bitacora.v2.Log/Produce", "/bitacora.v1.Log/", "", "Produce"} {
		for _, r := range append(allRoles, Role("root")) {
			if Allowed(r, m) {
				t.Errorf("Allowed(%q, %q) = true", r, m)
			}
		}
	}
}
