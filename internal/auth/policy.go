// Package auth autentica a quien llama por gRPC con un token y autoriza cada
// llamada según su rol, antes de que llegue al servicio
// (docs/confianza.md, ADR-009).
//
// Cada token identifica un principal con uno de los roles del contrato:
// producer, consumer y admin para los clientes, y node para las llamadas entre
// nodos, que usan un token de clúster distinto de los de los clientes. Los
// tokens se guardan como su hash SHA-256 y se comparan en tiempo constante.
// La tabla de permisos de este archivo es el único sitio que decide qué RPC
// puede hacer cada rol.
package auth

import (
	"fmt"
	"strings"
)

// Role es el rol de un principal (docs/contract.md, «Administración y
// autenticación»).
type Role string

const (
	RoleProducer Role = "producer"
	RoleConsumer Role = "consumer"
	RoleAdmin    Role = "admin"
	// RoleNode es el de los nodos entre sí. Solo lo da el token de clúster:
	// ningún token de cliente puede tenerlo.
	RoleNode Role = "node"
)

// Principal es quien hace una llamada: un nombre, para la auditoría, y su rol.
type Principal struct {
	Name string
	Role Role
}

func parseRole(s string) (Role, error) {
	switch r := Role(s); r {
	case RoleProducer, RoleConsumer, RoleAdmin, RoleNode:
		return r, nil
	}
	return "", fmt.Errorf("rol desconocido %q", s)
}

// permissions es la tabla rol → RPC permitidas, el único sitio que la define.
// Una entrada que termina en «/» permite todos los métodos de ese servicio.
// Lo que no aparece está prohibido para todos.
//
// GetMetadata es de todos los roles de cliente: un productor y un consumidor
// lo necesitan para encontrar a la líder de cada partición. Los servicios
// internos (Replication, Raft, Controller, GroupCoordinator) son solo del rol
// node, salvo
// ClusterStatus, DescribeGroup, Node.Status y ElectLeader, las consultas de
// estado y el cambio de líder que usa la CLI de administración. ListOffsets es también del
// rol admin: da posiciones de una partición, no sus registros, y la CLI lo usa
// para calcular el retraso de un grupo.
var permissions = map[Role][]string{
	RoleProducer: {
		"/bitacora.v1.Log/Produce",
		"/bitacora.v1.Admin/InitProducerId",
		"/bitacora.v1.Admin/GetMetadata",
	},
	RoleConsumer: {
		"/bitacora.v1.Log/Fetch",
		"/bitacora.v1.Log/ListOffsets",
		"/bitacora.v1.Groups/",
		"/bitacora.v1.Admin/GetMetadata",
	},
	RoleAdmin: {
		"/bitacora.v1.Admin/GetMetadata",
		"/bitacora.v1.Admin/CreateTopic",
		"/bitacora.v1.Admin/ResetGroupOffsets",
		"/bitacora.v1.Log/ListOffsets",
		"/bitacora.controller.v1.Controller/ClusterStatus",
		"/bitacora.controller.v1.Controller/DescribeGroup",
		"/bitacora.controller.v1.Controller/ElectLeader",
		"/bitacora.controller.v1.Node/Status",
	},
	RoleNode: {
		"/bitacora.v1.Replication/",
		"/bitacora.raft.v1.Raft/",
		"/bitacora.controller.v1.Controller/",
		"/bitacora.controller.v1.GroupCoordinator/",
		"/bitacora.controller.v1.Node/",
	},
}

// audited son las RPC que cambian el estado administrativo: además de las
// llamadas rechazadas, la auditoría anota cada una de estas aunque se
// permita, con su resultado.
var audited = map[string]bool{
	"/bitacora.v1.Admin/CreateTopic":                 true,
	"/bitacora.v1.Admin/ResetGroupOffsets":           true,
	"/bitacora.controller.v1.Controller/ElectLeader": true,
}

// Allowed dice si el rol puede llamar al método gRPC (de la forma
// "/paquete.Servicio/Método").
func Allowed(role Role, method string) bool {
	for _, p := range permissions[role] {
		if p == method || (strings.HasSuffix(p, "/") && strings.HasPrefix(method, p)) {
			return true
		}
	}
	return false
}
