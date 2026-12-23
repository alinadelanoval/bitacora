package faults

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpcstatus "google.golang.org/grpc/status"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	raftv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/raft/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/auth"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// clusterAuth son los tokens de una prueba con autenticación: el de clúster y
// uno por rol de cliente, y los archivos que reciben los nodos.
type clusterAuth struct {
	clusterToken     string
	clusterTokenPath string
	tokensPath       string
	tokens           map[auth.Role]string // rol → token de cliente
}

func randomToken(t *testing.T) string {
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// newAuthFiles crea el token de clúster (con permisos 0600) y el archivo de
// tokens de los clientes, con un principal por rol.
func newAuthFiles(t *testing.T) *clusterAuth {
	t.Helper()
	dir := t.TempDir()
	a := &clusterAuth{clusterToken: randomToken(t), clusterTokenPath: filepath.Join(dir, "cluster-token"),
		tokensPath: filepath.Join(dir, "tokens.json"), tokens: map[auth.Role]string{}}
	if err := os.WriteFile(a.clusterTokenPath, []byte(a.clusterToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	type entry struct {
		Name   string `json:"name"`
		Role   string `json:"role"`
		SHA256 string `json:"token_sha256"`
	}
	var entries []entry
	for _, r := range []auth.Role{auth.RoleProducer, auth.RoleConsumer, auth.RoleAdmin} {
		a.tokens[r] = randomToken(t)
		entries = append(entries, entry{Name: "prueba-" + string(r), Role: string(r), SHA256: auth.HashToken(a.tokens[r])})
	}
	data, _ := json.Marshal(map[string]any{"principals": entries})
	if err := os.WriteFile(a.tokensPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return a
}

// auditEvents devuelve los eventos de auditoría del log de n.
func auditEvents(t *testing.T, n *node) []map[string]any {
	t.Helper()
	f, err := os.Open(n.Log())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []map[string]any
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var m map[string]any
		if json.Unmarshal(sc.Bytes(), &m) == nil && m["msg"] == "auditoría" {
			out = append(out, m)
		}
	}
	return out
}

func adminCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// Con tokens, los cinco nodos forman el grupo y se registran usando el token
// de clúster; un administrador crea un tema desde cualquier nodo (que lo
// reenvía al controlador por el puerto interno), y los demás roles, o una
// llamada sin token, no pueden: reciben PERMISSION_DENIED, el tema no aparece
// en ningún nodo y queda un evento de auditoría sin secretos. Los puertos
// internos no aceptan credenciales de cliente.
func TestAuthProcesses_FiveNodesWithTokens_ClusterWorksAndRolesAreEnforced(t *testing.T) {
	a := newAuthFiles(t)
	c := newClusterAuth(t, true, a)
	ctrl := c.controllerNode(nil)
	for _, n := range c.Nodes {
		waitFor(t, n.ID+" ve a los cinco disponibles", func() bool { return c.allAvailable(n) })
	}
	// Un nodo que no es el controlador, para que CreateTopic se reenvíe.
	entry := c.Nodes[0]
	if entry == ctrl {
		entry = c.Nodes[1]
	}
	dial := func(token string) *client.Client {
		cl, err := client.Dial(entry.ClientAddr, client.WithToken(token))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cl.Close() })
		return cl
	}

	if _, err := dial(a.tokens[auth.RoleAdmin]).CreateTopic(adminCtx(t), "r-pedidos", "pedidos", 2, 3); err != nil {
		t.Fatalf("CreateTopic con token de admin en %s: %v", entry.ID, err)
	}
	for name, token := range map[string]string{"consumer": a.tokens[auth.RoleConsumer],
		"producer": a.tokens[auth.RoleProducer], "sin token": "", "de clúster": a.clusterToken} {
		resp, err := dial(token).Admin.CreateTopic(adminCtx(t), &pb.CreateTopicRequest{RequestId: "r-" + name,
			Topic: "intruso", Partitions: 1, ReplicationFactor: 3})
		if err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED {
			t.Errorf("CreateTopic con token %s: %v (canal: %v); se esperaba PERMISSION_DENIED", name, resp.GetError(), err)
		}
	}

	// El tema permitido llega a todos los nodos; el rechazado, a ninguno.
	for _, n := range c.Nodes {
		md := func() []*pb.TopicMetadata {
			cl, err := client.Dial(n.ClientAddr, client.WithToken(a.tokens[auth.RoleAdmin]))
			if err != nil {
				t.Fatal(err)
			}
			defer cl.Close()
			resp, err := cl.Admin.GetMetadata(adminCtx(t), &pb.GetMetadataRequest{})
			if err != nil {
				return nil
			}
			return resp.GetTopics()
		}
		waitFor(t, n.ID+" ve el tema pedidos", func() bool {
			for _, tp := range md() {
				if tp.GetTopic() == "pedidos" {
					return true
				}
			}
			return false
		})
		for _, tp := range md() {
			if tp.GetTopic() == "intruso" {
				t.Errorf("%s tiene el tema que se rechazó", n.ID)
			}
		}
	}

	// Los puertos internos: sin token, o con uno de cliente, no.
	plain, err := grpc.NewClient("passthrough:///"+entry.RaftAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	if _, err := controllerv1.NewControllerClient(plain).ClusterStatus(adminCtx(t), &controllerv1.ClusterStatusRequest{}); grpcstatus.Code(err) != codes.PermissionDenied {
		t.Errorf("ClusterStatus sin token: %v; se esperaba PermissionDenied", err)
	}
	asAdmin, err := grpc.NewClient("passthrough:///"+entry.RaftAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		auth.WithToken(a.tokens[auth.RoleAdmin]))
	if err != nil {
		t.Fatal(err)
	}
	defer asAdmin.Close()
	if _, err := raftv1.NewRaftClient(asAdmin).AppendEntries(adminCtx(t), &raftv1.AppendEntriesRequest{}); grpcstatus.Code(err) != codes.PermissionDenied {
		t.Errorf("AppendEntries con token de admin: %v; se esperaba PermissionDenied", err)
	}

	// La auditoría del nodo de entrada: los cuatro CreateTopic rechazados, los
	// dos rechazos internos y el CreateTopic permitido, con su resultado.
	var denied, allowed int
	for _, e := range auditEvents(t, entry) {
		switch e["event"] {
		case "denied":
			denied++
		case "allowed":
			if e["method"] == "/bitacora.v1.Admin/CreateTopic" && e["result"] == "ok" && e["principal"] == "prueba-admin" {
				allowed++
			}
		}
	}
	if denied != 6 || allowed != 1 {
		t.Errorf("auditoría de %s: %d rechazos y %d CreateTopic permitidos; se esperaban 6 y 1", entry.ID, denied, allowed)
	}
	// El cambio de líder es de la administración: el controlador lo acepta con
	// el token de admin y lo rechaza con el de consumidor.
	cl := dial(a.tokens[auth.RoleAdmin])
	md, err := cl.Admin.GetMetadata(adminCtx(t), &pb.GetMetadataRequest{Topics: []string{"pedidos"}})
	if err != nil || len(md.GetTopics()) != 1 {
		t.Fatalf("GetMetadata pedidos: %v %v", md, err)
	}
	p0 := md.GetTopics()[0].GetPartitions()[0]
	var target string
	for _, id := range p0.GetIsrIds() {
		if id != p0.GetLeaderId() {
			target = id
			break
		}
	}
	for _, role := range []auth.Role{auth.RoleConsumer, auth.RoleAdmin} {
		conn, err := grpc.NewClient("passthrough:///"+ctrl.RaftAddr, grpc.WithTransportCredentials(insecure.NewCredentials()),
			auth.WithToken(a.tokens[role]))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := controllerv1.NewControllerClient(conn).ElectLeader(adminCtx(t),
			&controllerv1.ElectLeaderRequest{Topic: "pedidos", Partition: 0, LeaderId: target})
		conn.Close()
		switch {
		case role == auth.RoleConsumer && (err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED):
			t.Errorf("ElectLeader con token de consumidor: %v (canal: %v); se esperaba PERMISSION_DENIED", resp.GetError(), err)
		case role == auth.RoleAdmin && (err != nil || resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE || resp.GetPartition().GetLeaderId() != target):
			t.Errorf("ElectLeader con token de admin hacia %s: %v (canal: %v)", target, resp, err)
		}
	}

	// Las operaciones de grupo llegan al controlador con el token de clúster del
	// nodo que las reenvía, y solo si el cliente tiene el papel.
	for role, want := range map[auth.Role]pb.ErrorCode{auth.RoleConsumer: pb.ErrorCode_ERROR_CODE_NONE,
		auth.RoleProducer: pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED} {
		resp, err := dial(a.tokens[role]).Groups.Heartbeat(adminCtx(t), &pb.HeartbeatRequest{GroupId: "g", MemberId: "c1", Topics: []string{"pedidos"}})
		if err != nil || resp.GetError() != want {
			t.Errorf("Heartbeat con token de %s: %v (canal: %v); se esperaba %v", role, resp.GetError(), err, want)
		}
	}

	// Ningún log de ningún nodo contiene un token ni su hash.
	secrets := []string{a.clusterToken}
	for _, tok := range a.tokens {
		secrets = append(secrets, tok)
	}
	for _, n := range c.Nodes {
		data, err := os.ReadFile(n.Log())
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range secrets {
			if strings.Contains(string(data), s) || strings.Contains(string(data), auth.HashToken(s)) {
				t.Errorf("el log de %s contiene un token o su hash", n.ID)
			}
		}
	}
}

// Un nodo con un token de clúster distinto no entra: los demás rechazan sus
// llamadas y él no consigue registrarse, mientras el resto sigue funcionando.
func TestAuthProcesses_NodeWithWrongClusterToken_IsLeftOut(t *testing.T) {
	a := newAuthFiles(t)
	c := newClusterAuth(t, true, a)
	c.controllerNode(nil)
	for _, n := range c.Nodes {
		waitFor(t, n.ID+" ve a los cinco disponibles", func() bool { return c.allAvailable(n) })
	}

	// n5 vuelve a arrancar con otro token de clúster.
	n5 := c.Nodes[4]
	c.Kill(n5)
	wrong := filepath.Join(t.TempDir(), "otro-token")
	if err := os.WriteFile(wrong, []byte(randomToken(t)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.Restart(n5, "--cluster-token-file", wrong); err != nil {
		t.Fatal(err)
	}

	// Los demás lo cercan al dejar de recibir sus heartbeats, y sus llamadas
	// quedan en la auditoría como token desconocido.
	n1 := c.Nodes[0]
	waitFor(t, "n1 ve cercado a n5", func() bool {
		fenced, found := fencedIn(status(n1), n5.ID)
		return found && fenced
	})
	waitFor(t, "un rechazo del token de n5 en la auditoría de algún nodo", func() bool {
		for _, n := range c.Nodes[:4] {
			for _, e := range auditEvents(t, n) {
				if e["event"] == "denied" && e["reason"] == "token desconocido" {
					return true
				}
			}
		}
		return false
	})
	// Los otros cuatro siguen confirmando.
	if who := c.propose("tras-n5"); who == "" {
		t.Fatal("el grupo dejó de confirmar con n5 fuera")
	}
}
