package faults

import (
	"bytes"
	"fmt"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/auth"
	"github.com/alinadelanoval/bitacora/pkg/client"
	"google.golang.org/grpc"
)

// buildCLI compila la herramienta bitacora y devuelve su ruta.
func buildCLI(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "bitacora")
	out, err := exec.Command("go", "build", "-o", bin, "github.com/alinadelanoval/bitacora/cmd/bitacora").CombinedOutput()
	if err != nil {
		t.Fatalf("compilar la CLI: %v\n%s", err, out)
	}
	return bin
}

// En cinco procesos con autenticación: un consumidor del grupo confirma parte
// de lo que lee, y `bitacora group describe`, con el token de admin, muestra
// el miembro, sus particiones, lo confirmado, el high watermark y el retraso
// de cada una. Con el token de consumidor, la orden se rechaza.
func TestGroupDescribeProcesses_WithAdminToken_MembersCommittedAndLag(t *testing.T) {
	a := newAuthFiles(t)
	c := newClusterAuth(t, true, a)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	cli := buildCLI(t)
	admin, err := client.Dial(c.Nodes[0].ClientAddr, client.WithToken(a.tokens[auth.RoleAdmin]))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.CreateTopic(adminCtx(t), "r-pedidos", "pedidos", 2, 3); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	p, err := client.NewProducer(client.ProducerConfig{Seeds: []string{c.Nodes[0].ClientAddr},
		DialOptions: []grpc.DialOption{client.WithToken(a.tokens[auth.RoleProducer])}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for part := int32(0); part < 2; part++ {
		for i := range 20 {
			part := part
			if r := p.Produce(prodCtx(t), client.Message{Topic: "pedidos", Partition: &part, Value: []byte(fmt.Sprint(i))}); r.Err != nil {
				t.Fatal(r.Err)
			}
		}
	}
	g, err := client.NewGroupConsumer(client.GroupConsumerConfig{
		ConsumerConfig: client.ConsumerConfig{Seeds: []string{c.Nodes[0].ClientAddr}, MaxWait: 200 * time.Millisecond,
			DialOptions: []grpc.DialOption{client.WithToken(a.tokens[auth.RoleConsumer])}},
		Group: "facturacion", Topics: []string{"pedidos"}, MemberID: "lector-1", ManualCommit: true})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	waitFor(t, "el lector tiene las dos particiones", func() bool {
		g.Poll(prodCtx(t))
		return len(g.Assignment()) == 2
	})
	commits := map[client.TopicPartition]int64{{Topic: "pedidos", Partition: 0}: 5, {Topic: "pedidos", Partition: 1}: 20}
	if err := g.CommitOffsets(prodCtx(t), commits); err != nil {
		t.Fatalf("CommitOffsets: %v", err)
	}

	describe := func(token string) (string, error) {
		var out bytes.Buffer
		cmd := exec.Command(cli, "group", "describe", "facturacion", "--addr", c.Nodes[1].RaftAddr, "--token", token)
		cmd.Stdout, cmd.Stderr = &out, &out
		err := cmd.Run()
		return out.String(), err
	}
	var out string
	waitFor(t, "group describe ve lo confirmado", func() bool {
		out, err = describe(a.tokens[auth.RoleAdmin])
		return err == nil && strings.Contains(out, "lector-1") && regexp.MustCompile(`pedidos\s+1\s+lector-1\s+20\s+20\s+0`).MatchString(out)
	})
	for _, want := range []string{
		`lector-1\s+\d+\s+pedidos\s+pedidos-0,pedidos-1\s+-`, // el miembro, sus particiones, nada que dejar
		`pedidos\s+0\s+lector-1\s+5\s+20\s+15`,               // confirmado 5, HW 20, retraso 15
		`pedidos\s+1\s+lector-1\s+20\s+20\s+0`,
		`respondió: n2`,
	} {
		if !regexp.MustCompile(want).MatchString(out) {
			t.Errorf("la salida no tiene %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "sin high watermark") {
		t.Errorf("con el token de admin faltó algún high watermark:\n%s", out)
	}
	if out, err := describe(a.tokens[auth.RoleConsumer]); err == nil || !strings.Contains(out, "PERMISSION_DENIED") {
		t.Errorf("con el token de consumidor: %v\n%s", err, out)
	}
}
