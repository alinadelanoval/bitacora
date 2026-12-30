package main

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/pkg/client"
	"github.com/alinadelanoval/bitacora/tests/cluster"
)

func TestSplitKey_LineWithAndWithoutSeparator_KeyAndValue(t *testing.T) {
	for _, tc := range []struct{ line, key, separator, wantKey, wantValue string }{
		{"ana: hola", "", ":", "ana", "hola"},
		{"ana: a las 10:30", "", ":", "ana", "a las 10:30"},
		{"sin clave", "", ":", "", "sin clave"},
		{"sin clave", "todas", ":", "todas", "sin clave"},
		{"ana: hola", "", "", "", "ana: hola"},
	} {
		m := splitKey(tc.line, tc.key, tc.separator)
		if string(m.Key) != tc.wantKey || string(m.Value) != tc.wantValue {
			t.Errorf("%q: clave %q y valor %q; se esperaban %q y %q", tc.line, m.Key, m.Value, tc.wantKey, tc.wantValue)
		}
	}
}

// Con cinco nodos reales y el primero de --addr muerto: lo que publica produce
// lo muestra consume, con su clave, y el grupo retoma donde se quedó.
func TestProduceAndConsume_FirstNodeDown_MessagesArriveAndTheGroupResumes(t *testing.T) {
	bin, err := cluster.Build(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	c, err := cluster.Start(cluster.Config{Binary: bin, Clients: true,
		NewDir: func(string) (string, error) { return os.MkdirTemp(t.TempDir(), "") }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl, err := client.Dial(c.Nodes[1].ClientAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	for { // hasta que haya controlador y nodos registrados
		if _, err = cl.CreateTopic(ctx, "r", "pedidos", 1, 4); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("crear el tema: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	c.Kill(c.Nodes[0])
	addr := c.Nodes[0].ClientAddr + "," + c.Nodes[1].ClientAddr + "," + c.Nodes[2].ClientAddr

	produce := func(in string) string {
		t.Helper()
		var out, errs bytes.Buffer
		if code := runProduce(ctx, []string{"pedidos", "--key-separator", ":", "--addr", addr},
			strings.NewReader(in), &out, &errs); code != 0 {
			t.Fatalf("produce: código %d\n%s%s", code, &out, &errs)
		}
		return out.String()
	}
	consume := func(n string) string {
		t.Helper()
		var out, errs bytes.Buffer
		if code := runConsume(ctx, []string{"pedidos", "--group", "g", "--max", n, "--addr", addr}, &out, &errs); code != 0 {
			t.Fatalf("consume: código %d\n%s%s", code, &out, &errs)
		}
		return out.String()
	}
	if out := produce("ana: uno\n\ndos\n"); strings.Count(out, "confirmado en pedidos-0, offset") != 2 {
		t.Fatalf("produce escribió:\n%s", out)
	}
	if got, want := consume("2"), "pedidos-0, offset 0 | ana: uno\npedidos-0, offset 1 | dos\n"; got != want {
		t.Fatalf("consume escribió:\n%s\nse esperaba:\n%s", got, want)
	}
	produce("tres\n")
	if got, want := consume("1"), "pedidos-0, offset 2 | tres\n"; got != want {
		t.Fatalf("al volver, consume escribió:\n%s\nse esperaba:\n%s", got, want)
	}
}

func TestProduceAndConsume_MissingArguments_ReturnTwo(t *testing.T) {
	for _, args := range [][]string{{}, {"pedidos"}, {"pedidos", "--group", "g"}, {"pedidos", "--addr", "x", "sobra"}} {
		var out, errs bytes.Buffer
		if code := runConsume(t.Context(), args, &out, &errs); code != 2 || errs.Len() == 0 {
			t.Errorf("consume %v: código %d, %q", args, code, &errs)
		}
	}
	var out, errs bytes.Buffer
	if code := runProduce(t.Context(), []string{"pedidos"}, strings.NewReader("x\n"), &out, &errs); code != 2 {
		t.Errorf("produce sin --addr: código %d", code)
	}
}
