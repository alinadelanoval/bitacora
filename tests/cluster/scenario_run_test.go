package cluster

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// fakeCluster arranca nodos cuyo proceso solo duerme: basta para comprobar qué
// señales y qué cortes provoca un escenario.
func fakeCluster(t *testing.T) *Cluster {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "node")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexec sleep 300\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	c, err := Start(Config{Binary: bin, Clients: true, Network: true,
		NewDir: func(string) (string, error) { return t.TempDir(), nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if _, err := c.Net.Proxies("load"); err != nil {
		t.Fatal(err)
	}
	return c
}

// runScenario ejecuta text y devuelve lo anotado.
func runScenario(t *testing.T, c *Cluster, resolve Resolver, text string) ([]Fault, error) {
	t.Helper()
	s, err := ParseScenario(text, len(c.Nodes), "load")
	if err != nil {
		t.Fatal(err)
	}
	var out []Fault
	err = s.Run(t.Context(), c, resolve, func(f Fault) { out = append(out, f) })
	return out, err
}

// cuts devuelve los pares cortados, como «n1->n2».
func cuts(c *Cluster) (out []string) {
	c.Net.each(func(l *Link) {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.cut {
			out = append(out, l.From+"->"+l.To)
		}
	})
	slices.Sort(out)
	return out
}

func TestScenarioRun_NamedLeader_StaysTheSameNodeAfterElection(t *testing.T) {
	c := fakeCluster(t)
	leaders := []string{"n2", "n3"} // la segunda vez que se pregunta, hay otra
	got, err := runScenario(t, c, func(context.Context, string) (string, error) {
		id := leaders[0]
		leaders = leaders[1:]
		return id, nil
	}, "name old leader\nkill old\nkill leader\nrestart old")
	if err != nil {
		t.Fatal(err)
	}
	if !c.Node("n2").Running() || c.Node("n3").Running() {
		t.Fatal("se esperaba n2 reiniciado y n3 muerto")
	}
	if len(got) != 4 || got[1].Nodes["old"] != "n2" || got[2].Nodes["leader"] != "n3" || got[3].Nodes["old"] != "n2" {
		t.Fatalf("anotado %+v", got)
	}
}

func TestScenarioRun_PartitionWithRest_CutsOnlyBetweenGroups(t *testing.T) {
	c := fakeCluster(t)
	_, err := runScenario(t, c, func(context.Context, string) (string, error) { return "n4", nil },
		"partition leader,n1 | rest")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"n1->n2", "n1->n3", "n1->n5", "n2->n1", "n2->n4", "n3->n1", "n3->n4",
		"n4->n2", "n4->n3", "n4->n5", "n5->n1", "n5->n4"}
	if got := cuts(c); !slices.Equal(got, want) {
		t.Fatalf("cortados %v; se esperaba %v", got, want)
	}
}

// Una partición parcial: la líder no llega a sus seguidoras, pero sí a los
// demás nodos, entre ellos el controlador.
func TestScenarioRun_LeaderWithoutFollowers_KeepsTheOtherLinks(t *testing.T) {
	c := fakeCluster(t)
	_, err := runScenario(t, c, func(_ context.Context, role string) (string, error) {
		return map[string]string{RoleLeader: "n1", RoleFollowers: "n3,n4"}[role], nil
	}, "partition leader | followers")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := cuts(c), []string{"n1->n3", "n1->n4", "n3->n1", "n4->n1"}; !slices.Equal(got, want) {
		t.Fatalf("cortados %v; se esperaba %v", got, want)
	}
}

func TestScenarioRun_IsolatedClient_KeepsTheClusterConnected(t *testing.T) {
	c := fakeCluster(t)
	if _, err := runScenario(t, c, nil, "partition load | rest"); err != nil {
		t.Fatal(err)
	}
	want := []string{"load->n1", "load->n2", "load->n3", "load->n4", "load->n5"}
	if got := cuts(c); !slices.Equal(got, want) {
		t.Fatalf("cortados %v; se esperaba %v", got, want)
	}
	if _, err := runScenario(t, c, nil, "cut n1->n2\nheal"); err != nil {
		t.Fatal(err)
	}
	if got := cuts(c); len(got) != 0 {
		t.Fatalf("siguen cortados %v después de heal", got)
	}
}

func TestScenarioRun_StepFails_RecordsItAndStops(t *testing.T) {
	c := fakeCluster(t)
	for _, tc := range []struct {
		text    string
		resolve Resolver
		want    string
	}{
		{"kill n1\nkill n1\nheal", nil, "n1 no está en marcha"},
		{"heal\ncut leader->n2\nheal", func(context.Context, string) (string, error) {
			return "", errors.New("sin líder")
		}, "sin líder"},
		{"heal\npartition n2,leader | n2\nheal", func(context.Context, string) (string, error) {
			return "n3", nil
		}, "n2 está en los dos grupos"},
	} {
		got, err := runScenario(t, c, tc.resolve, tc.text)
		if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "línea 2") {
			t.Errorf("%q: error %v; se esperaba %q en la línea 2", tc.text, err, tc.want)
		}
		if len(got) != 2 || got[0].Error != "" || got[1].Error == "" || got[1].TS == "" {
			t.Errorf("%q: anotado %+v", tc.text, got)
		}
	}
}

// La hora anotada es la del fallo, no la del final del paso: con ella se mide
// cuánto tarda el sistema en reaccionar.
func TestScenarioRun_Pause_RecordsWhenItBegins(t *testing.T) {
	c := fakeCluster(t)
	start := time.Now()
	got, err := runScenario(t, c, nil, "pause n1 300ms\nwait 1ms")
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < 300*time.Millisecond {
		t.Fatalf("la pausa duró %v", took)
	}
	if got[1].Ms-got[0].Ms < 300 {
		t.Fatalf("pausa anotada en %d ms y el paso siguiente en %d ms", got[0].Ms, got[1].Ms)
	}
}
