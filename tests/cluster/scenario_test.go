package cluster

import (
	"strings"
	"testing"
)

func TestParseScenario_InvalidLines_NameTheLine(t *testing.T) {
	for _, tc := range []struct{ line, want string }{
		{"explode n1", "acción desconocida"},
		{"wait", "wait 10s"},
		{"wait diez", "invalid duration"},
		{"wait 0s", "no es positiva"},
		{"kill n6", `"n6"`},
		{"kill load", `"load"`}, // un cliente no es un proceso del clúster
		{"pause n1", "pause n3 5s"},
		{"partition n1,n2", "partition n1,n2 | n3,n4,n5"},
		{"partition n1,rest | rest", "rest solo puede"},
		{"cut n1 n2", "cut n1->n2"},
		{"cut n1->load", `"load"`}, // los nodos no llaman a los clientes
		{"delay n1->n2", "delay n1->n2 200ms"},
		{"name leader n1", "ya está en uso"},
		{"name old viejo", `"viejo"`},
		{"kill followers", `"followers"`}, // es un grupo, no un nodo
		{"heal n1", "heal"},
	} {
		t.Run(tc.line, func(t *testing.T) {
			_, err := ParseScenario("# comentario\n"+tc.line, 5, "load")
			if err == nil || !strings.Contains(err.Error(), "línea 2") || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %v; se esperaba la línea 2 y %q", err, tc.want)
			}
		})
	}
}
