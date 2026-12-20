package assign

import (
	"errors"
	"reflect"
	"testing"
)

var five = []string{"n1", "n2", "n3", "n4", "n5"}

func TestReplicas_FiveNodesSixPartitionsRF3_FollowsTheRing(t *testing.T) {
	got, err := Replicas(five, 0, 6, 3)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{
		{"n1", "n2", "n3"},
		{"n2", "n3", "n4"},
		{"n3", "n4", "n5"},
		{"n4", "n5", "n1"},
		{"n5", "n1", "n2"},
		{"n1", "n2", "n3"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Replicas = %v; quiero %v", got, want)
	}
}

func TestReplicas_Start_ShiftsTheRing(t *testing.T) {
	got, err := Replicas(five, 7, 2, 2) // 7 mod 5 = 2: empieza en n3
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{{"n3", "n4"}, {"n4", "n5"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Replicas = %v; quiero %v", got, want)
	}
}

// Cada nodo lidera como mucho una partición más que cualquier otro, y ningún
// nodo aparece dos veces en las réplicas de una partición.
func TestReplicas_AnySize_LeadersBalancedAndReplicasDistinct(t *testing.T) {
	for n := 1; n <= len(five); n++ {
		for rf := 1; rf <= n; rf++ {
			for partitions := 1; partitions <= 12; partitions++ {
				for start := range n {
					got, err := Replicas(five[:n], start, partitions, rf)
					if err != nil {
						t.Fatalf("n=%d rf=%d p=%d: %v", n, rf, partitions, err)
					}
					leaders := map[string]int{}
					for p, replicas := range got {
						leaders[replicas[0]]++
						seen := map[string]bool{}
						for _, r := range replicas {
							if seen[r] {
								t.Fatalf("n=%d rf=%d partición %d repite %s: %v", n, rf, p, r, replicas)
							}
							seen[r] = true
						}
					}
					lo, hi := partitions, 0
					for _, node := range five[:n] {
						lo, hi = min(lo, leaders[node]), max(hi, leaders[node])
					}
					if hi-lo > 1 {
						t.Errorf("n=%d rf=%d p=%d start=%d: líderes %v", n, rf, partitions, start, leaders)
					}
				}
			}
		}
	}
}

func TestReplicas_InvalidArguments_ReturnErrors(t *testing.T) {
	cases := []struct {
		name           string
		nodes          []string
		partitions, rf int
		want           error
	}{
		{"factor mayor que los nodos", five, 1, 6, ErrInvalidReplicationFactor},
		{"factor cero", five, 1, 0, ErrInvalidReplicationFactor},
		{"sin nodos", nil, 1, 1, ErrInvalidReplicationFactor},
		{"sin particiones", five, 0, 1, ErrInvalidPartitions},
	}
	for _, c := range cases {
		if _, err := Replicas(c.nodes, 0, c.partitions, c.rf); !errors.Is(err, c.want) {
			t.Errorf("%s: error = %v; quiero %v", c.name, err, c.want)
		}
	}
}

func TestReplicas_Result_DoesNotShareMemoryWithNodes(t *testing.T) {
	nodes := []string{"n1", "n2"}
	got, _ := Replicas(nodes, 0, 1, 2)
	got[0][0] = "x"
	if nodes[0] != "n1" {
		t.Errorf("modificar el resultado cambió nodes: %v", nodes)
	}
}
