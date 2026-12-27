package group

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
)

// Los casos son los mismos que comprueba el prototipo, de modo que las dos
// implementaciones reparten igual.
func TestAssign_SharedCases_MatchTheExpectedRange(t *testing.T) {
	b, err := os.ReadFile("testdata/range_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name          string
		Subscriptions map[string][]string
		Partitions    map[string]int32
		Expected      map[string][][2]any
	}
	if err := json.Unmarshal(b, &cases); err != nil || len(cases) == 0 {
		t.Fatalf("%d casos, %v", len(cases), err)
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			got := Assign(tc.Subscriptions, func(topic string) int32 { return tc.Partitions[topic] })
			want := map[string][]Partition{}
			for member, parts := range tc.Expected {
				want[member] = nil
				for _, p := range parts {
					want[member] = append(want[member], Partition{fmt.Sprint(p[0]), int32(p[1].(float64))})
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("Assign = %v; se esperaba %v", got, want)
			}
		})
	}
}

func TestAssign_RepeatedTopic_CountsTheMemberOnce(t *testing.T) {
	got := Assign(map[string][]string{"c1": {"t", "t"}, "c2": {"t"}}, func(string) int32 { return 2 })
	if len(got["c1"]) != 1 || len(got["c2"]) != 1 {
		t.Fatalf("Assign = %v; se esperaba una partición por miembro", got)
	}
}
