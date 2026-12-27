package main

import (
	"testing"
	"time"
)

// Con churn, cada intervalo sale exactamente un miembro, por turno, y nunca
// faltan dos a la vez.
func TestStay_ThreeMembers_OneLeavesPerInterval(t *testing.T) {
	const n, churn = 3, 5 * time.Second
	leaves := map[time.Duration][]int{}
	for i := range n {
		at := time.Duration(0)
		for turn := range 4 {
			at += stay(churn, i, n, turn)
			leaves[at] = append(leaves[at], i)
			at += churn // fuera
		}
	}
	for k := 1; k <= 9; k++ {
		if got := leaves[time.Duration(k)*churn]; len(got) != 1 || got[0] != (k-1)%n {
			t.Errorf("en el intervalo %d salen %v; se esperaba solo %d", k, got, (k-1)%n)
		}
	}
}

func TestValidate_ChurnWithOneConsumer_Rejected(t *testing.T) {
	w := Workload{Topic: "t", Partitions: 1, ReplicationFactor: 1, Acks: "all", Concurrency: 1, DurationS: 1,
		TimeoutMs: 1000, Consumers: 1, ChurnMs: 1000}
	if w.Validate() == nil {
		t.Fatal("se aceptó churn con un solo consumidor")
	}
	w.Consumers = 2
	if err := w.Validate(); err != nil {
		t.Fatal(err)
	}
	w.ConsumerCrashEveryS = 5
	if w.Validate() == nil {
		t.Fatal("se aceptó churn junto con caídas de un consumidor")
	}
}
