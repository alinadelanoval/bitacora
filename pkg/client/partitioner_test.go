package client

import (
	"fmt"
	"testing"
)

// Los vectores de la prueba de murmur2 de Kafka (UtilsTest.testMurmur2).
func TestMurmur2_KafkaVectors(t *testing.T) {
	cases := map[string]int32{
		"21":                         -973932308,
		"foobar":                     -790332482,
		"a-little-bit-long-string":   -985981536,
		"a-little-bit-longer-string": -1486304829,
		"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8": -58897971,
		"abc": 479470107,
	}
	for in, want := range cases {
		if got := murmur2([]byte(in)); got != want {
			t.Errorf("murmur2(%q) = %d; Kafka da %d", in, got, want)
		}
	}
}

func TestKeyPartition_AlwaysInRangeAndStable(t *testing.T) {
	counts := make([]int, 6)
	for i := range 6000 {
		key := []byte(fmt.Sprintf("cliente-%d", i))
		p := keyPartition(key, 6)
		if p < 0 || p >= 6 {
			t.Fatalf("partición %d fuera de [0, 6)", p)
		}
		if again := keyPartition(key, 6); again != p {
			t.Fatalf("la misma clave dio %d y %d", p, again)
		}
		counts[p]++
	}
	// Reparto razonable: ninguna partición con menos de la mitad de lo justo.
	for p, n := range counts {
		if n < 500 {
			t.Errorf("partición %d recibió %d de 6000 claves: %v", p, n, counts)
		}
	}
}

func TestSticky_SamePartitionUntilItsBatchCloses(t *testing.T) {
	s := newSticky()
	first := s.partition("pedidos", 4)
	for range 50 {
		if p := s.partition("pedidos", 4); p != first {
			t.Fatalf("cambió de partición sin cerrar el lote: %d → %d", first, p)
		}
	}
	s.batchClosed("pedidos", (first+1)%4, 4) // otra partición: no cambia nada
	if p := s.partition("pedidos", 4); p != first {
		t.Fatalf("el cierre de otra partición movió la elegida: %d → %d", first, p)
	}
	seen := map[int32]bool{first: true}
	for range 200 {
		cur := s.partition("pedidos", 4)
		s.batchClosed("pedidos", cur, 4)
		next := s.partition("pedidos", 4)
		if next == cur {
			t.Fatalf("tras cerrar el lote de %d se eligió otra vez %d", cur, next)
		}
		seen[next] = true
	}
	if len(seen) != 4 {
		t.Fatalf("a la larga solo usó las particiones %v", seen)
	}
	// Con una sola partición no hay otra que elegir.
	s.batchClosed("uno", s.partition("uno", 1), 1)
	if p := s.partition("uno", 1); p != 0 {
		t.Fatalf("con una partición eligió %d", p)
	}
}
