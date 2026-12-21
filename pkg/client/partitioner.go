package client

import (
	"math/rand/v2"
	"sync"
)

// murmur2 es el hash MurmurHash2 de 32 bits con la semilla de Kafka
// (0x9747b28c), byte a byte igual que su particionador por defecto. Usar el
// mismo hash permite comparar el reparto de claves con el de Kafka; no da
// ninguna compatibilidad de red.
func murmur2(data []byte) int32 {
	const (
		seed = 0x9747b28c
		m    = 0x5bd1e995
		r    = 24
	)
	n := len(data)
	h := uint32(seed) ^ uint32(n)
	for i := 0; i+4 <= n; i += 4 {
		k := uint32(data[i]) | uint32(data[i+1])<<8 | uint32(data[i+2])<<16 | uint32(data[i+3])<<24
		k *= m
		k ^= k >> r
		k *= m
		h *= m
		h ^= k
	}
	tail := n &^ 3
	switch n % 4 {
	case 3:
		h ^= uint32(data[tail+2]) << 16
		fallthrough
	case 2:
		h ^= uint32(data[tail+1]) << 8
		fallthrough
	case 1:
		h ^= uint32(data[tail])
		h *= m
	}
	h ^= h >> 13
	h *= m
	h ^= h >> 15
	return int32(h)
}

// keyPartition es la partición de una clave entre n: murmur2(clave) mod n,
// con el bit de signo quitado como hace Kafka (no el valor absoluto, que
// fallaría con el mínimo de int32).
func keyPartition(key []byte, n int) int32 {
	return int32((murmur2(key) & 0x7fffffff) % int32(n))
}

// sticky reparte los mensajes sin clave: todos los de un tema van a la misma
// partición hasta que su lote se cierra, y entonces se elige otra al azar.
// Así los mensajes sin clave forman lotes grandes en vez de un lote pequeño
// por partición, y a la larga se reparten entre todas.
type sticky struct {
	mu      sync.Mutex
	current map[string]int32 // tema → partición elegida
	rand    func(n int) int  // rand.IntN; las pruebas lo fijan
}

func newSticky() *sticky {
	return &sticky{current: map[string]int32{}, rand: rand.IntN}
}

// partition devuelve la partición elegida para el tema, entre n.
func (s *sticky) partition(topic string, n int) int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.current[topic]
	if !ok || int(p) >= n {
		p = int32(s.rand(n))
		s.current[topic] = p
	}
	return p
}

// batchClosed avisa de que se cerró el lote de la partición p del tema: si
// era la elegida, se elige otra distinta (si hay más de una).
func (s *sticky) batchClosed(topic string, p int32, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.current[topic]; !ok || cur != p || n <= 1 {
		return
	}
	next := int32(s.rand(n - 1))
	if next >= p {
		next++
	}
	s.current[topic] = next
}
