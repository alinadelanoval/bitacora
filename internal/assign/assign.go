// Package assign decide en qué nodos vive cada réplica de las particiones de
// un tema nuevo.
//
// El reparto es un anillo determinista: con los nodos ordenados, la
// partición p del tema recibe los nodos que siguen al start+p, uno por
// réplica. La primera réplica de cada partición es su líder preferida, así
// que las líderes de particiones consecutivas caen en nodos consecutivos y
// cada nodo lidera como mucho una partición más que cualquier otro.
package assign

import (
	"errors"
	"fmt"
)

// ErrInvalidReplicationFactor indica que el factor de replicación no es
// positivo o supera el número de nodos disponibles: dos réplicas de la misma
// partición no pueden vivir en el mismo nodo.
var ErrInvalidReplicationFactor = errors.New("assign: factor de replicación no válido")

// ErrInvalidPartitions indica que el número de particiones no es positivo.
var ErrInvalidPartitions = errors.New("assign: número de particiones no válido")

// Replicas devuelve las réplicas de cada partición de un tema con partitions
// particiones y factor de replicación rf, repartidas en anillo sobre nodes.
// El elemento p del resultado son las réplicas de la partición p:
//
//	nodes[(start+p+i) % len(nodes)], para i = 0 … rf-1
//
// nodes debe estar ordenado y sin repetidos; el resultado no comparte
// memoria con él. start desplaza el anillo: quien llama lo elige para que
// las líderes de temas distintos no empiecen siempre en el mismo nodo. Un
// start negativo se trata como 0.
//
// Devuelve ErrInvalidPartitions si partitions < 1 y
// ErrInvalidReplicationFactor si rf < 1 o rf > len(nodes).
func Replicas(nodes []string, start, partitions, rf int) ([][]string, error) {
	if partitions < 1 {
		return nil, fmt.Errorf("%w: %d", ErrInvalidPartitions, partitions)
	}
	n := len(nodes)
	if rf < 1 || rf > n {
		return nil, fmt.Errorf("%w: %d con %d nodos", ErrInvalidReplicationFactor, rf, n)
	}
	start = max(start, 0) % n
	out := make([][]string, partitions)
	for p := range partitions {
		replicas := make([]string, rf)
		for i := range rf {
			replicas[i] = nodes[(start+p+i)%n]
		}
		out[p] = replicas
	}
	return out, nil
}
