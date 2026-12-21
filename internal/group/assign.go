package group

import (
	"cmp"
	"slices"
	"strings"
)

// Partition identifica una partición de un tema.
type Partition struct {
	Topic string `json:"topic"`
	Index int32  `json:"partition"`
}

// compare ordena por tema y, dentro de él, por número de partición.
func compare(a, b Partition) int {
	return cmp.Or(strings.Compare(a.Topic, b.Topic), cmp.Compare(a.Index, b.Index))
}

// Counts devuelve el número de particiones de un tema; 0 si no existe.
type Counts func(topic string) int32

// Assign reparte las particiones de cada tema entre los miembros suscritos a
// él con la estrategia range: con los miembros ordenados por identificador,
// cada uno recibe un bloque contiguo y, si la división no es exacta, los
// primeros reciben una más.
//
// subscriptions da los temas de cada miembro. El resultado tiene una entrada,
// ordenada, por miembro. Es determinista: con los mismos datos, cualquier nodo
// calcula el mismo reparto.
func Assign(subscriptions map[string][]string, counts Counts) map[string][]Partition {
	out := make(map[string][]Partition, len(subscriptions))
	byTopic := map[string][]string{}
	for member, topics := range subscriptions {
		out[member] = nil
		for _, t := range topics {
			if !slices.Contains(byTopic[t], member) {
				byTopic[t] = append(byTopic[t], member)
			}
		}
	}
	for topic, members := range byTopic {
		slices.Sort(members)
		n := int32(len(members))
		size, extra := counts(topic)/n, counts(topic)%n
		next := int32(0)
		for i, member := range members {
			end := next + size
			if int32(i) < extra {
				end++
			}
			for ; next < end; next++ {
				out[member] = append(out[member], Partition{topic, next})
			}
		}
	}
	for _, parts := range out {
		slices.SortFunc(parts, compare)
	}
	return out
}
