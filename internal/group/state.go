// Package group contiene las reglas de los grupos de consumidores: quién
// pertenece a un grupo, qué particiones le tocan a cada miembro y cómo pasan
// de uno a otro sin que dos las tengan a la vez.
//
// Son funciones puras sobre un State. El paquete no guarda nada, no mira el
// reloj y no usa la red: quien lo llama decide cuándo caduca un miembro y dónde
// se guarda el estado que resulta.
package group

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// ErrUnknownMember indica que el miembro no pertenece al grupo: nunca entró,
// salió o lo expulsaron. Debe volver a entrar.
var ErrUnknownMember = errors.New("group: el miembro no pertenece al grupo")

// ErrStaleEpoch indica que la petición lleva una época que no es la vigente del
// miembro, o que nombra una partición que no tiene.
var ErrStaleEpoch = errors.New("group: época del miembro obsoleta o partición de otro")

// Member es un miembro de un grupo.
type Member struct {
	ID     string   `json:"id"`
	Topics []string `json:"topics"` // temas a los que está suscrito
	// Epoch es la época del grupo a la que ha llegado este miembro. Se queda
	// atrás mientras le quedan particiones por dejar.
	Epoch int32 `json:"epoch"`
	// Current son las particiones que tiene, incluidas las que está dejando.
	Current []Partition `json:"current,omitempty"`
	// Revoking es la parte de Current que debe dejar.
	Revoking []Partition `json:"revoking,omitempty"`
}

// State es la membresía de un grupo. Sus métodos no lo modifican: devuelven
// otro. El valor cero es un grupo en el que nadie ha entrado todavía.
type State struct {
	Epoch   int32    `json:"epoch"`             // sube con cada cambio de miembros o de suscripciones
	Members []Member `json:"members,omitempty"` // ordenados por ID
}

// Clone devuelve una copia que no comparte memoria con s.
func (s State) Clone() State {
	s.Members = slices.Clone(s.Members)
	for i, m := range s.Members {
		s.Members[i].Topics = slices.Clone(m.Topics)
		s.Members[i].Current = slices.Clone(m.Current)
		s.Members[i].Revoking = slices.Clone(m.Revoking)
	}
	return s
}

// Equal indica si s y o son el mismo estado.
func (s State) Equal(o State) bool {
	return s.Epoch == o.Epoch && slices.EqualFunc(s.Members, o.Members, func(a, b Member) bool {
		return a.ID == b.ID && a.Epoch == b.Epoch && slices.Equal(a.Topics, b.Topics) &&
			slices.Equal(a.Current, b.Current) && slices.Equal(a.Revoking, b.Revoking)
	})
}

// Member devuelve el miembro id e indica si pertenece al grupo.
func (s State) Member(id string) (Member, bool) {
	if i, ok := s.index(id); ok {
		return s.Members[i], true
	}
	return Member{}, false
}

func (s State) index(id string) (int, bool) {
	return slices.BinarySearchFunc(s.Members, id, func(m Member, id string) int { return strings.Compare(m.ID, id) })
}

// Enter añade el miembro id, suscrito a topics. Si ya pertenecía al grupo, es
// que vuelve sin particiones, porque se reinició o perdió la respuesta: se
// olvida lo que tenía y no se crea un segundo miembro.
func (s State) Enter(id string, topics []string, counts Counts) State {
	s = s.Clone()
	i, ok := s.index(id)
	if !ok {
		s.Members = slices.Insert(s.Members, i, Member{ID: id})
	}
	m := &s.Members[i]
	m.Current, m.Revoking = nil, nil
	if !ok || !slices.Equal(m.Topics, topics) {
		m.Topics = slices.Clone(topics)
		s.Epoch++
	}
	s.reconcile(m, counts)
	return s
}

// Beat atiende un latido del miembro id: anota las particiones que ha dejado y
// le da las que ya puede tener. owned son todas las que dice tener; topics,
// su suscripción nueva, o vacío si no cambia.
//
// Devuelve ErrUnknownMember o ErrStaleEpoch si el miembro o su época no son
// los vigentes.
func (s State) Beat(id string, epoch int32, topics []string, owned []Partition, counts Counts) (State, error) {
	if err := s.check(id, epoch); err != nil {
		return s, err
	}
	s = s.Clone()
	i, _ := s.index(id)
	m := &s.Members[i]
	if len(topics) > 0 && !slices.Equal(m.Topics, topics) {
		m.Topics = slices.Clone(topics)
		s.Epoch++
	}
	// Está libre lo que debía dejar y ya no dice tener. Dejar de nombrar una
	// partición que no se le ha pedido no la libera.
	released := func(p Partition) bool { return slices.Contains(m.Revoking, p) && !slices.Contains(owned, p) }
	m.Current = slices.DeleteFunc(m.Current, released)
	s.reconcile(m, counts)
	return s, nil
}

// Remove quita del grupo a los miembros ids que estén en él; sus particiones
// quedan libres para los demás.
func (s State) Remove(ids ...string) State {
	n := len(s.Members)
	s = s.Clone()
	s.Members = slices.DeleteFunc(s.Members, func(m Member) bool { return slices.Contains(ids, m.ID) })
	if len(s.Members) != n {
		s.Epoch++
	}
	return s
}

// CheckCommit indica si el miembro id puede confirmar su progreso en parts:
// pertenece al grupo, epoch es su época y las tiene todas, aunque las esté
// dejando. Si no, devuelve ErrUnknownMember o ErrStaleEpoch.
func (s State) CheckCommit(id string, epoch int32, parts []Partition) error {
	if err := s.check(id, epoch); err != nil {
		return err
	}
	m, _ := s.Member(id)
	for _, p := range parts {
		if !slices.Contains(m.Current, p) {
			return fmt.Errorf("%w: %s no tiene %s-%d", ErrStaleEpoch, id, p.Topic, p.Index)
		}
	}
	return nil
}

func (s State) check(id string, epoch int32) error {
	m, ok := s.Member(id)
	switch {
	case !ok:
		return fmt.Errorf("%w: %s", ErrUnknownMember, id)
	case m.Epoch != epoch:
		return fmt.Errorf("%w: %s está en la época %d, la petición trae %d", ErrStaleEpoch, id, m.Epoch, epoch)
	}
	return nil
}

// Exclusive indica si ninguna partición está en Current de dos miembros. Todo
// State obtenido con los métodos de este paquete lo cumple.
func (s State) Exclusive() bool {
	seen := map[Partition]bool{}
	for _, m := range s.Members {
		for _, p := range m.Current {
			if seen[p] {
				return false
			}
			seen[p] = true
		}
	}
	return true
}

// Assignment devuelve las particiones que el miembro id puede usar y las que le
// tocan pero otro miembro todavía no ha dejado.
func (s State) Assignment(id string, counts Counts) (usable, pending []Partition) {
	m, _ := s.Member(id)
	for _, p := range m.Current {
		if !slices.Contains(m.Revoking, p) {
			usable = append(usable, p)
		}
	}
	for _, p := range s.target(id, counts) {
		if !slices.Contains(usable, p) {
			pending = append(pending, p)
		}
	}
	return usable, pending
}

func (s State) target(id string, counts Counts) []Partition {
	subscriptions := make(map[string][]string, len(s.Members))
	for _, m := range s.Members {
		subscriptions[m.ID] = m.Topics
	}
	return Assign(subscriptions, counts)[id]
}

// reconcile acerca m, que es un elemento de s.Members, a lo que le toca, sin
// quitarle nada a otro miembro. Primero tiene que dejar lo que le sobra; solo
// entonces llega a la época del grupo y recibe lo que está libre.
func (s State) reconcile(m *Member, counts Counts) {
	target := s.target(m.ID, counts)
	m.Revoking = nil
	for _, p := range m.Current {
		if !slices.Contains(target, p) {
			m.Revoking = append(m.Revoking, p)
		}
	}
	if len(m.Revoking) > 0 {
		return
	}
	m.Epoch = s.Epoch
	for _, p := range target {
		owned := slices.ContainsFunc(s.Members, func(o Member) bool { return slices.Contains(o.Current, p) })
		if !owned {
			m.Current = append(m.Current, p)
		}
	}
	slices.SortFunc(m.Current, compare)
}
