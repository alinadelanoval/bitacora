package metadata

import (
	"fmt"
	"maps"

	"github.com/alinadelanoval/bitacora/internal/group"
)

// groupChange da al grupo de c su membresía nueva si c se decidió sobre su
// revisión actual. Los offsets confirmados no cambian.
func groupChange(cur *Image, index uint64, c GroupChange) (*Image, error) {
	g, err := groupAt(cur, c.Group, c.Revision)
	if err != nil {
		return cur.at(index), err
	}
	if !c.State.Exclusive() {
		return cur.at(index), fmt.Errorf("%w: %s: una partición con dos miembros", ErrInvalidGroup, c.Group)
	}
	g.State, g.Revision = c.State.Clone(), index
	return cur.withGroup(index, g), nil
}

// setOffsets guarda offsets en el grupo id si revision es su revisión actual.
// Con reset, la posición puede retroceder y el grupo debe estar vacío; sin él,
// se conserva el mayor offset de cada partición. La revisión no cambia: es la
// de la membresía.
func setOffsets(cur *Image, index uint64, id string, revision uint64, offsets []PartitionOffset, reset bool) (*Image, error) {
	g, err := groupAt(cur, id, revision)
	if err != nil {
		return cur.at(index), err
	}
	if reset && len(g.State.Members) > 0 {
		return cur.at(index), fmt.Errorf("%w: %s tiene %d miembros", ErrInvalidGroup, id, len(g.State.Members))
	}
	next := maps.Clone(g.Offsets)
	if next == nil {
		next = make(map[group.Partition]int64)
	}
	for _, o := range offsets {
		if o.Next < 0 {
			return cur.at(index), fmt.Errorf("%w: %s: offset %d", ErrInvalidGroup, id, o.Next)
		}
		if old, ok := next[o.Partition]; !ok || reset || o.Next > old {
			next[o.Partition] = o.Next
		}
	}
	g.Offsets = next
	return cur.withGroup(index, g), nil
}

// groupAt devuelve la fila del grupo id si su revisión es revision. La fila
// comparte memoria con cur.
func groupAt(cur *Image, id string, revision uint64) (Group, error) {
	if id == "" {
		return Group{}, fmt.Errorf("%w: sin identificador", ErrInvalidGroup)
	}
	g, ok := cur.groups[id]
	if !ok {
		g = Group{ID: id}
	}
	if g.Revision != revision {
		return Group{}, fmt.Errorf("%w: %s está en la revisión %d, el comando trae %d", ErrStaleGroup, id, g.Revision, revision)
	}
	return g, nil
}
