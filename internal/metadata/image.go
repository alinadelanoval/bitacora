package metadata

import (
	"maps"
	"slices"
	"strings"

	"github.com/alinadelanoval/bitacora/internal/group"
)

// Broker es la fila de un nodo en la imagen.
type Broker struct {
	Node        string // identificador estable del nodo
	Addr        string // dirección donde atiende a los clientes
	Incarnation string // identificador del proceso registrado
	Epoch       uint64 // índice del log del registro de esa encarnación
	Fenced      bool   // si está cercado: no recibe trabajo nuevo
}

// Partition es el estado de una partición de un tema en la imagen.
type Partition struct {
	Index          int32    // número de la partición dentro del tema
	Replicas       []string // nodos con una copia; el primero es el líder preferido
	ISR            []string // réplicas sincronizadas con el líder
	Leader         string   // nodo líder de la partición; vacío si no tiene
	LeaderEpoch    int32    // crece cada vez que cambia el líder
	PartitionEpoch int32    // crece con cualquier cambio de la partición
}

// Topic es la fila de un tema en la imagen.
type Topic struct {
	Name       string
	RequestID  string // identificador de la petición que lo creó
	Created    uint64 // índice del log del comando que lo creó
	Partitions []Partition
}

// clone devuelve una copia de t que no comparte memoria con él.
func (t Topic) clone() Topic {
	t.Partitions = slices.Clone(t.Partitions)
	for i, p := range t.Partitions {
		t.Partitions[i].Replicas = slices.Clone(p.Replicas)
		t.Partitions[i].ISR = slices.Clone(p.ISR)
	}
	return t
}

// Group es la fila de un grupo de consumidores en la imagen.
type Group struct {
	ID       string
	Revision uint64 // índice del log del último cambio de membresía; 0 si no ha tenido
	State    group.State
	Offsets  map[group.Partition]int64 // siguiente offset a leer; no están las que no se han confirmado
}

// clone devuelve una copia de g que no comparte memoria con él.
func (g Group) clone() Group {
	g.State, g.Offsets = g.State.Clone(), maps.Clone(g.Offsets)
	return g
}

// Image es el estado de los metadatos tras aplicar el log hasta Index. Una
// imagen no cambia nunca: cada comando aplicado produce otra, así que se
// puede leer desde cualquier goroutine sin candados. El valor cero es la
// imagen vacía.
type Image struct {
	index   uint64
	brokers map[string]Broker
	topics  map[string]Topic
	groups  map[string]Group

	nextProducer int64             // siguiente identificador de productor
	producers    []producerRequest // las últimas peticiones, de la más antigua a la más reciente
}

// Index devuelve el índice del log del último comando aplicado en la imagen;
// 0 si no se ha aplicado ninguno.
func (img *Image) Index() uint64 { return img.index }

// Broker devuelve la fila del nodo node e indica si está registrado.
func (img *Image) Broker(node string) (Broker, bool) {
	b, ok := img.brokers[node]
	return b, ok
}

// Brokers devuelve las filas de todos los nodos registrados, ordenadas por
// identificador. El slice es una copia: modificarlo no cambia la imagen.
func (img *Image) Brokers() []Broker {
	out := slices.Collect(maps.Values(img.brokers))
	slices.SortFunc(out, func(a, b Broker) int { return strings.Compare(a.Node, b.Node) })
	return out
}

// Topic devuelve la fila del tema name e indica si existe. La fila es una
// copia: modificarla no cambia la imagen.
func (img *Image) Topic(name string) (Topic, bool) {
	t, ok := img.topics[name]
	if !ok {
		return Topic{}, false
	}
	return t.clone(), true
}

// Topics devuelve las filas de todos los temas, ordenadas por nombre. Son
// copias: modificarlas no cambia la imagen.
func (img *Image) Topics() []Topic {
	out := make([]Topic, 0, len(img.topics))
	for _, t := range img.topics {
		out = append(out, t.clone())
	}
	slices.SortFunc(out, func(a, b Topic) int { return strings.Compare(a.Name, b.Name) })
	return out
}

// Group devuelve la fila del grupo id. Si no existe, devuelve la de un grupo
// vacío. Es una copia: modificarla no cambia la imagen.
func (img *Image) Group(id string) Group {
	g, ok := img.groups[id]
	if !ok {
		return Group{ID: id}
	}
	return g.clone()
}

// GroupIDs devuelve los identificadores de todos los grupos, ordenados.
func (img *Image) GroupIDs() []string { return slices.Sorted(maps.Keys(img.groups)) }

// PartitionCount devuelve el número total de particiones de todos los temas.
func (img *Image) PartitionCount() int {
	n := 0
	for _, t := range img.topics {
		n += len(t.Partitions)
	}
	return n
}

// withBroker devuelve una imagen igual a img en el índice index, con la fila
// b en lugar de la que hubiera para b.Node. img no se modifica.
func (img *Image) withBroker(index uint64, b Broker) *Image {
	next := img.at(index)
	next.brokers = with(img.brokers, b.Node, b)
	return next
}

// withTopic devuelve una imagen igual a img en el índice index, con la fila
// t añadida o sustituida. img no se modifica.
func (img *Image) withTopic(index uint64, t Topic) *Image {
	next := img.at(index)
	next.topics = with(img.topics, t.Name, t)
	return next
}

// withGroup devuelve una imagen igual a img en el índice index, con la fila
// g añadida o sustituida. img no se modifica.
func (img *Image) withGroup(index uint64, g Group) *Image {
	next := img.at(index)
	next.groups = with(img.groups, g.ID, g)
	return next
}

// with devuelve una copia de m, que puede ser nil, con v en la clave k.
func with[V any](m map[string]V, k string, v V) map[string]V {
	out := maps.Clone(m)
	if out == nil {
		out = make(map[string]V)
	}
	out[k] = v
	return out
}

// at devuelve una imagen igual a img en el índice index. Las filas se
// comparten: ninguna imagen modifica sus mapas después de crearse.
func (img *Image) at(index uint64) *Image {
	next := *img
	next.index = index
	return &next
}
