package metadata

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/alinadelanoval/bitacora/internal/raft"
)

// ErrUnknownBroker indica que un comando se refiere a un nodo que no está
// registrado. El comando no cambia la imagen.
var ErrUnknownBroker = errors.New("metadata: nodo no registrado")

// ErrStaleEpoch indica que un comando lleva un epoch que no es el actual del
// nodo: viene de una encarnación anterior. El comando no cambia la imagen.
var ErrStaleEpoch = errors.New("metadata: epoch obsoleto")

// ErrTopicExists indica que ya existe un tema con ese nombre, creado por
// otra petición. El comando no cambia la imagen.
var ErrTopicExists = errors.New("metadata: el tema ya existe")

// ErrInvalidAssignment indica que un CreateTopic no trae particiones, trae
// una sin réplicas, repite un nodo en una partición o usa un nodo no
// registrado. El comando no cambia la imagen.
var ErrInvalidAssignment = errors.New("metadata: asignación de réplicas no válida")

// ErrUnknownPartition indica que un LeaderChange nombra un tema o una
// partición que no existen. El comando no cambia la imagen.
var ErrUnknownPartition = errors.New("metadata: tema o partición desconocidos")

// ErrStaleLeaderEpoch indica que un LeaderChange se decidió sobre un epoch de
// líder que ya no es el actual: otro cambio se aplicó antes. El comando no
// cambia la imagen.
var ErrStaleLeaderEpoch = errors.New("metadata: epoch de líder obsoleto")

// ErrStalePartitionEpoch indica que un ISRChange se decidió sobre un epoch de
// partición que ya no es el actual. El comando no cambia la imagen.
var ErrStalePartitionEpoch = errors.New("metadata: epoch de partición obsoleto")

// ErrInvalidLeader indica que un LeaderChange trae un líder que no está en
// su ISR, o un ISR vacío, repetido o con réplicas que no estaban en el ISR
// actual. El comando no cambia la imagen.
var ErrInvalidLeader = errors.New("metadata: líder o ISR no válidos")

// ErrInvalidISR indica que un ISRChange trae un ISR sin el líder, repetido,
// con nodos que no son réplicas o que añade un nodo cercado. El comando no
// cambia la imagen.
var ErrInvalidISR = errors.New("metadata: ISR no válido")

// ErrStaleGroup indica que un comando de grupo se decidió sobre una revisión del
// grupo que ya no es la actual. El comando no cambia la imagen.
var ErrStaleGroup = errors.New("metadata: revisión del grupo obsoleta")

// ErrInvalidGroup indica que un comando de grupo no trae identificador, da una
// partición a dos miembros, trae un offset negativo o fija la posición de un
// grupo que tiene miembros. El comando no cambia la imagen.
var ErrInvalidGroup = errors.New("metadata: cambio de grupo no válido")

// ErrNoRequestID indica que una reserva de identificador no dice de qué petición
// es. El comando no cambia la imagen.
var ErrNoRequestID = errors.New("metadata: petición sin identificador")

// FSM es la máquina de estados de metadatos: aplica los comandos del log en
// orden y publica una imagen nueva tras cada uno.
//
// Apply la llama un solo aplicador, el de raft.Node. Current y Watch son
// seguras desde cualquier goroutine.
type FSM struct {
	img atomic.Pointer[Image]

	mu       sync.Mutex
	watchers map[chan struct{}]struct{} // un canal por llamada a Watch
	err      error                      // primer comando que no se pudo leer
	failed   chan struct{}              // se cierra al fijar err
}

// NewFSM devuelve una máquina de estados con la imagen vacía.
func NewFSM() *FSM {
	f := &FSM{watchers: make(map[chan struct{}]struct{}), failed: make(chan struct{})}
	f.img.Store(&Image{})
	return f
}

// Current devuelve la última imagen publicada. No bloquea.
func (f *FSM) Current() *Image { return f.img.Load() }

// Watch devuelve un canal que recibe un aviso cada vez que se publica una
// imagen nueva. Los avisos que el lector no ha recogido se funden en uno:
// tras cada aviso, el lector llama a Current para ver la última imagen.
// Quien publica nunca espera al lector.
//
// Para no perder un cambio, se llama a Watch antes de la primera llamada a
// Current. El canal se cierra cuando se cancela ctx.
func (f *FSM) Watch(ctx context.Context) <-chan struct{} {
	ch := make(chan struct{}, 1)
	f.mu.Lock()
	f.watchers[ch] = struct{}{}
	f.mu.Unlock()
	go func() {
		<-ctx.Done()
		f.mu.Lock()
		delete(f.watchers, ch)
		close(ch)
		f.mu.Unlock()
	}()
	return ch
}

// Failed devuelve un canal que se cierra si una entrada del log no se pudo
// leer como comando. Desde entonces la máquina de estados no aplica nada más
// y la imagen se queda en la última entrada que entendió: seguir aplicando
// sin ella haría que este nodo divergiera de los demás. El proceso debe
// terminar; Err dice qué entrada falló.
func (f *FSM) Failed() <-chan struct{} { return f.failed }

// Err devuelve el error que detuvo la máquina de estados, o nil.
func (f *FSM) Err() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

// Apply aplica la entrada e y publica la imagen resultante. Devuelve nil si
// el comando se aplicó, o un error si se rechazó sin cambiar la imagen
// (ErrUnknownBroker, ErrStaleEpoch, ErrTopicExists, ErrInvalidAssignment)
// o no se pudo leer (ErrUnknownCommand).
// Es determinista: la misma imagen y la misma entrada dan el mismo resultado
// en todos los nodos.
func (f *FSM) Apply(e raft.CommittedEntry) any {
	if err := f.Err(); err != nil {
		return err
	}
	cmd, err := Decode(e.Command)
	if err != nil {
		f.fail(fmt.Errorf("entrada %d: %w", e.Index, err))
		return err
	}
	cur := f.Current()
	next, result := apply(cur, e.Index, cmd)
	f.publish(next)
	return result
}

// apply calcula la imagen que resulta de aplicar cmd, en el índice index,
// sobre cur. Un comando rechazado deja las filas como estaban, pero la imagen
// avanza igualmente a index.
func apply(cur *Image, index uint64, cmd Command) (*Image, error) {
	switch c := cmd.(type) {
	case RegisterBroker:
		if old, ok := cur.Broker(c.Node); ok && old.Incarnation == c.Incarnation {
			// La misma encarnación registrada otra vez: un reintento cuya
			// primera entrada también llegó al log. Conserva su epoch.
			return cur.at(index), nil
		}
		return cur.withBroker(index, Broker{
			Node: c.Node, Addr: c.Addr, Incarnation: c.Incarnation,
			Epoch: index, Fenced: true,
		}), nil
	case FenceBroker:
		return setFenced(cur, index, c.Node, c.Epoch, true)
	case UnfenceBroker:
		return setFenced(cur, index, c.Node, c.Epoch, false)
	case Barrier:
		return cur.at(index), nil
	case CreateTopic:
		return createTopic(cur, index, c)
	case LeaderChange:
		return leaderChange(cur, index, c)
	case ISRChange:
		return isrChange(cur, index, c)
	case GroupChange:
		return groupChange(cur, index, c)
	case CommitOffsets:
		return setOffsets(cur, index, c.Group, c.Revision, c.Offsets, false)
	case ResetOffsets:
		return setOffsets(cur, index, c.Group, c.Revision, c.Offsets, true)
	case AllocateProducerID:
		return allocateProducer(cur, index, c)
	default:
		return cur.at(index), fmt.Errorf("%w: %T", ErrUnknownCommand, cmd)
	}
}

// setFenced cerca o quita el cercado de node si epoch es su epoch actual.
func setFenced(cur *Image, index uint64, node string, epoch uint64, fenced bool) (*Image, error) {
	b, ok := cur.Broker(node)
	switch {
	case !ok:
		return cur.at(index), fmt.Errorf("%w: %s", ErrUnknownBroker, node)
	case b.Epoch != epoch:
		return cur.at(index), fmt.Errorf("%w: %s tiene epoch %d, el comando trae %d", ErrStaleEpoch, node, b.Epoch, epoch)
	case b.Fenced == fenced:
		return cur.at(index), nil
	}
	b.Fenced = fenced
	return cur.withBroker(index, b), nil
}

// createTopic añade el tema de c si no existe. Un reintento de la misma
// petición deja la imagen como estaba y no es un error.
func createTopic(cur *Image, index uint64, c CreateTopic) (*Image, error) {
	if old, ok := cur.topics[c.Topic]; ok {
		if c.RequestID != "" && old.RequestID == c.RequestID {
			return cur.at(index), nil
		}
		return cur.at(index), fmt.Errorf("%w: %s", ErrTopicExists, c.Topic)
	}
	if c.Topic == "" || len(c.Partitions) == 0 {
		return cur.at(index), fmt.Errorf("%w: tema %q con %d particiones", ErrInvalidAssignment, c.Topic, len(c.Partitions))
	}
	t := Topic{Name: c.Topic, RequestID: c.RequestID, Created: index, Partitions: make([]Partition, len(c.Partitions))}
	for i, pa := range c.Partitions {
		if len(pa.Replicas) == 0 {
			return cur.at(index), fmt.Errorf("%w: partición %d sin réplicas", ErrInvalidAssignment, i)
		}
		seen := make(map[string]bool, len(pa.Replicas))
		for _, node := range pa.Replicas {
			if _, ok := cur.brokers[node]; !ok || seen[node] {
				return cur.at(index), fmt.Errorf("%w: partición %d, nodo %s repetido o no registrado", ErrInvalidAssignment, i, node)
			}
			seen[node] = true
		}
		t.Partitions[i] = Partition{
			Index:    int32(i),
			Replicas: slices.Clone(pa.Replicas),
			ISR:      slices.Clone(pa.Replicas),
			Leader:   pa.Replicas[0],
			// La primera época es 1: en protobuf el 0 es también «sin
			// rellenar», y una petición con época 0 no podría distinguirse
			// de una que no la envía.
			LeaderEpoch: 1,
		}
	}
	return cur.withTopic(index, t), nil
}

// leaderChange da a la partición de c su líder y su ISR nuevos si c se
// decidió sobre el epoch de líder actual.
func leaderChange(cur *Image, index uint64, c LeaderChange) (*Image, error) {
	t, ok := cur.topics[c.Topic]
	if !ok || c.Partition < 0 || int(c.Partition) >= len(t.Partitions) {
		return cur.at(index), fmt.Errorf("%w: %s-%d", ErrUnknownPartition, c.Topic, c.Partition)
	}
	p := t.Partitions[c.Partition]
	if c.LeaderEpoch != p.LeaderEpoch {
		return cur.at(index), fmt.Errorf("%w: %s-%d tiene epoch %d, el cambio trae %d",
			ErrStaleLeaderEpoch, c.Topic, c.Partition, p.LeaderEpoch, c.LeaderEpoch)
	}
	led := c.Leader == "" || slices.Contains(c.ISR, c.Leader)
	if len(c.ISR) == 0 || !led || !subset(c.ISR, p.ISR) || hasDuplicates(c.ISR) {
		return cur.at(index), fmt.Errorf("%w: %s-%d, líder %q, ISR %v, ISR actual %v",
			ErrInvalidLeader, c.Topic, c.Partition, c.Leader, c.ISR, p.ISR)
	}
	t = t.clone()
	p = t.Partitions[c.Partition]
	p.Leader = c.Leader
	p.ISR = slices.Clone(c.ISR)
	p.LeaderEpoch++
	p.PartitionEpoch++
	t.Partitions[c.Partition] = p
	return cur.withTopic(index, t), nil
}

// isrChange da a la partición de c su ISR nuevo si c se decidió sobre los
// epochs actuales.
func isrChange(cur *Image, index uint64, c ISRChange) (*Image, error) {
	t, ok := cur.topics[c.Topic]
	if !ok || c.Partition < 0 || int(c.Partition) >= len(t.Partitions) {
		return cur.at(index), fmt.Errorf("%w: %s-%d", ErrUnknownPartition, c.Topic, c.Partition)
	}
	p := t.Partitions[c.Partition]
	switch {
	case c.LeaderEpoch != p.LeaderEpoch:
		return cur.at(index), fmt.Errorf("%w: %s-%d tiene epoch %d, el cambio trae %d",
			ErrStaleLeaderEpoch, c.Topic, c.Partition, p.LeaderEpoch, c.LeaderEpoch)
	case c.PartitionEpoch != p.PartitionEpoch:
		return cur.at(index), fmt.Errorf("%w: %s-%d tiene epoch de partición %d, el cambio trae %d",
			ErrStalePartitionEpoch, c.Topic, c.Partition, p.PartitionEpoch, c.PartitionEpoch)
	case p.Leader == "" || !slices.Contains(c.ISR, p.Leader) || !subset(c.ISR, p.Replicas) || hasDuplicates(c.ISR):
		return cur.at(index), fmt.Errorf("%w: %s-%d, líder %q, ISR %v, réplicas %v",
			ErrInvalidISR, c.Topic, c.Partition, p.Leader, c.ISR, p.Replicas)
	}
	for _, node := range c.ISR {
		if cur.brokers[node].Fenced && !slices.Contains(p.ISR, node) {
			return cur.at(index), fmt.Errorf("%w: %s-%d, %s está cercado", ErrInvalidISR, c.Topic, c.Partition, node)
		}
	}
	t = t.clone()
	p = t.Partitions[c.Partition]
	p.ISR = slices.Clone(c.ISR)
	p.PartitionEpoch++
	t.Partitions[c.Partition] = p
	return cur.withTopic(index, t), nil
}

// subset indica si todos los elementos de a están en b.
func subset(a, b []string) bool {
	for _, x := range a {
		if !slices.Contains(b, x) {
			return false
		}
	}
	return true
}

// hasDuplicates indica si a repite algún elemento.
func hasDuplicates(a []string) bool {
	seen := make(map[string]bool, len(a))
	for _, x := range a {
		if seen[x] {
			return true
		}
		seen[x] = true
	}
	return false
}

// publish hace visible img y deja un aviso en cada canal de Watch que no
// tenga ya uno pendiente.
func (f *FSM) publish(img *Image) {
	f.img.Store(img)
	f.mu.Lock()
	defer f.mu.Unlock()
	for ch := range f.watchers {
		select {
		case ch <- struct{}{}:
		default: // ya tiene un aviso sin leer; al leerlo verá esta imagen
		}
	}
}

// fail detiene la máquina de estados con err.
func (f *FSM) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		f.err = err
		close(f.failed)
	}
}
