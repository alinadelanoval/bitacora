package metadata

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/alinadelanoval/bitacora/internal/group"
)

// CommandType identifica el tipo de un comando de metadatos en el log.
type CommandType string

// Tipos de comando. El nombre se escribe en cada entrada del log, así que no
// puede cambiar una vez publicado.
const (
	TypeRegisterBroker CommandType = "RegisterBroker"
	TypeFenceBroker    CommandType = "FenceBroker"
	TypeUnfenceBroker  CommandType = "UnfenceBroker"
	TypeBarrier        CommandType = "Barrier"
	TypeCreateTopic    CommandType = "CreateTopic"
	TypeLeaderChange   CommandType = "LeaderChange"
	TypeISRChange      CommandType = "IsrChange"
	TypeGroupChange    CommandType = "GroupChange"
	TypeCommitOffsets  CommandType = "CommitOffsets"
	TypeResetOffsets   CommandType = "ResetOffsets"

	TypeAllocateProducerID CommandType = "AllocateProducerID"
)

// commandVersion es la versión del formato de todos los comandos. Un nodo
// solo aplica la versión que conoce.
const commandVersion = 1

// ErrUnknownCommand indica que una entrada del log no es un comando que este
// nodo sepa aplicar: tipo o versión desconocidos, un campo que no existe o
// bytes que no son JSON. Aplicar el resto del log sin ella haría que la
// imagen de este nodo divergiera de la de los demás.
var ErrUnknownCommand = errors.New("metadata: comando desconocido")

// Command es un comando de metadatos: lo que el controlador propone y la
// máquina de estados de cada nodo aplica.
type Command interface {
	Type() CommandType
}

// RegisterBroker da de alta un nodo, o una encarnación nueva de un nodo ya
// conocido. El epoch del nodo es el índice del log que ocupa este comando.
type RegisterBroker struct {
	Node        string `json:"node"`        // identificador estable del nodo
	Addr        string `json:"addr"`        // dirección donde atiende a los clientes
	Incarnation string `json:"incarnation"` // identificador del proceso, al azar
}

// FenceBroker marca un nodo como cercado: no recibe trabajo nuevo. Se ignora
// si Epoch no es el epoch actual del nodo.
type FenceBroker struct {
	Node  string `json:"node"`
	Epoch uint64 `json:"epoch"`
}

// UnfenceBroker marca un nodo como disponible. Se ignora si Epoch no es el
// epoch actual del nodo.
type UnfenceBroker struct {
	Node  string `json:"node"`
	Epoch uint64 `json:"epoch"`
}

// Barrier no cambia la imagen. Un controlador nuevo lo propone para saber,
// cuando se aplica, que su imagen incluye todo lo confirmado antes.
type Barrier struct{}

// CreateTopic crea un tema con las réplicas ya asignadas. Cada partición
// empieza con su primera réplica como líder, todas sus réplicas en el ISR y
// las dos épocas a cero.
//
// RequestID identifica la petición del cliente. Si el tema ya existe y lo
// creó una petición con el mismo RequestID no vacío, el comando es un
// reintento y no cambia nada; con otro RequestID se rechaza con
// ErrTopicExists. El identificador se guarda en la fila del tema, de modo
// que el efecto y su deduplicación se escriben en la misma entrada del log.
type CreateTopic struct {
	RequestID  string                `json:"request_id"`
	Topic      string                `json:"topic"`
	Partitions []PartitionAssignment `json:"partitions"` // una por partición, en orden
}

// PartitionAssignment son las réplicas de una partición nueva; la primera es
// su líder.
type PartitionAssignment struct {
	Replicas []string `json:"replicas"`
}

// LeaderChange da a una partición un líder nuevo. Se aplica solo si
// LeaderEpoch es el epoch de líder actual de la partición: así, dos cambios
// decididos sobre la misma imagen no se aplican los dos, y un reintento del
// mismo cambio no sube el epoch dos veces. Al aplicarse, el epoch de líder y
// el de partición suben en uno y el ISR pasa a ser ISR, que debe contener al
// líder nuevo y no puede tener réplicas que no estén en el ISR actual: una que
// salió de él puede no tener todo lo confirmado.
//
// Con Leader vacío, la partición se queda sin líder: ninguna réplica de su ISR
// está disponible. El ISR se conserva, porque dice quién puede volver a
// liderarla sin perder nada.
type LeaderChange struct {
	Topic       string   `json:"topic"`
	Partition   int32    `json:"partition"`
	Leader      string   `json:"leader"`
	ISR         []string `json:"isr"`
	LeaderEpoch int32    `json:"leader_epoch"` // epoch que el cambio sustituye
}

// ISRChange cambia el ISR de una partición sin cambiar su líder, para sacar a
// una réplica o para readmitirla. Se aplica solo si LeaderEpoch y
// PartitionEpoch son los actuales de la partición; entonces el epoch de
// partición sube en uno. El ISR nuevo debe contener al líder y no puede añadir
// un nodo cercado.
type ISRChange struct {
	Topic          string   `json:"topic"`
	Partition      int32    `json:"partition"`
	ISR            []string `json:"isr"`
	LeaderEpoch    int32    `json:"leader_epoch"`
	PartitionEpoch int32    `json:"partition_epoch"` // epoch que el cambio sustituye
}

// GroupChange cambia la membresía de un grupo de consumidores, o lo crea. Se
// aplica solo si Revision es la revisión actual del grupo (0 si no existe): así,
// de dos cambios decididos sobre el mismo estado solo se aplica uno, y ninguna
// partición acaba en dos miembros.
type GroupChange struct {
	Group    string      `json:"group"`
	Revision uint64      `json:"revision"` // revisión que el cambio sustituye
	State    group.State `json:"state"`
}

// CommitOffsets guarda el progreso confirmado de un grupo. Para cada partición
// se conserva el mayor offset, de modo que un comando repetido o que llega tarde
// no hace retroceder a nadie. Se aplica solo si Revision es la revisión actual
// del grupo: con otra, quien confirma puede haber dejado de tener la partición.
type CommitOffsets struct {
	Group    string            `json:"group"`
	Revision uint64            `json:"revision"`
	Offsets  []PartitionOffset `json:"offsets"`
}

// ResetOffsets fija la posición de un grupo, aunque retroceda. Se aplica solo si
// Revision es la revisión actual del grupo y no tiene miembros: la siguiente
// confirmación de un miembro activo pisaría la posición nueva.
type ResetOffsets struct {
	Group    string            `json:"group"`
	Revision uint64            `json:"revision"`
	Offsets  []PartitionOffset `json:"offsets"`
}

// PartitionOffset es el siguiente offset que un grupo debe leer de una
// partición.
type PartitionOffset struct {
	group.Partition
	Next int64 `json:"next"`
}

// AllocateProducerID reserva para un productor el siguiente identificador que
// nadie ha usado. RequestID identifica la petición: si es una de las últimas
// atendidas, el comando no reserva otro.
type AllocateProducerID struct {
	RequestID string `json:"request_id"`
}

// Type devuelve TypeRegisterBroker.
func (RegisterBroker) Type() CommandType { return TypeRegisterBroker }

// Type devuelve TypeFenceBroker.
func (FenceBroker) Type() CommandType { return TypeFenceBroker }

// Type devuelve TypeUnfenceBroker.
func (UnfenceBroker) Type() CommandType { return TypeUnfenceBroker }

// Type devuelve TypeBarrier.
func (Barrier) Type() CommandType { return TypeBarrier }

// Type devuelve TypeCreateTopic.
func (CreateTopic) Type() CommandType { return TypeCreateTopic }

// Type devuelve TypeLeaderChange.
func (LeaderChange) Type() CommandType { return TypeLeaderChange }

// Type devuelve TypeISRChange.
func (ISRChange) Type() CommandType { return TypeISRChange }

// Type devuelve TypeGroupChange.
func (GroupChange) Type() CommandType { return TypeGroupChange }

// Type devuelve TypeCommitOffsets.
func (CommitOffsets) Type() CommandType { return TypeCommitOffsets }

// Type devuelve TypeResetOffsets.
func (ResetOffsets) Type() CommandType { return TypeResetOffsets }

// Type devuelve TypeAllocateProducerID.
func (AllocateProducerID) Type() CommandType { return TypeAllocateProducerID }

// envelope es la forma de cada entrada en el log: el tipo y la versión
// delante, para saber cómo leer los datos antes de leerlos.
type envelope struct {
	Type    CommandType     `json:"type"`
	V       int             `json:"v"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// Encode devuelve los bytes de c tal como se escriben en el log.
func Encode(c Command) ([]byte, error) {
	env := envelope{Type: c.Type(), V: commandVersion}
	if _, empty := c.(Barrier); !empty {
		p, err := json.Marshal(c)
		if err != nil {
			return nil, fmt.Errorf("metadata: codificar %s: %w", c.Type(), err)
		}
		env.Payload = p
	}
	return json.Marshal(env)
}

// Decode lee un comando escrito por Encode. Devuelve un error que envuelve
// ErrUnknownCommand si b no es un comando que este nodo sepa aplicar.
func Decode(b []byte) (Command, error) {
	var env envelope
	if err := decodeStrict(b, &env); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnknownCommand, err)
	}
	if env.V != commandVersion {
		return nil, fmt.Errorf("%w: %s versión %d", ErrUnknownCommand, env.Type, env.V)
	}
	var c Command
	var err error
	switch env.Type {
	case TypeRegisterBroker:
		c, err = decodePayload[RegisterBroker](env.Payload)
	case TypeFenceBroker:
		c, err = decodePayload[FenceBroker](env.Payload)
	case TypeUnfenceBroker:
		c, err = decodePayload[UnfenceBroker](env.Payload)
	case TypeBarrier:
		c, err = decodePayload[Barrier](env.Payload)
	case TypeCreateTopic:
		c, err = decodePayload[CreateTopic](env.Payload)
	case TypeLeaderChange:
		c, err = decodePayload[LeaderChange](env.Payload)
	case TypeISRChange:
		c, err = decodePayload[ISRChange](env.Payload)
	case TypeGroupChange:
		c, err = decodePayload[GroupChange](env.Payload)
	case TypeCommitOffsets:
		c, err = decodePayload[CommitOffsets](env.Payload)
	case TypeResetOffsets:
		c, err = decodePayload[ResetOffsets](env.Payload)
	case TypeAllocateProducerID:
		c, err = decodePayload[AllocateProducerID](env.Payload)
	default:
		return nil, fmt.Errorf("%w: tipo %q", ErrUnknownCommand, env.Type)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrUnknownCommand, env.Type, err)
	}
	return c, nil
}

// decodePayload decodifica los datos de un comando de tipo T. Un comando sin
// datos se lee como el valor cero de T.
func decodePayload[T Command](p json.RawMessage) (T, error) {
	var v T
	if len(p) == 0 {
		return v, nil
	}
	err := decodeStrict(p, &v)
	return v, err
}

// decodeStrict decodifica b en v y falla ante una clave que v no tiene o ante
// bytes sobrantes: lo que no se entiende entero no se aplica.
func decodeStrict(b []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("datos sobrantes tras el comando")
	}
	return nil
}
