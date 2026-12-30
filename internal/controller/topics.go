package controller

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/alinadelanoval/bitacora/internal/assign"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// ErrInvalidReplicationFactor indica que el factor de replicación no es
// positivo o supera el número de nodos disponibles (registrados y sin
// cercar).
var ErrInvalidReplicationFactor = errors.New("controller: factor de replicación no válido")

// ErrTopicExists indica que ya existe un tema con ese nombre, creado por
// otra petición.
var ErrTopicExists = errors.New("controller: el tema ya existe")

// topicNameMax es la longitud máxima de un nombre de tema (docs/contract.md,
// «Nombres»).
const topicNameMax = 249

// partitionsMax es el máximo de particiones de un tema. Cada réplica abre sus
// propios archivos, y todo el reparto viaja en una sola entrada del log de
// metadatos, que no puede pasar del tamaño de un mensaje entre nodos.
const partitionsMax = 1000

// topicName son los caracteres admitidos en un nombre de tema: ninguno tiene
// significado especial en una ruta de archivo.
var topicName = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// ValidTopicName indica si name es un nombre de tema admitido: letras ASCII,
// dígitos, «.», «_» y «-», entre 1 y 249 caracteres, y distinto de «.» y
// «..».
func ValidTopicName(name string) bool {
	return len(name) <= topicNameMax && name != "." && name != ".." && topicName.MatchString(name)
}

// CreateTopic crea el tema topic con partitions particiones y factor de
// replicación rf, y devuelve su fila en la imagen y el índice del log hasta
// el que está aplicada la imagen de la que sale. Las réplicas se reparten en
// anillo entre los nodos disponibles, empezando tras las particiones que ya
// existen, para que las líderes de todos los temas queden repartidas.
//
// Si el tema ya existe y lo creó una petición con el mismo requestID no
// vacío y los mismos partitions y rf, devuelve el tema existente sin
// escribir nada: es un reintento. Con otros parámetros, el identificador se
// está reutilizando para otra petición y se rechaza con ErrTopicExists.
//
// Devuelve ErrInvalidRequest (nombre no válido, o partitions fuera de
// [1, partitionsMax], o requestID demasiado largo),
// ErrInvalidReplicationFactor, ErrTopicExists, *metadata.NotControllerError
// o metadata.ErrResultUnknown; en este último caso, reintentar con el mismo
// requestID es seguro.
func (c *Controller) CreateTopic(ctx context.Context, requestID, topic string, partitions, rf int32) (metadata.Topic, uint64, error) {
	if !ValidTopicName(topic) || partitions < 1 || partitions > partitionsMax {
		return metadata.Topic{}, 0, ErrInvalidRequest
	}
	if rf < 1 {
		return metadata.Topic{}, 0, fmt.Errorf("%w: %d", ErrInvalidReplicationFactor, rf)
	}
	if !c.ml.IsController() {
		return metadata.Topic{}, 0, c.notController()
	}
	img := c.ml.Current()
	if t, ok := img.Topic(topic); ok {
		if requestID != "" && t.RequestID == requestID && sameShape(t, partitions, rf) {
			return t, img.Index(), nil
		}
		return metadata.Topic{}, 0, fmt.Errorf("%w: %s", ErrTopicExists, topic)
	}
	var nodes []string
	for _, b := range img.Brokers() { // ordenados por identificador
		if !b.Fenced {
			nodes = append(nodes, b.Node)
		}
	}
	replicas, err := assign.Replicas(nodes, img.PartitionCount(), int(partitions), int(rf))
	if err != nil {
		return metadata.Topic{}, 0, fmt.Errorf("%w: %d con %d nodos disponibles", ErrInvalidReplicationFactor, rf, len(nodes))
	}
	cmd := metadata.CreateTopic{RequestID: requestID, Topic: topic, Partitions: make([]metadata.PartitionAssignment, len(replicas))}
	for i, r := range replicas {
		cmd.Partitions[i] = metadata.PartitionAssignment{Replicas: r}
	}

	err = c.ml.Propose(ctx, cmd)
	switch {
	case errors.Is(err, metadata.ErrTopicExists):
		// Otra petición con el mismo nombre llegó antes al log.
		return metadata.Topic{}, 0, fmt.Errorf("%w: %s", ErrTopicExists, topic)
	case errors.Is(err, metadata.ErrInvalidAssignment):
		// Un nodo elegido dejó de estar registrado entre la lectura de la
		// imagen y la aplicación: con otra imagen, la petición puede
		// funcionar.
		return metadata.Topic{}, 0, fmt.Errorf("%w: %v", ErrInvalidReplicationFactor, err)
	case errors.Is(err, metadata.ErrCommandTooLarge):
		// Con las particiones acotadas, solo un requestID enorme llega aquí.
		return metadata.Topic{}, 0, ErrInvalidRequest
	case err != nil:
		return metadata.Topic{}, 0, err
	}
	img = c.ml.Current()
	t, ok := img.Topic(topic)
	if !ok {
		return metadata.Topic{}, 0, fmt.Errorf("controller: %s aplicado pero ausente de la imagen %d", topic, img.Index())
	}
	c.logger.Info("tema creado", "event", "topic_created", "topic", topic, "request_id", requestID,
		"partitions", len(t.Partitions), "replication_factor", rf, "index", t.Created)
	return t, img.Index(), nil
}

// sameShape indica si t tiene partitions particiones de rf réplicas.
func sameShape(t metadata.Topic, partitions, rf int32) bool {
	return len(t.Partitions) == int(partitions) && len(t.Partitions[0].Replicas) == int(rf)
}
