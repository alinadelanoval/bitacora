package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// ErrUnknownPartition indica que el tema o la partición no existen.
var ErrUnknownPartition = errors.New("controller: tema o partición desconocidos")

// ErrIneligibleLeader indica que el nodo pedido como líder no está en el ISR
// de la partición o está cercado: no tiene garantizado todo lo confirmado, o
// no está disponible.
var ErrIneligibleLeader = errors.New("controller: el nodo no puede ser líder de la partición")

// ElectLeader da a la partición partition del tema topic el líder leader y
// devuelve la partición resultante y el índice del log hasta el que está
// aplicada la imagen de la que sale. El ISR no cambia y el epoch de líder sube
// en uno. Si leader ya es el líder, no escribe nada: repetir la llamada es
// seguro.
//
// Devuelve ErrUnknownPartition, ErrIneligibleLeader,
// *metadata.NotControllerError o metadata.ErrResultUnknown.
func (c *Controller) ElectLeader(ctx context.Context, topic string, partition int32, leader string) (metadata.Partition, uint64, error) {
	if !c.ml.IsController() {
		return metadata.Partition{}, 0, c.notController()
	}
	p, img, err := partitionOf(c.ml.Current(), topic, partition)
	if err != nil {
		return metadata.Partition{}, 0, err
	}
	if p.Leader == leader {
		return p, img.Index(), nil
	}
	if b, ok := img.Broker(leader); !ok || b.Fenced || !slices.Contains(p.ISR, leader) {
		return metadata.Partition{}, 0, fmt.Errorf("%w: %s en %s-%d, ISR %v", ErrIneligibleLeader, leader, topic, partition, p.ISR)
	}
	err = c.ml.Propose(ctx, metadata.LeaderChange{Topic: topic, Partition: partition, Leader: leader,
		ISR: p.ISR, LeaderEpoch: p.LeaderEpoch})
	switch {
	case errors.Is(err, metadata.ErrStaleLeaderEpoch):
		// Otro cambio de la misma partición se aplicó antes: el resultado lo
		// da la imagen actual, no este comando.
	case errors.Is(err, metadata.ErrInvalidLeader):
		return metadata.Partition{}, 0, fmt.Errorf("%w: %v", ErrIneligibleLeader, err)
	case err != nil:
		return metadata.Partition{}, 0, err
	}
	p, img, err = partitionOf(c.ml.Current(), topic, partition)
	if err != nil {
		return metadata.Partition{}, 0, err
	}
	if p.Leader != leader {
		return metadata.Partition{}, 0, fmt.Errorf("%w: otro cambio dejó a %s como líder de %s-%d",
			ErrIneligibleLeader, p.Leader, topic, partition)
	}
	c.logger.Info("líder elegido", "event", "leader_elected", "topic", topic, "partition", partition, "leader", leader,
		"leader_epoch", p.LeaderEpoch, "index", img.Index())
	return p, img.Index(), nil
}

// partitionOf devuelve la partición de img y la propia img.
func partitionOf(img *metadata.Image, topic string, partition int32) (metadata.Partition, *metadata.Image, error) {
	t, ok := img.Topic(topic)
	if !ok || partition < 0 || int(partition) >= len(t.Partitions) {
		return metadata.Partition{}, img, fmt.Errorf("%w: %s-%d", ErrUnknownPartition, topic, partition)
	}
	return t.Partitions[partition], img, nil
}
