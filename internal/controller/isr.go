package controller

import (
	"context"
	"errors"
	"fmt"

	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// ErrStaleLeader indica que quien pide un cambio de ISR ya no es la líder de
// la partición, o lo pide con una época de líder antigua.
var ErrStaleLeader = errors.New("controller: la líder o su época ya no son las actuales")

// ErrStalePartitionEpoch indica que el cambio de ISR se decidió sobre una
// época de partición antigua: otro cambio se aplicó antes.
var ErrStalePartitionEpoch = errors.New("controller: época de partición antigua")

// ErrInvalidISR indica un ISR que no contiene a la líder, repite un nodo,
// tiene uno que no es réplica o añade uno cercado.
var ErrInvalidISR = errors.New("controller: ISR no válido")

// AlterPartitionRequest es un cambio de ISR pedido por la líder de una
// partición.
type AlterPartitionRequest struct {
	Topic          string
	Partition      int32
	Leader         string
	LeaderEpoch    int32
	PartitionEpoch int32
	ISR            []string
}

// AlterPartition aplica, por Raft, el ISR que pide la líder de la partición,
// si la líder y las dos épocas son las actuales. Devuelve la partición tras el
// cambio o, si se rechaza por una época antigua, tal como está.
func (c *Controller) AlterPartition(ctx context.Context, req AlterPartitionRequest) (metadata.Partition, error) {
	if !c.ml.IsController() {
		return metadata.Partition{}, c.notController()
	}
	p, _, err := partitionOf(c.ml.Current(), req.Topic, req.Partition)
	if err != nil {
		return metadata.Partition{}, err
	}
	switch {
	case p.Leader != req.Leader || p.LeaderEpoch != req.LeaderEpoch:
		return p, fmt.Errorf("%w: %s-%d la lidera %q en la época %d; la petición es de %q en la %d",
			ErrStaleLeader, req.Topic, req.Partition, p.Leader, p.LeaderEpoch, req.Leader, req.LeaderEpoch)
	case p.PartitionEpoch != req.PartitionEpoch:
		return p, fmt.Errorf("%w: %s-%d está en la %d; la petición trae la %d",
			ErrStalePartitionEpoch, req.Topic, req.Partition, p.PartitionEpoch, req.PartitionEpoch)
	}
	err = c.ml.Propose(ctx, metadata.ISRChange{Topic: req.Topic, Partition: req.Partition, ISR: req.ISR,
		LeaderEpoch: req.LeaderEpoch, PartitionEpoch: req.PartitionEpoch})
	switch {
	case errors.Is(err, metadata.ErrStaleLeaderEpoch):
		err = fmt.Errorf("%w: %v", ErrStaleLeader, err)
	case errors.Is(err, metadata.ErrStalePartitionEpoch):
		err = fmt.Errorf("%w: %v", ErrStalePartitionEpoch, err)
	case errors.Is(err, metadata.ErrInvalidISR):
		return p, fmt.Errorf("%w: %v", ErrInvalidISR, err)
	case errors.Is(err, metadata.ErrUnknownPartition):
		return metadata.Partition{}, fmt.Errorf("%w: %v", ErrUnknownPartition, err)
	case err != nil:
		return metadata.Partition{}, err
	}
	cur, img, perr := partitionOf(c.ml.Current(), req.Topic, req.Partition)
	if perr != nil {
		return metadata.Partition{}, perr
	}
	if err != nil {
		return cur, err
	}
	c.logger.Info("ISR cambiado", "event", "isr_changed", "topic", req.Topic, "partition", req.Partition,
		"leader_epoch", cur.LeaderEpoch, "from", p.ISR, "isr", cur.ISR, "leader", cur.Leader,
		"partition_epoch", cur.PartitionEpoch, "index", img.Index())
	return cur, nil
}
