package coordinator

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/alinadelanoval/bitacora/internal/group"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// ErrGroupNotEmpty indica que el grupo tiene miembros y su posición no se puede
// fijar.
var ErrGroupNotEmpty = errors.New("coordinator: el grupo tiene miembros")

// CommitOffsets guarda el progreso offsets que confirma el miembro member, y
// vuelve cuando sobrevive a la caída de una minoría de los nodos. Para cada
// partición se conserva el mayor offset.
//
// Devuelve ErrInvalidRequest, group.ErrUnknownMember, group.ErrStaleEpoch,
// *metadata.NotControllerError o metadata.ErrResultUnknown; en este último
// caso, repetir la petición es seguro.
func (c *Coordinator) CommitOffsets(ctx context.Context, id, member string, epoch int32,
	offsets []metadata.PartitionOffset) error {
	if !validGroupID(id) {
		return fmt.Errorf("%w: grupo %q", ErrInvalidRequest, id)
	}
	parts := make([]group.Partition, len(offsets))
	for i, o := range offsets {
		if o.Next < 0 {
			return fmt.Errorf("%w: offset %d", ErrInvalidRequest, o.Next)
		}
		parts[i] = o.Partition
	}
	return c.retryStale(func() error {
		g := c.ml.Current().Group(id)
		if err := g.State.CheckCommit(member, epoch, parts); err != nil {
			return err
		}
		ahead := func(o metadata.PartitionOffset) bool {
			old, ok := g.Offsets[o.Partition]
			return !ok || o.Next > old
		}
		if !slices.ContainsFunc(offsets, ahead) {
			return nil // ya está confirmado: no hace falta otra entrada en el log
		}
		return c.ml.Propose(ctx, metadata.CommitOffsets{Group: id, Revision: g.Revision, Offsets: offsets})
	})
}

// CommittedOffsets devuelve el progreso confirmado del grupo id en parts. No
// aparecen las particiones sin confirmar.
func (c *Coordinator) CommittedOffsets(id string, parts []group.Partition) ([]metadata.PartitionOffset, error) {
	if !validGroupID(id) {
		return nil, fmt.Errorf("%w: grupo %q", ErrInvalidRequest, id)
	}
	if !c.ml.IsController() {
		return nil, c.notController()
	}
	var out []metadata.PartitionOffset
	g := c.ml.Current().Group(id)
	for _, p := range parts {
		if next, ok := g.Offsets[p]; ok {
			out = append(out, metadata.PartitionOffset{Partition: p, Next: next})
		}
	}
	return out, nil
}

// ResetOffsets fija la posición del grupo id, aunque retroceda, para volver a
// procesar lo ya leído. El grupo debe estar vacío.
//
// Devuelve ErrInvalidRequest, también si una partición no existe,
// ErrGroupNotEmpty, *metadata.NotControllerError o metadata.ErrResultUnknown.
func (c *Coordinator) ResetOffsets(ctx context.Context, id string, offsets []metadata.PartitionOffset) error {
	if !validGroupID(id) {
		return fmt.Errorf("%w: grupo %q", ErrInvalidRequest, id)
	}
	err := c.retryStale(func() error {
		img := c.ml.Current()
		counts := countsOf(img)
		for _, o := range offsets {
			if o.Next < 0 || o.Index < 0 || o.Index >= counts(o.Topic) {
				return fmt.Errorf("%w: %s-%d, offset %d", ErrInvalidRequest, o.Topic, o.Index, o.Next)
			}
		}
		g := img.Group(id)
		if n := len(g.State.Members); n > 0 {
			return fmt.Errorf("%w: %s, %d miembros", ErrGroupNotEmpty, id, n)
		}
		return c.ml.Propose(ctx, metadata.ResetOffsets{Group: id, Revision: g.Revision, Offsets: offsets})
	})
	if err == nil {
		c.logger.Info("posición del grupo fijada", "group", id, "offsets", offsets)
	}
	return err
}
