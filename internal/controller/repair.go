package controller

import (
	"context"
	"slices"

	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// repair propone los cambios que hacen falta para que ninguna partición
// dependa de un nodo cercado: otro líder si el suyo lo está, y un ISR sin él.
//
// Decide solo con la imagen, no con lo que acaba de cercar. Así termina
// también los cambios que un controlador anterior dejó a medias, y da líder a
// una partición que no lo tenía cuando vuelve una réplica de su ISR.
func (c *Controller) repair(ctx context.Context) {
	if !c.ml.IsController() {
		return
	}
	img := c.ml.Current()
	for _, t := range img.Topics() {
		for _, p := range t.Partitions {
			cmd := repairPartition(img, t.Name, p)
			if cmd == nil {
				continue
			}
			pctx, cancel := context.WithTimeout(ctx, c.cfg.ProposeTimeout)
			err := c.ml.Propose(pctx, cmd)
			cancel()
			if err != nil {
				// La siguiente revisión lo decide otra vez sobre la imagen de
				// entonces; las épocas del comando impiden aplicarlo dos veces.
				c.logger.Warn("no se pudo reparar la partición", "topic", t.Name, "partition", p.Index, "err", err)
				if !c.ml.IsController() {
					return
				}
				continue
			}
			switch cmd := cmd.(type) {
			case metadata.LeaderChange:
				c.logger.Info("líder cambiado", "event", "leader_changed", "topic", t.Name, "partition", p.Index,
					"from", p.Leader, "leader", cmd.Leader, "leader_epoch", p.LeaderEpoch+1, "isr", cmd.ISR)
			case metadata.ISRChange:
				c.logger.Info("ISR reducido", "event", "isr_shrunk", "topic", t.Name, "partition", p.Index,
					"leader", p.Leader, "leader_epoch", p.LeaderEpoch, "from", p.ISR, "isr", cmd.ISR)
			}
		}
	}
}

// repairPartition devuelve el comando que repara la partición p del tema topic
// según img, o nil si no hace falta ninguno.
//
//   - Líder disponible: si hay réplicas cercadas en el ISR, un ISRChange que
//     las saca. El líder y su época no cambian.
//   - Líder cercado, o partición sin líder: un LeaderChange a la primera
//     réplica disponible del ISR, en el orden de asignación.
//   - Ninguna réplica del ISR disponible: la partición queda sin líder y con el
//     mismo ISR. Elegir a otra réplica perdería registros confirmados.
func repairPartition(img *metadata.Image, topic string, p metadata.Partition) metadata.Command {
	available := func(node string) bool {
		b, ok := img.Broker(node)
		return ok && !b.Fenced
	}
	var live []string
	for _, node := range p.Replicas {
		if slices.Contains(p.ISR, node) && available(node) {
			live = append(live, node)
		}
	}
	change := metadata.LeaderChange{Topic: topic, Partition: p.Index, LeaderEpoch: p.LeaderEpoch}
	switch {
	case slices.Contains(live, p.Leader):
		if len(live) == len(p.ISR) {
			return nil
		}
		return metadata.ISRChange{Topic: topic, Partition: p.Index, ISR: live,
			LeaderEpoch: p.LeaderEpoch, PartitionEpoch: p.PartitionEpoch}
	case len(live) > 0:
		change.Leader, change.ISR = live[0], live
		return change
	case p.Leader != "":
		change.ISR = p.ISR
		return change
	default:
		return nil // sigue sin nadie que pueda liderarla
	}
}
