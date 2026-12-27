package coordinator

import (
	"context"
	"errors"
	"time"

	"github.com/alinadelanoval/bitacora/internal/group"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// Run expulsa cada CheckInterval a los miembros cuyo plazo ha vencido. Bloquea
// hasta que se cancela ctx.
func (c *Coordinator) Run(ctx context.Context) {
	t := time.NewTicker(c.cfg.CheckInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.expire(ctx)
		}
	}
}

// expire revisa los plazos de todos los grupos.
func (c *Coordinator) expire(ctx context.Context) {
	for _, id := range c.ml.Current().GroupIDs() {
		if len(c.ml.Current().Group(id).State.Members) == 0 {
			continue
		}
		pctx, cancel := context.WithTimeout(ctx, c.cfg.ProposeTimeout)
		err := c.expireGroup(pctx, id)
		cancel()
		var nc *metadata.NotControllerError
		if errors.As(err, &nc) {
			return
		}
		if err != nil {
			c.logger.Warn("no se pudo expulsar a los miembros sin sesión", "group", id, "err", err)
		}
	}
}

func (c *Coordinator) expireGroup(ctx context.Context, id string) error {
	s, err := c.acquire(ctx, id)
	if err != nil {
		return err
	}
	defer s.release()
	now := c.now()
	expired := map[string]string{} // miembro → motivo
	st, err := c.update(ctx, id, func(_ *metadata.Image, st group.State) (group.State, error) {
		clear(expired)
		var ids []string
		for _, m := range st.Members {
			v, ok := s.members[m.ID]
			switch {
			case !ok:
				// Entró con otro controlador: su plazo empieza ahora.
				s.seen(m, now)
				continue
			case now.Sub(v.last) > c.cfg.SessionTimeout:
				expired[m.ID] = "session_timeout"
			case len(v.revoking) > 0 && now.Sub(v.revokeSince) > c.cfg.RebalanceTimeout:
				expired[m.ID] = "rebalance_timeout"
			default:
				continue
			}
			ids = append(ids, m.ID)
		}
		return st.Remove(ids...), nil
	})
	if err != nil {
		return err
	}
	for m, reason := range expired {
		c.expelled.Add(1)
		delete(s.members, m)
		c.logger.Info("miembro expulsado", "event", "member_expelled", "group", id, "member", m, "reason", reason, "generation", st.Epoch)
	}
	return nil
}
