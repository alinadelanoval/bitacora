package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Fault es un paso ya ejecutado.
type Fault struct {
	TS    string            `json:"ts"`              // hora de pared, RFC 3339
	Ms    int64             `json:"elapsed_ms"`      // desde el inicio del escenario, reloj monotónico
	Step  string            `json:"step"`            // el paso, como en el escenario
	Nodes map[string]string `json:"nodes,omitempty"` // nodo al que correspondía cada papel
	Error string            `json:"error,omitempty"`
}

// Resolver dice qué nodo tiene ahora un papel.
type Resolver func(ctx context.Context, role string) (string, error)

// Run ejecuta el escenario sobre c, que necesita Config.Network si algún paso
// cambia la red. resolve se llama en cada paso que nombra un papel, y record,
// después de cada paso. Se detiene en el primer paso que falla.
func (s *Scenario) Run(ctx context.Context, c *Cluster, resolve Resolver, record func(Fault)) error {
	start := time.Now()
	names := map[string]string{} // definidos con name
	for _, st := range s.Steps {
		used := map[string]string{}
		// Se anota cuándo empieza el paso, antes de resolver los papeles.
		f := Fault{Step: st.Text}
		err := s.step(ctx, c, st, func(name string) (string, error) {
			id, named := names[name]
			if !named {
				if !slices.Contains(roles, name) && name != RoleFollowers {
					return name, nil
				}
				var err error
				if id, err = resolve(ctx, name); err != nil {
					return "", fmt.Errorf("%s: %w", name, err)
				}
			}
			used[name] = id
			return id, nil
		}, names, func() {
			now := time.Now()
			f.TS, f.Ms = now.UTC().Format(time.RFC3339Nano), now.Sub(start).Milliseconds()
		})
		if len(used) > 0 {
			f.Nodes = used
		}
		if err != nil {
			f.Error = err.Error()
			if f.TS == "" {
				f.TS, f.Ms = time.Now().UTC().Format(time.RFC3339Nano), time.Since(start).Milliseconds()
			}
		}
		record(f)
		if err != nil {
			return fmt.Errorf("línea %d: %s: %w", st.Line, st.Text, err)
		}
	}
	return nil
}

// step ejecuta st. Llama a mark justo antes de actuar, con los papeles ya
// resueltos: esa es la hora del fallo.
func (s *Scenario) step(ctx context.Context, c *Cluster, st Step, id func(string) (string, error),
	names map[string]string, mark func()) error {
	node := func(name string) (*Node, error) {
		v, err := id(name)
		if err != nil {
			return nil, err
		}
		return c.Node(v), nil
	}
	sleep := func() error {
		select {
		case <-time.After(st.d):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	switch st.action {
	case "wait":
		mark()
		return sleep()
	case "name":
		v, err := id(st.b[0])
		if err != nil {
			return err
		}
		mark()
		names[st.a[0]] = v
		return nil
	case "kill", "stop", "cont", "restart", "pause":
		n, err := node(st.a[0])
		if err != nil {
			return err
		}
		mark()
		switch st.action {
		case "kill":
			if !n.Running() {
				return fmt.Errorf("%s no está en marcha", n.ID)
			}
			c.Kill(n)
			return nil
		case "stop":
			return c.Stop(n)
		case "cont":
			return c.Cont(n)
		case "restart":
			return c.Restart(n)
		}
		if err := c.Stop(n); err != nil {
			return err
		}
		return errors.Join(sleep(), c.Cont(n))
	}
	if c.Net == nil {
		return errors.New("el clúster no se arrancó con la red intermediada")
	}
	if st.action == "heal" {
		mark()
		c.Net.Heal()
		return nil
	}
	group := func(in []string) (out []string, rest bool, err error) {
		for _, name := range in {
			if name == roleRest {
				rest = true
				continue
			}
			v, err := id(name)
			if err != nil {
				return nil, false, err
			}
			out = append(out, strings.Split(v, ",")...)
		}
		return out, rest, nil
	}
	a, restA, errA := group(st.a)
	b, restB, errB := group(st.b)
	if err := errors.Join(errA, errB); err != nil {
		return err
	}
	for _, n := range c.Nodes {
		switch {
		case slices.Contains(a, n.ID) && slices.Contains(b, n.ID):
			return fmt.Errorf("%s está en los dos grupos", n.ID)
		case slices.Contains(a, n.ID) || slices.Contains(b, n.ID):
		case restA:
			a = append(a, n.ID)
		case restB:
			b = append(b, n.ID)
		}
	}
	if st.action == "partition" {
		mark()
		c.Net.Partition(a, b)
		return nil
	}
	l := c.Net.Link(a[0], b[0])
	if l == nil {
		return fmt.Errorf("no hay comunicación de %s a %s", a[0], b[0])
	}
	mark()
	switch st.action {
	case "cut":
		l.Cut()
	case "delay":
		l.Delay(st.d)
	case "drop":
		l.DropResponses()
	}
	return nil
}
