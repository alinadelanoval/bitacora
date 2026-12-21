package cluster

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Step es un paso de un escenario: una acción y sus argumentos.
type Step struct {
	Line   int
	Text   string // tal como se escribió, sin espacios sobrantes
	action string
	a, b   []string // nombres de nodos, de clientes o de papeles
	d      time.Duration
}

// Papeles que puede nombrar un paso en lugar de un nodo. Se resuelven al
// ejecutarlo, con la partición que se vigila.
const (
	RoleLeader     = "leader"     // la líder de la partición
	RoleFollower   = "follower"   // la primera réplica del ISR que no es la líder
	RoleFollower2  = "follower2"  // la segunda réplica del ISR que no es la líder
	RoleSpare      = "spare"      // el primer nodo que no es réplica
	RoleController = "controller" // el controlador activo
	RoleFollowers  = "followers"  // en partition, todas las réplicas menos la líder, separadas por comas
	roleRest       = "rest"       // en partition, los nodos que no están en el otro grupo
)

var roles = []string{RoleLeader, RoleFollower, RoleFollower2, RoleSpare, RoleController}

// Scenario es una lista de pasos que se ejecutan en orden.
type Scenario struct {
	Steps []Step
	names map[string]bool // definidos con name
}

// ParseScenario lee un escenario: un paso por línea, con comentarios desde «#».
//
//	wait 10s                  no hace nada durante ese tiempo
//	name old leader           llama old al nodo que ahora es la líder
//	kill X | stop X | cont X | restart X
//	pause X 5s                stop, 5 s y cont
//	partition X,Y | Z,rest    corta la red entre los dos grupos
//	cut X->Y                  corta las llamadas de X a Y y sus respuestas
//	delay X->Y 200ms          retrasa cada envío
//	drop X->Y                 pierde las respuestas de Y a X
//	heal                      deshace todos los cambios en la red
//
// X e Y son un nodo (n1…), un papel (leader, follower, follower2, spare,
// controller), un nombre dado con name o, en la red, uno de clients. En
// partition valen además followers, todas las réplicas menos la líder, y rest,
// los demás nodos.
func ParseScenario(text string, size int, clients ...string) (*Scenario, error) {
	s := &Scenario{names: map[string]bool{}}
	known := func(name string, net bool) bool {
		for i := range size {
			if name == fmt.Sprintf("n%d", i+1) {
				return true
			}
		}
		return slices.Contains(roles, name) || s.names[name] || net && slices.Contains(clients, name)
	}
	for i, raw := range strings.Split(text, "\n") {
		line, _, _ := strings.Cut(raw, "#")
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		st := Step{Line: i + 1, Text: strings.Join(f, " "), action: f[0]}
		args := f[1:]
		bad := func(want string) error { return fmt.Errorf("línea %d: %q: se esperaba %q", i+1, st.Text, want) }
		// check comprueba que cada nombre de la lista se puede resolver.
		check := func(net bool, names ...string) error {
			for _, n := range names {
				if !known(n, net) {
					return fmt.Errorf("no hay ningún nodo ni papel %q", n)
				}
			}
			return nil
		}
		var err error
		switch st.action {
		case "wait":
			if len(args) != 1 {
				return nil, bad("wait 10s")
			}
			st.d, err = positive(args[0])
		case "name":
			if len(args) != 2 {
				return nil, bad("name old leader")
			}
			if err = check(false, args[1]); err == nil && (known(args[0], true) || args[0] == roleRest || args[0] == RoleFollowers) {
				err = fmt.Errorf("el nombre %q ya está en uso", args[0])
			}
			st.a, st.b = args[:1], args[1:]
			s.names[args[0]] = true
		case "kill", "stop", "cont", "restart":
			if len(args) != 1 {
				return nil, bad(st.action + " n2")
			}
			st.a, err = args, check(false, args[0])
		case "pause":
			if len(args) != 2 {
				return nil, bad("pause n3 5s")
			}
			st.a = args[:1]
			if err = check(false, args[0]); err == nil {
				st.d, err = positive(args[1])
			}
		case "partition":
			left, right, ok := strings.Cut(strings.Join(args, ""), "|")
			if !ok || left == "" || right == "" {
				return nil, bad("partition n1,n2 | n3,n4,n5")
			}
			st.a, st.b = strings.Split(left, ","), strings.Split(right, ",")
			if slices.Contains(st.a, roleRest) && slices.Contains(st.b, roleRest) {
				return nil, fmt.Errorf("línea %d: rest solo puede estar en un grupo", i+1)
			}
			group := func(n string) bool { return n == roleRest || n == RoleFollowers }
			err = check(true, slices.DeleteFunc(slices.Concat(st.a, st.b), group)...)
		case "cut", "delay", "drop":
			n := 1
			if st.action == "delay" {
				n = 2
			}
			if len(args) != n {
				return nil, bad(map[string]string{"cut": "cut n1->n2", "drop": "drop n1->n2",
					"delay": "delay n1->n2 200ms"}[st.action])
			}
			from, to, ok := strings.Cut(args[0], "->")
			if !ok {
				return nil, bad(st.action + " n1->n2")
			}
			st.a, st.b = []string{from}, []string{to}
			if err = errors.Join(check(true, from), check(false, to)); err == nil && n == 2 {
				st.d, err = positive(args[1])
			}
		case "heal":
			if len(args) != 0 {
				return nil, bad("heal")
			}
		default:
			return nil, fmt.Errorf("línea %d: acción desconocida %q", i+1, st.action)
		}
		if err != nil {
			return nil, fmt.Errorf("línea %d: %w", i+1, err)
		}
		s.Steps = append(s.Steps, st)
	}
	return s, nil
}

func positive(s string) (time.Duration, error) {
	d, err := time.ParseDuration(s)
	if err == nil && d <= 0 {
		err = fmt.Errorf("la duración %s no es positiva", s)
	}
	return d, err
}
