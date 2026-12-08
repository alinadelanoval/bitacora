package raft

import "sync"

// CommittedEntry es una entrada confirmada que se entrega a la máquina de
// estados: ya no puede perderse ni cambiar.
type CommittedEntry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// FSM es la máquina de estados que ejecuta los comandos del log.
//
// El nodo llama a Apply desde una sola goroutine, una vez por cada entrada
// confirmada que lleva un comando y en orden de índice, de modo que todos los
// nodos aplican la misma secuencia. Apply debe ser determinista: con el mismo
// estado y la misma entrada, el mismo resultado en todos los nodos. Lo que
// devuelve llega a la llamada a Propose que propuso el comando, si sigue en
// este nodo. Mientras Apply no vuelve, no se aplica nada más, pero el resto
// del nodo sigue votando y replicando.
type FSM interface {
	Apply(e CommittedEntry) any
}

// proposeResult es lo que recibe una llamada a Propose al terminar.
type proposeResult struct {
	resp any
	err  error
}

// applyItem es una entrada confirmada pendiente de aplicar. done, si no es
// nil, es el canal de la llamada a Propose que la propuso; tiene hueco para
// un resultado, así que el aplicador nunca espera al escribir en él.
type applyItem struct {
	entry Entry
	done  chan<- proposeResult
}

// applyQueue pasa las entradas confirmadas de la goroutine del nodo al
// aplicador sin que la primera espere nunca a la segunda: push solo toma un
// mutex durante un append y deja un aviso en un canal de un hueco. Varios
// avisos seguidos se funden en uno, y el aplicador se lleva todo lo que haya.
type applyQueue struct {
	mu     sync.Mutex
	items  []applyItem
	notify chan struct{}
}

func newApplyQueue() *applyQueue {
	return &applyQueue{notify: make(chan struct{}, 1)}
}

// push añade items al final de la cola y avisa al aplicador.
func (q *applyQueue) push(items []applyItem) {
	q.mu.Lock()
	q.items = append(q.items, items...)
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default: // ya hay un aviso sin leer; el aplicador verá también estos
	}
}

// take vacía la cola y devuelve lo que había, en orden.
func (q *applyQueue) take() []applyItem {
	q.mu.Lock()
	defer q.mu.Unlock()
	items := q.items
	q.items = nil
	return items
}

// runApplier es la goroutine del aplicador: la única que llama a la FSM.
// Termina cuando el nodo se detiene.
func (n *Node) runApplier() {
	defer close(n.applierDone)
	for {
		select {
		case <-n.applyQ.notify:
			for _, it := range n.applyQ.take() {
				select {
				case <-n.stopCh:
					return
				default:
				}
				n.applyOne(it)
			}
		case <-n.stopCh:
			return
		}
	}
}

// applyOne aplica una entrada confirmada y entrega el resultado a quien la
// propuso. Las entradas vacías no llegan a la FSM.
func (n *Node) applyOne(it applyItem) {
	var resp any
	if it.entry.Type == EntryCommand {
		resp = n.fsm.Apply(CommittedEntry{Index: it.entry.Index, Term: it.entry.Term, Command: it.entry.Command})
	}
	n.mu.Lock()
	n.status.LastApplied = it.entry.Index
	n.mu.Unlock()
	if it.done != nil {
		it.done <- proposeResult{resp: resp}
	}
}
