// Package replica coordina las réplicas locales de las particiones: quién es
// la líder, con qué época, y cuándo un lote escrito queda confirmado.
//
// Un lote queda confirmado cuando lo tienen todas las réplicas del ISR (el
// conjunto de réplicas sincronizadas): ese límite es el high watermark, y solo
// lo mueve la réplica líder.
package replica

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

var (
	// ErrUnknownTopicOrPartition: el tema o la partición no existen en este
	// nodo. Se traduce a ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION.
	ErrUnknownTopicOrPartition = errors.New("tema o partición desconocidos")
	// ErrNotLeader: este nodo tiene la partición, pero no es su líder. Se
	// traduce a ERROR_CODE_NOT_LEADER.
	ErrNotLeader = errors.New("este nodo no es la líder de la partición")
	// ErrNotEnoughReplicas: el ISR tiene menos réplicas que el mínimo y no se
	// ha escrito nada. Se traduce a ERROR_CODE_NOT_ENOUGH_REPLICAS.
	ErrNotEnoughReplicas = errors.New("el ISR no alcanza el mínimo de réplicas")
	// ErrUnconfirmed: el lote se escribió en esta réplica, pero ya no se puede
	// saber si quedará confirmado. Se traduce a ERROR_CODE_REQUEST_TIMED_OUT,
	// el código de «pudo tener efecto».
	ErrUnconfirmed = errors.New("lote escrito sin confirmar")
)

// Manager da la réplica local de cada partición.
type Manager interface {
	// Get devuelve la réplica líder de la partición en este nodo, o
	// ErrUnknownTopicOrPartition o ErrNotLeader.
	Get(topic string, partition int32) (*Partition, error)
}

// LeaderConfig describe la réplica líder de una partición.
type LeaderConfig struct {
	Node     string   // identificador de este nodo
	Epoch    int32    // época de líder con la que escribe
	Replicas []string // réplicas asignadas a la partición, incluida esta
	ISR      []string // réplicas sincronizadas, incluida esta
	// MinISR es cuántas réplicas debe tener el ISR para aceptar una escritura
	// que espera a todas (AppendCommitted) y para confirmar lo escrito. Un
	// valor menor que 1 equivale a 1.
	MinISR int
	// CaughtUp, si no es nil, se llama cuando una réplica fuera del ISR pide
	// desde un offset que le permite volver, para no esperar a la siguiente
	// revisión. No debe bloquear.
	CaughtUp func()
}

// Partition es la réplica líder local de una partición durante una época. Al
// dejar de liderar, o al cambiar la época, se retira y no vuelve a usarse.
type Partition struct {
	log storage.Log
	cfg LeaderConfig

	// writing la toman las escrituras en modo lectura y retire en modo
	// escritura: al terminar retire, ninguna escritura de esta época sigue en
	// marcha y el log puede pasar a otro dueño.
	writing sync.RWMutex

	mu  sync.Mutex // protege lo que sigue
	isr []string
	// joining son las réplicas que esta líder ha pedido añadir al ISR y cuya
	// petición no se sabe todavía si se aplicó. Cuentan para confirmar como
	// las del ISR: el controlador ya puede elegirlas.
	joining   []string
	retired   bool
	followers map[string]followerState // por identificador de nodo
	now       func() time.Time         // reloj; nil es time.Now
	// checkedSince es la primera vez que se revisó el ISR en esta época: una
	// seguidora que aún no ha pedido nada cuenta su retraso desde ahí.
	checkedSince time.Time
	// epochStart es el LEO al empezar esta época: lo que una réplica debe
	// haber copiado, como mínimo, para volver al ISR.
	epochStart int64

	gone chan struct{} // se cierra al retirarse
}

// NewLeader crea la réplica líder de una partición sin seguidoras: un lote
// queda confirmado al escribirse.
func NewLeader(log storage.Log, leaderEpoch int32) *Partition {
	return NewReplicatedLeader(log, LeaderConfig{Epoch: leaderEpoch, Replicas: []string{""}, ISR: []string{""}})
}

// NewReplicatedLeader crea la réplica líder de una partición con seguidoras.
func NewReplicatedLeader(log storage.Log, cfg LeaderConfig) *Partition {
	return &Partition{log: log, cfg: cfg, isr: slices.Clone(cfg.ISR), gone: make(chan struct{}),
		epochStart: log.LogEndOffset()}
}

// Log es el log local de la réplica, para leer.
func (p *Partition) Log() storage.Log { return p.log }

// LeaderEpoch es la época de líder con la que se escriben los lotes.
func (p *Partition) LeaderEpoch() int32 { return p.cfg.Epoch }

// EndOffsetForEpoch responde a una seguidora que pregunta dónde termina en
// esta líder su última época (storage.Log.EndOffsetForEpoch). Una época
// mayor que la de esta líder solo puede venir de una líder posterior: esta ya
// no lo es y responde ErrNotLeader, igual que tras retirarse.
func (p *Partition) EndOffsetForEpoch(epoch int32) (int32, int64, error) {
	if epoch > p.cfg.Epoch {
		return 0, 0, fmt.Errorf("%w: la seguidora tiene la época %d y esta réplica lidera la %d", ErrNotLeader, epoch, p.cfg.Epoch)
	}
	p.mu.Lock()
	retired := p.retired
	p.mu.Unlock()
	if retired {
		return 0, 0, fmt.Errorf("%w: la época %d ya terminó", ErrNotLeader, p.cfg.Epoch)
	}
	e, end := p.log.EndOffsetForEpoch(epoch)
	return e, end, nil
}

// Append escribe un lote recibido de un productor y devuelve el offset de su
// primer registro en cuanto está en el log de esta réplica. No espera a las
// seguidoras: si esta réplica cae antes de que lo copien, el lote se pierde.
//
// Los errores del lote son los de storage.Log.AppendAsLeader (record.ErrCorrupt,
// record.ErrInvalid y storage.ErrOutOfOrderSequence), y no escriben nada. Un
// reintento de un lote que ya está en el log devuelve el offset base del
// original con storage.ErrDuplicateSequence, también sin escribir. Si la
// réplica ya no es la líder, ErrNotLeader, también sin escribir. Si el
// contexto vence con el lote ya entregado al escritor, el resultado es
// indeterminado: puede haberse escrito.
func (p *Partition) Append(ctx context.Context, batch []byte) (int64, error) {
	p.writing.RLock()
	defer p.writing.RUnlock()
	select {
	case <-p.gone:
		return 0, ErrNotLeader
	default:
	}
	base, err := p.log.AppendAsLeader(ctx, batch, p.cfg.Epoch)
	if errors.Is(err, storage.ErrDuplicateSequence) {
		return base, err
	}
	if err != nil {
		return 0, err
	}
	// Si el ISR es solo esta réplica, el lote ya está confirmado.
	return base, p.advance()
}

// AppendCommitted escribe un lote y espera a que lo tengan todas las réplicas
// del ISR, que son al menos MinISR. Devuelve el offset de su primer registro.
//
// Con menos réplicas que MinISR en el ISR devuelve ErrNotEnoughReplicas sin
// escribir. Una vez escrito, si vence el contexto devuelve su error y, si la
// réplica deja de ser la líder, ErrUnconfirmed: en los dos casos el lote está
// en el log y puede acabar confirmado o no.
//
// Un reintento de un lote que ya está en el log espera, igual que el
// original, a que esté confirmado, y entonces devuelve el offset base del
// original con storage.ErrDuplicateSequence: responder antes daría por
// confirmado un lote que la líder podría perder.
func (p *Partition) AppendCommitted(ctx context.Context, batch []byte) (int64, error) {
	if n := p.isrSize(); n < p.cfg.MinISR {
		return 0, fmt.Errorf("%w: hay %d y hacen falta %d", ErrNotEnoughReplicas, n, p.cfg.MinISR)
	}
	base, err := p.Append(ctx, batch)
	duplicate := errors.Is(err, storage.ErrDuplicateSequence)
	if err != nil && !duplicate {
		return 0, err
	}
	h, err := record.ParseHeader(batch) // ya validado: solo para saber cuántos registros tiene
	if err != nil {
		return 0, err
	}
	end := base + int64(h.LastOffsetDelta) + 1
	for {
		// El canal antes de mirar el high watermark: si avanza entre las dos
		// cosas, el canal ya está cerrado y la espera no se lo pierde.
		advanced := p.log.HighWatermarkAdvanced()
		done, err := p.committed(end)
		if err != nil {
			return 0, fmt.Errorf("lote en %d: %w", base, err)
		}
		if done && duplicate {
			return base, storage.ErrDuplicateSequence
		}
		if done {
			return base, nil
		}
		select {
		case <-advanced:
		case <-p.gone:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// committed indica si todo lo anterior a end está confirmado. Después de
// retirarse no se puede saber: el high watermark del log ya lo mueve otra
// época, y en esos offsets puede haber otros registros.
func (p *Partition) committed(end int64) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.retired {
		return false, fmt.Errorf("%w: esta réplica dejó de ser la líder", ErrUnconfirmed)
	}
	return p.log.HighWatermark() >= end, nil
}

func (p *Partition) isrSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.isr)
}

// setISR adopta el ISR de una imagen de metadatos nueva. Sin una réplica
// rezagada, el high watermark puede avanzar en el acto.
func (p *Partition) setISR(isr []string) error {
	now := p.clock()
	p.mu.Lock()
	for _, id := range isr {
		if st, ok := p.followers[id]; ok && !slices.Contains(p.isr, id) {
			st.admitted = now
			p.followers[id] = st
		}
	}
	if !sameMembers(isr, p.isr) {
		p.joining = nil // la imagen ya recoge el resultado de la petición
	}
	p.isr = slices.Clone(isr)
	p.mu.Unlock()
	return p.advance()
}

// clock es la hora según el reloj de la réplica.
func (p *Partition) clock() time.Time {
	if p.now != nil {
		return p.now()
	}
	return time.Now()
}

// advance lleva el high watermark al menor LEO del ISR y de las réplicas que
// esta líder ha pedido añadir: entre que el controlador aplica la petición y la
// imagen llega aquí, una de ellas puede ser elegida, y debe tener todo lo
// confirmado. Una réplica del ISR
// que todavía no ha pedido nada en esta época puede no tener lo último, así
// que mientras falte alguna no avanza. Tampoco avanza con el ISR por debajo
// del mínimo: lo confirmado tiene siempre ese número de copias, o todas las de
// la partición si son menos. Un valor menor que el actual se ignora: el high
// watermark no retrocede.
func (p *Partition) advance() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.retired || len(p.isr) < min(p.cfg.MinISR, len(p.cfg.Replicas)) {
		return nil
	}
	hw := p.log.LogEndOffset()
	for _, id := range slices.Concat(p.isr, p.joining) {
		if id == p.cfg.Node {
			continue
		}
		st, ok := p.followers[id]
		if !ok {
			return nil
		}
		hw = min(hw, st.leo)
	}
	if err := p.log.SetHighWatermark(hw); err != nil {
		return fmt.Errorf("fijar el high watermark en %d: %w", hw, err)
	}
	return nil
}

// retire termina la época de esta réplica: espera a las escrituras en marcha,
// rechaza las siguientes y despierta a quien esperaba una confirmación.
// Después, nadie mueve el log ni su high watermark por cuenta de esta época.
// Con p nil no hace nada.
func (p *Partition) retire() {
	if p == nil {
		return
	}
	p.writing.Lock()
	defer p.writing.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.retired {
		p.retired = true
		close(p.gone)
	}
}

// CheckLeaderEpoch aplica a una petición de cliente la regla de épocas: una
// época menor que la de esta líder viene de metadatos atrasados
// (ErrFencedLeaderEpoch); una mayor, de una líder posterior que este nodo aún
// no conoce (ErrNotLeader). Una época 0 o negativa es que el cliente no la
// envió, y no se comprueba: los temas empiezan en la época 1.
func (p *Partition) CheckLeaderEpoch(epoch int32) error {
	switch {
	case epoch <= 0:
		return nil
	case epoch < p.cfg.Epoch:
		return fmt.Errorf("%w: la petición trae la época %d y esta réplica lidera la %d", ErrFencedLeaderEpoch, epoch, p.cfg.Epoch)
	case epoch > p.cfg.Epoch:
		return fmt.Errorf("%w: la petición trae la época %d y esta réplica lidera la %d", ErrNotLeader, epoch, p.cfg.Epoch)
	}
	return nil
}

// isrSnapshot devuelve una copia del ISR con el que confirma esta líder.
func (p *Partition) isrSnapshot() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.isr)
}
