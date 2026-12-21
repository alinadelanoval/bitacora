// Package replica coordina las réplicas locales de las particiones: quién es
// la líder, con qué época, y cuándo un lote escrito queda confirmado.
//
// Por ahora cada partición tiene una única réplica, la líder, y un lote queda
// confirmado en cuanto se escribe (high watermark = LEO). La replicación a
// seguidoras y el conjunto de réplicas sincronizadas cambiarán este paquete,
// no a quien lo usa: los servicios gRPC solo ven Manager y Partition.
package replica

import (
	"context"
	"errors"
	"fmt"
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
)

// Manager da la réplica local de cada partición.
type Manager interface {
	// Get devuelve la réplica líder de la partición en este nodo, o
	// ErrUnknownTopicOrPartition o ErrNotLeader.
	Get(topic string, partition int32) (*Partition, error)
}

// Partition es la réplica líder local de una partición.
type Partition struct {
	log   storage.Log
	epoch int32

	// Copia de las seguidoras (followers.go): se crean con la primera petición.
	mu        sync.Mutex
	followers map[string]followerState // por identificador de nodo
	now       func() time.Time         // reloj; nil es time.Now
}

// NewLeader crea la réplica líder de una partición sobre su log, con la época
// de líder vigente.
func NewLeader(log storage.Log, leaderEpoch int32) *Partition {
	return &Partition{log: log, epoch: leaderEpoch}
}

// Log es el log local de la réplica, para leer.
func (p *Partition) Log() storage.Log { return p.log }

// LeaderEpoch es la época de líder con la que se escriben los lotes.
func (p *Partition) LeaderEpoch() int32 { return p.epoch }

// Append escribe un lote recibido de un productor y devuelve el offset de su
// primer registro, ya confirmado: sin seguidoras, el high watermark avanza
// hasta el final del lote en cuanto se escribe.
//
// Los errores del lote son los de storage.Log.AppendAsLeader (record.ErrCorrupt
// y record.ErrInvalid), y no escriben nada. Si el contexto vence con el lote
// ya entregado al escritor, el resultado es indeterminado: puede haberse
// escrito.
func (p *Partition) Append(ctx context.Context, batch []byte) (int64, error) {
	base, err := p.log.AppendAsLeader(ctx, batch, p.epoch)
	if err != nil {
		return 0, err
	}
	h, err := record.ParseHeader(batch) // ya validado: solo para saber cuántos registros tiene
	if err != nil {
		return 0, err
	}
	// Con escrituras simultáneas, otra puede haber movido ya el HW más allá:
	// SetHighWatermark ignora un valor menor y el HW nunca retrocede.
	if err := p.log.SetHighWatermark(base + int64(h.LastOffsetDelta) + 1); err != nil {
		return 0, fmt.Errorf("confirmar el lote en %d: %w", base, err)
	}
	return base, nil
}
