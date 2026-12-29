package raft

import (
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Config es la configuración de un nodo.
type Config struct {
	// ID identifica al nodo dentro del grupo.
	ID NodeID
	// Peers son los demás nodos del grupo, sin incluir ID.
	Peers []NodeID
	// Dir es el directorio donde el nodo guarda su estado. Debe existir.
	Dir string
	// ElectionTimeout es el plazo de elección mínimo T. Cada plazo se elige al
	// azar en [T, 2T) para que normalmente venza antes en un solo nodo.
	ElectionTimeout time.Duration
	// HeartbeatInterval es cada cuánto envía latidos el líder. Debe ser
	// bastante menor que ElectionTimeout para que un latido perdido no
	// provoque una elección.
	HeartbeatInterval time.Duration
	// RPCTimeout es lo que se espera la respuesta a cada mensaje enviado.
	RPCTimeout time.Duration
	// MaxAppendEntries es el número máximo de entradas por AppendEntries. Un
	// seguidor muy atrasado se pone al día en varios envíos seguidos.
	MaxAppendEntries int
	// MaxAppendBytes es el tamaño máximo de las entradas de un AppendEntries, y
	// también el de una sola entrada: Propose rechaza un comando que no cabe.
	// Debe quedar por debajo del mensaje más grande que admite el Transport; si
	// no, un seguidor atrasado rechazaría siempre el mismo envío y no se
	// pondría al día nunca.
	MaxAppendBytes int
	// PreVote activa la ronda de pre-voto antes de cada elección. Sin ella, un
	// nodo que vuelve tras quedar aislado fuerza una elección con su término
	// inflado aunque el líder siga funcionando.
	PreVote bool
	// Logger recibe los cambios de papel y de término. Si es nil, se usa
	// slog.Default.
	Logger *slog.Logger
}

// DefaultConfig devuelve la configuración por defecto para el nodo id: plazo de
// elección en [500 ms, 1000 ms), latido cada 50 ms, 100 ms por mensaje, hasta
// 64 entradas y 1 MiB por mensaje (gRPC admite 4 MiB por defecto) y pre-voto
// activado.
func DefaultConfig(id NodeID, peers []NodeID, dir string) Config {
	return Config{
		ID:                id,
		Peers:             peers,
		Dir:               dir,
		ElectionTimeout:   500 * time.Millisecond,
		HeartbeatInterval: 50 * time.Millisecond,
		RPCTimeout:        100 * time.Millisecond,
		MaxAppendEntries:  64,
		MaxAppendBytes:    1 << 20,
		PreVote:           true,
	}
}

// validate comprueba que la configuración es utilizable.
func (c Config) validate() error {
	switch {
	case c.ID == "":
		return errors.New("raft: Config.ID vacío")
	case c.Dir == "":
		return errors.New("raft: Config.Dir vacío")
	case c.ElectionTimeout <= 0 || c.HeartbeatInterval <= 0 || c.RPCTimeout <= 0:
		return errors.New("raft: los plazos deben ser positivos")
	case c.MaxAppendEntries <= 0:
		return errors.New("raft: MaxAppendEntries debe ser positivo")
	case c.MaxAppendBytes <= entryOverhead:
		return fmt.Errorf("raft: MaxAppendBytes debe ser mayor que %d", entryOverhead)
	case c.HeartbeatInterval >= c.ElectionTimeout:
		return errors.New("raft: HeartbeatInterval debe ser menor que ElectionTimeout")
	}
	for _, p := range c.Peers {
		if p == c.ID {
			return errors.New("raft: Config.Peers no debe incluir al propio nodo")
		}
	}
	return nil
}
