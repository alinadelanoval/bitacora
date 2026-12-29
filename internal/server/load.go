package server

import (
	"context"
	"fmt"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DefaultMaxPendingWrites es el máximo de escrituras en espera por nodo si no
// se indica otro: un punto de partida que la campaña ajusta con la
// sobrecarga (F16).
const DefaultMaxPendingWrites = 500

// writeLimiter acota las escrituras en espera del nodo: las que están dentro
// de Produce, esperando a escribirse o a confirmarse, y las de ACKS_NONE que
// siguen escribiéndose después de responder. Cada una retiene su lote en
// memoria y, con ACKS_ALL, espera a las seguidoras: si la copia se frena, sin
// límite se acumularían sin fin. Por encima del máximo, Produce rechaza antes
// de tocar el log.
type writeLimiter struct {
	max        int64 // 0: sin límite
	pending    atomic.Int64
	rejected   atomic.Int64
	overloaded atomic.Bool // hubo un rechazo y la ocupación aún no ha bajado de resumeAt
}

// acquire admite una escritura si cabe. Quien la recibe llama a release al
// terminar.
func (l *writeLimiter) acquire(ctx context.Context) bool {
	n := l.pending.Add(1)
	if l.max > 0 && n > l.max {
		l.pending.Add(-1)
		l.rejected.Add(1)
		if l.overloaded.CompareAndSwap(false, true) {
			loggerFrom(ctx).Warn("nodo sobrecargado: se rechazan escrituras", "event", "overload_started", "max_pending_writes", l.max)
		}
		return false
	}
	if l.overloaded.Load() && n <= l.resumeAt() && l.overloaded.CompareAndSwap(true, false) {
		loggerFrom(ctx).Info("fin de la sobrecarga", "event", "overload_ended", "pending_writes", n, "rejected_total", l.rejected.Load())
	}
	return true
}

func (l *writeLimiter) release() { l.pending.Add(-1) }

// resumeAt es la ocupación con la que se da por terminada una sobrecarga: el
// 80 % del máximo. Con un solo umbral, un nodo que trabaja en el límite
// anotaría un comienzo y un fin por cada hueco que se libera. Es al menos 1:
// se compara con la ocupación después de admitir una escritura, que nunca es 0.
func (l *writeLimiter) resumeAt() int64 { return max(1, l.max*4/5) }

// errOverloaded es la respuesta a una escritura que no cabe: el estado gRPC
// RESOURCE_EXHAUSTED, que dice que no se ha escrito nada (contrato,
// «Errores»).
func (l *writeLimiter) errOverloaded() error {
	return status.Error(codes.ResourceExhausted,
		fmt.Sprintf("nodo sobrecargado: %d escrituras en espera; no se ha escrito nada", l.max))
}

// SetMaxPendingWrites fija el máximo de escrituras en espera del nodo; 0
// quita el límite. Se llama antes de registrar el servicio.
func (s *LogService) SetMaxPendingWrites(n int) { s.limit.max = int64(n) }

// PendingWrites es el número de escrituras en espera ahora.
func (s *LogService) PendingWrites() int64 { return s.limit.pending.Load() }

// RejectedWrites es el número de escrituras rechazadas por sobrecarga desde
// que se creó el servicio.
func (s *LogService) RejectedWrites() int64 { return s.limit.rejected.Load() }
