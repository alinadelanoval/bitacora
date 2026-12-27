package controller

import (
	"context"

	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// requestIDMax es la longitud máxima del identificador de una petición de
// identidad: se guarda en los metadatos de todos los nodos.
const requestIDMax = 128

// InitProducerID devuelve un identificador de productor que nadie más tiene ni
// tendrá. Repetir la llamada con el mismo requestID poco después devuelve el
// mismo.
//
// Devuelve ErrInvalidRequest, *metadata.NotControllerError o
// metadata.ErrResultUnknown; en este último caso, reintentar es seguro.
func (c *Controller) InitProducerID(ctx context.Context, requestID string) (int64, error) {
	if requestID == "" || len(requestID) > requestIDMax {
		return 0, ErrInvalidRequest
	}
	if !c.ml.IsController() {
		return 0, c.notController()
	}
	if id, ok := c.ml.Current().ProducerID(requestID); ok {
		return id, nil
	}
	if err := c.ml.Propose(ctx, metadata.AllocateProducerID{RequestID: requestID}); err != nil {
		return 0, err
	}
	id, ok := c.ml.Current().ProducerID(requestID)
	if !ok {
		// Tantas peticiones entraron detrás que esta ya se olvidó.
		return 0, metadata.ErrResultUnknown
	}
	c.logger.Info("identificador de productor asignado", "producer_id", id, "request_id", requestID)
	return id, nil
}
