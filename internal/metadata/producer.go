package metadata

import "slices"

// rememberedProducers es cuántas peticiones de identificador se recuerdan para
// reconocer un reintento. Un reintento llega segundos después de la petición, y
// olvidar una más antigua solo gasta un identificador: el anterior no llegó a
// usarse. Todos los nodos deben usar el mismo valor, porque de él depende la
// imagen que resulta del log.
const rememberedProducers = 1000

// producerRequest es una petición atendida y el identificador que recibió.
type producerRequest struct {
	requestID string
	id        int64
}

// allocateProducer reserva el siguiente identificador para la petición de c, si
// no tiene ya uno.
func allocateProducer(cur *Image, index uint64, c AllocateProducerID) (*Image, error) {
	next := cur.at(index)
	if c.RequestID == "" {
		return next, ErrNoRequestID
	}
	if _, ok := cur.ProducerID(c.RequestID); ok {
		return next, nil
	}
	keep := cur.producers[max(0, len(cur.producers)-rememberedProducers+1):]
	next.producers = append(slices.Clone(keep), producerRequest{c.RequestID, cur.nextProducer})
	next.nextProducer = cur.nextProducer + 1
	return next, nil
}

// ProducerID devuelve el identificador de productor que recibió la petición
// requestID e indica si es una de las que se recuerdan.
func (img *Image) ProducerID(requestID string) (int64, bool) {
	for _, p := range slices.Backward(img.producers) {
		if p.requestID == requestID {
			return p.id, true
		}
	}
	return 0, false
}
