package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// identities da a un productor idempotente su identidad y numera sus lotes
// por partición (docs/contract.md, «Formato de lote»: baseSequence es la
// secuencia del primer registro). La líder recuerda los últimos lotes de
// cada productor y descarta un reintento con la misma secuencia, así que
// reenviar un lote cuyo resultado se desconoce no lo duplica.
//
// Cada partición usa una identidad y avanza su secuencia lote a lote. Como
// hay como mucho un lote en vuelo por partición, el siguiente se numera
// cuando el anterior ya terminó. Si un lote termina sin escribirse seguro,
// su secuencia se devuelve; si termina sin saberse si se escribió, o la
// líder responde OUT_OF_ORDER_SEQUENCE, la partición deja de usar esa
// identidad: el lote siguiente no podría distinguirse de él. Entonces usa la
// identidad más reciente del productor, o pide una nueva si era esa.
type identities struct {
	meta *metadataCache

	mu      sync.Mutex
	current *producerID // la última obtenida; nil hasta el primer lote
	parts   map[topicPartition]*sequence
}

type producerID struct {
	id    int64
	epoch int16
}

// sequence es la numeración de una partición con una identidad.
type sequence struct {
	pid    producerID
	next   int32
	broken bool // la partición debe pasar a otra identidad
}

func newIdentities(meta *metadataCache) *identities {
	return &identities{meta: meta, parts: map[topicPartition]*sequence{}}
}

// reserve devuelve la identidad y la secuencia del lote de n registros que
// va a enviarse a tp, y avanza la secuencia de la partición.
func (s *identities) reserve(ctx context.Context, tp topicPartition, n int) (record.Producer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seq := s.parts[tp]
	if seq == nil || seq.broken {
		if s.current == nil || (seq != nil && seq.pid == *s.current) {
			pid, err := s.initProducerID(ctx)
			if err != nil {
				return record.Producer{}, err
			}
			s.current = &pid
		}
		// La identidad actual no tiene lotes en esta partición: empieza en 0.
		seq = &sequence{pid: *s.current}
		s.parts[tp] = seq
	}
	p := record.Producer{ID: seq.pid.id, Epoch: seq.pid.epoch, BaseSequence: seq.next}
	seq.next = addSequence(seq.next, int32(n))
	return p, nil
}

// finish anota cómo terminó el lote p de tp: escrito, rechazado sin
// escribirse (su secuencia vuelve a usarse) o sin saber si se escribió, o
// rechazado por la secuencia (la partición cambia de identidad).
func (s *identities) finish(tp topicPartition, p record.Producer, outcome batchOutcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seq := s.parts[tp]
	if seq == nil || seq.pid.id != p.ID {
		return
	}
	switch outcome {
	case outcomeNotWritten:
		seq.next = p.BaseSequence
	case outcomeUnknown:
		seq.broken = true
	}
}

type batchOutcome int

const (
	outcomeWritten    batchOutcome = iota
	outcomeNotWritten              // seguro que no está en el log
	outcomeUnknown                 // puede estar en el log, o la líder no acepta su secuencia
)

// initProducerID pide una identidad al último nodo que respondió, a los nodos
// conocidos y a las semillas, en ese orden, con el mismo request_id: la
// petición es idempotente, así que repetirla en otro nodo no gasta otra
// identidad. Mientras quedan otros, cada nodo tiene como mucho la mitad del
// plazo que queda (nodeContext).
func (s *identities) initProducerID(ctx context.Context) (producerID, error) {
	b := make([]byte, 16)
	rand.Read(b)
	req := &pb.InitProducerIdRequest{RequestId: "pid-" + hex.EncodeToString(b)}
	var lastErr error
	targets := s.meta.anyTargets()
	for i, addr := range targets {
		conn, err := s.meta.conns.get(addr)
		if err != nil {
			lastErr = err
			continue
		}
		nctx, cancel := nodeContext(ctx, i == len(targets)-1)
		resp, err := pb.NewAdminClient(conn).InitProducerId(nctx, req)
		cancel()
		if code := status.Code(err); code == codes.Unimplemented || code == codes.PermissionDenied {
			// La implementación no da identidades (perfil básico) o no a este token.
			return producerID{}, fmt.Errorf("InitProducerId: %w", err)
		}
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				break
			}
			continue
		}
		s.meta.answeredBy(addr)
		if err := check("InitProducerId", resp.GetError()); err != nil {
			return producerID{}, err
		}
		if resp.GetProducerId() < 0 || resp.GetProducerEpoch() < 0 || resp.GetProducerEpoch() > math.MaxInt16 {
			return producerID{}, fmt.Errorf("InitProducerId: identidad no válida %d/%d",
				resp.GetProducerId(), resp.GetProducerEpoch())
		}
		return producerID{id: resp.GetProducerId(), epoch: int16(resp.GetProducerEpoch())}, nil
	}
	if lastErr == nil {
		lastErr = errors.New("sin semillas")
	}
	return producerID{}, fmt.Errorf("InitProducerId: ningún nodo respondió: %w", lastErr)
}

// addSequence suma n a una secuencia, que vuelve a 0 después de
// math.MaxInt32, como en la líder.
func addSequence(seq, n int32) int32 {
	return int32((int64(seq) + int64(n)) % (math.MaxInt32 + 1))
}
