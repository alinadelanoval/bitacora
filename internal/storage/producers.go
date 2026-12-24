package storage

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/alinadelanoval/bitacora/internal/record"
)

// ProducerWindow es cuántos lotes recientes de cada productor recuerda el log
// para reconocer un reintento: los mismos que Kafka, y los que puede tener en
// vuelo un productor que los envía por partición de uno en uno con margen.
const ProducerWindow = 5

var (
	// ErrDuplicateSequence: el lote ya está en el log; no se ha escrito otra
	// vez. AppendAsLeader devuelve con él el offset base del original. Se
	// traduce a ERROR_CODE_DUPLICATE_SEQUENCE.
	ErrDuplicateSequence = errors.New("lote repetido")
	// ErrOutOfOrderSequence: la secuencia del lote no es la siguiente de su
	// productor ni la de uno de sus últimos lotes. No se ha escrito nada. Se
	// traduce a ERROR_CODE_OUT_OF_ORDER_SEQUENCE.
	ErrOutOfOrderSequence = errors.New("secuencia fuera de orden")
)

// ProducerBatch es un lote de un productor con identidad, tal como está en el
// log: sus secuencias primera y última y sus offsets.
type ProducerBatch struct {
	FirstSequence, LastSequence int32
	BaseOffset, LastOffset      int64
}

// ProducerState es lo que el log sabe de un productor: la época de sus
// últimos lotes y esos lotes, del más antiguo al más reciente, como mucho
// ProducerWindow.
type ProducerState struct {
	Epoch   int16
	Batches []ProducerBatch
}

// producerTable es el estado de los productores con identidad que han escrito
// en el log. Lo cambia solo el escritor, con cada lote que escribe (de líder o
// de seguidora) y al truncar; Open lo reconstruye con la misma lectura de
// cabeceras que el índice y la caché de épocas, así que siempre coincide con
// lo que hay en disco. Una réplica que pasa a líder ya lo tiene al día.
//
// No olvida productores: cada uno ocupa unos pocos cientos de bytes, y un
// productor nuevo recibe un identificador nuevo (InitProducerId), así que la
// tabla crece con los productores que han escrito, no con los lotes.
type producerTable struct {
	mu   sync.Mutex
	byID map[int64]*ProducerState
}

func newProducerTable() *producerTable {
	return &producerTable{byID: map[int64]*ProducerState{}}
}

// hasIdentity dice si el lote lleva identidad de productor. record.Validate
// ya rechaza una identidad parcial.
func hasIdentity(h record.Header) bool { return h.Producer.ID >= 0 }

// producerBatchOf describe el lote h, ya con sus offsets en el log.
func producerBatchOf(h record.Header) ProducerBatch {
	return ProducerBatch{FirstSequence: h.Producer.BaseSequence,
		LastSequence: addSequence(h.Producer.BaseSequence, h.LastOffsetDelta),
		BaseOffset:   h.BaseOffset, LastOffset: h.BaseOffset + int64(h.LastOffsetDelta)}
}

// addSequence suma n a una secuencia. Como en Kafka, la secuencia vuelve a 0
// después de math.MaxInt32.
func addSequence(seq, n int32) int32 {
	return int32((int64(seq) + int64(n)) % (math.MaxInt32 + 1))
}

// record anota un lote escrito en el log. Un lote de otra época del productor
// empieza un estado nuevo.
func (t *producerTable) record(h record.Header) {
	if !hasIdentity(h) {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.byID[h.Producer.ID]
	if !ok || st.Epoch != h.Producer.Epoch {
		st = &ProducerState{Epoch: h.Producer.Epoch}
		t.byID[h.Producer.ID] = st
	}
	st.Batches = append(st.Batches, producerBatchOf(h))
	if n := len(st.Batches); n > ProducerWindow {
		st.Batches = slices.Delete(st.Batches, 0, n-ProducerWindow)
	}
}

// check decide qué hacer con el lote h de un productor con identidad antes de
// escribirlo:
//
//   - si coincide con uno de sus últimos lotes (mismas secuencias primera y
//     última, misma época), es un reintento: devuelve ese lote y
//     ErrDuplicateSequence;
//   - si su secuencia es la siguiente a la del último lote, se escribe (nil);
//   - si no, ErrOutOfOrderSequence: un hueco, un lote más antiguo que los
//     recordados o uno que solapa a otro. También un lote de una época
//     anterior del productor.
//
// Un productor del que el log no sabe nada, o un lote de una época posterior,
// empieza con cualquier secuencia: el log no tiene ningún lote suyo (o de
// esa época) que el nuevo pueda repetir. Pasa si los anteriores se perdieron
// sin confirmarse.
func (t *producerTable) check(h record.Header) (ProducerBatch, error) {
	p := h.Producer
	if p.Epoch < 0 || p.BaseSequence < 0 {
		return ProducerBatch{}, fmt.Errorf("%w: identidad de productor %+v", record.ErrInvalid, p)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.byID[p.ID]
	switch {
	case !ok || p.Epoch > st.Epoch:
		return ProducerBatch{}, nil
	case p.Epoch < st.Epoch:
		return ProducerBatch{}, fmt.Errorf("%w: el productor %d va por la época %d y el lote es de la %d",
			ErrOutOfOrderSequence, p.ID, st.Epoch, p.Epoch)
	}
	last := addSequence(p.BaseSequence, h.LastOffsetDelta)
	for _, b := range st.Batches {
		if b.FirstSequence == p.BaseSequence && b.LastSequence == last {
			return b, ErrDuplicateSequence
		}
	}
	if want := addSequence(st.Batches[len(st.Batches)-1].LastSequence, 1); p.BaseSequence != want {
		return ProducerBatch{}, fmt.Errorf("%w: el productor %d envía la secuencia %d y se esperaba %d",
			ErrOutOfOrderSequence, p.ID, p.BaseSequence, want)
	}
	return ProducerBatch{}, nil
}

// truncateFrom olvida los lotes que empiezan en offset o después. Un
// productor sin lotes recordados desaparece de la tabla.
func (t *producerTable) truncateFrom(offset int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, st := range t.byID {
		n := len(st.Batches)
		for n > 0 && st.Batches[n-1].BaseOffset >= offset {
			n--
		}
		if n == 0 {
			delete(t.byID, id)
		} else {
			st.Batches = st.Batches[:n]
		}
	}
}

// get devuelve una copia del estado de un productor.
func (t *producerTable) get(id int64) (ProducerState, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.byID[id]
	if !ok {
		return ProducerState{}, false
	}
	return ProducerState{Epoch: st.Epoch, Batches: slices.Clone(st.Batches)}, true
}
