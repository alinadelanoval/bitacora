package storage

import "sync/atomic"

// EpochStart dice desde qué offset escribe el log lotes de una época de
// líder.
type EpochStart struct {
	Epoch       int32
	StartOffset int64
}

// epochCache es la caché de épocas de una réplica: la lista, ordenada por
// época y por offset, de dónde empieza cada época en el log. Solo la cambia
// el escritor; los lectores ven siempre una lista completa, porque cada
// cambio publica una copia nueva.
//
// No se guarda en un archivo: Open ya lee la cabecera de cada lote para
// reconstruir el índice, y la caché sale de esa misma lectura, así que
// siempre coincide con lo que hay en disco.
type epochCache struct {
	entries atomic.Pointer[[]EpochStart]
}

func newEpochCache(entries []EpochStart) *epochCache {
	c := &epochCache{}
	c.entries.Store(&entries)
	return c
}

// assign anota que el lote de la época epoch empieza en offset. Solo una
// época mayor que la última abre una entrada nueva: los lotes siguientes de
// la misma época no cambian nada, y uno sin época (negativa) o de una época
// anterior tampoco.
func (c *epochCache) assign(epoch int32, offset int64) {
	cur := *c.entries.Load()
	if epoch < 0 || (len(cur) > 0 && epoch <= cur[len(cur)-1].Epoch) {
		return
	}
	next := make([]EpochStart, len(cur), len(cur)+1)
	copy(next, cur)
	next = append(next, EpochStart{Epoch: epoch, StartOffset: offset})
	c.entries.Store(&next)
}

// truncateFrom quita las épocas que empiezan en offset o después: tras
// truncar el log a offset, sus lotes ya no existen.
func (c *epochCache) truncateFrom(offset int64) {
	cur := *c.entries.Load()
	n := len(cur)
	for n > 0 && cur[n-1].StartOffset >= offset {
		n--
	}
	if n == len(cur) {
		return
	}
	next := append([]EpochStart(nil), cur[:n]...)
	c.entries.Store(&next)
}

// latest es la última época del log, o -1 si no tiene ninguna.
func (c *epochCache) latest() int32 {
	cur := *c.entries.Load()
	if len(cur) == 0 {
		return -1
	}
	return cur[len(cur)-1].Epoch
}

// endOffsetFor implementa Log.EndOffsetForEpoch sobre las entradas cur y el
// LEO leo.
func endOffsetFor(cur []EpochStart, epoch int32, leo int64) (int32, int64) {
	if epoch < 0 || len(cur) == 0 {
		return -1, -1
	}
	if epoch >= cur[len(cur)-1].Epoch {
		return cur[len(cur)-1].Epoch, leo
	}
	// La primera época mayor que la pedida marca dónde termina esta.
	i := 0
	for cur[i].Epoch <= epoch {
		i++
	}
	if i == 0 {
		return epoch, cur[0].StartOffset
	}
	return cur[i-1].Epoch, cur[i].StartOffset
}

// snapshot devuelve las entradas actuales; lo usan las pruebas.
func (c *epochCache) snapshot() []EpochStart {
	return append([]EpochStart(nil), *c.entries.Load()...)
}
