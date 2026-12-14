package storage

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"
)

// indexEntrySize: cada entrada del archivo .index son dos uint32 big-endian,
// el offset relativo a la base del segmento y la posición en su archivo.
const indexEntrySize = 8

func indexFileName(base int64) string { return fmt.Sprintf("%020d.index", base) }

type indexEntry struct {
	rel uint32 // offset del primer registro del lote, menos la base del segmento
	pos uint32 // posición del lote en el archivo del segmento
}

// offsetIndex es el índice disperso de un segmento: una entrada cada
// interval bytes de lotes, como mínimo. Encontrar el lote de un offset es una
// búsqueda binaria en el índice y, desde la entrada encontrada, recorrer como
// mucho interval bytes del segmento.
//
// Solo lo escribe el escritor del log. Los lectores leen la lista publicada
// con atomic.Pointer: el escritor solo añade entradas por detrás de las que
// un lector puede ver, así que la parte publicada nunca cambia bajo sus pies.
//
// El archivo .index es una copia para la recuperación, que podrá usarlo o
// reconstruirlo desde el segmento. Por eso un fallo al escribirlo no hace
// fallar la escritura del lote: lo que manda es la lista en memoria.
type offsetIndex struct {
	base     int64
	interval int64
	f        *os.File
	entries  atomic.Pointer[[]indexEntry]
	own      []indexEntry // la lista del escritor; la publicada es un prefijo
	lastPos  int64        // posición de la última entrada; -1 si no hay
	fileErr  error        // primer fallo al escribir el archivo
}

func createIndex(dir string, base, interval int64) (*offsetIndex, error) {
	return newIndex(dir, base, interval, os.O_EXCL)
}

// rebuildIndex abre el índice de un segmento existente vacío, para
// reconstruirlo desde el segmento: lo que hubiera en el archivo se descarta.
func rebuildIndex(dir string, base, interval int64) (*offsetIndex, error) {
	return newIndex(dir, base, interval, os.O_TRUNC)
}

func newIndex(dir string, base, interval int64, flag int) (*offsetIndex, error) {
	f, err := os.OpenFile(filepath.Join(dir, indexFileName(base)), os.O_RDWR|os.O_CREATE|flag, 0o644)
	if err != nil {
		return nil, err
	}
	ix := &offsetIndex{base: base, interval: interval, f: f, lastPos: -1}
	empty := []indexEntry{} // nunca un puntero a ix.own: el escritor reasigna ese campo
	ix.entries.Store(&empty)
	return ix, nil
}

// maybeAdd indexa el lote que empieza en pos con offset base offset, si es el
// primero o si desde la última entrada se han escrito al menos interval bytes,
// y copia la entrada nueva en el archivo.
func (ix *offsetIndex) maybeAdd(offset, pos int64) {
	if !ix.add(offset, pos) || ix.fileErr != nil {
		return
	}
	e := ix.own[len(ix.own)-1]
	var buf [indexEntrySize]byte
	binary.BigEndian.PutUint32(buf[0:], e.rel)
	binary.BigEndian.PutUint32(buf[4:], e.pos)
	_, ix.fileErr = ix.f.WriteAt(buf[:], int64(len(ix.own)-1)*indexEntrySize)
}

// add hace lo mismo solo en memoria y dice si añadió una entrada. La
// recuperación lo usa para reconstruir el índice y escribe el archivo de una
// vez al final, con writeAll.
func (ix *offsetIndex) add(offset, pos int64) bool {
	if ix.lastPos >= 0 && pos-ix.lastPos < ix.interval {
		return false
	}
	ix.own = append(ix.own, indexEntry{rel: uint32(offset - ix.base), pos: uint32(pos)})
	published := ix.own // copia de la cabecera: longitud y arreglo de este momento
	ix.entries.Store(&published)
	ix.lastPos = pos
	return true
}

// writeAll sustituye el contenido del archivo por las entradas en memoria.
func (ix *offsetIndex) writeAll() error {
	buf := make([]byte, len(ix.own)*indexEntrySize)
	for i, e := range ix.own {
		binary.BigEndian.PutUint32(buf[i*indexEntrySize:], e.rel)
		binary.BigEndian.PutUint32(buf[i*indexEntrySize+4:], e.pos)
	}
	if err := ix.f.Truncate(0); err != nil {
		return err
	}
	_, err := ix.f.WriteAt(buf, 0)
	return err
}

// lookup devuelve la posición desde la que buscar el lote que contiene
// offset: la de la última entrada con offset menor o igual, o 0.
func (ix *offsetIndex) lookup(offset int64) int64 {
	entries := *ix.entries.Load()
	rel := offset - ix.base
	i := sort.Search(len(entries), func(i int) bool { return int64(entries[i].rel) > rel })
	if i == 0 {
		return 0
	}
	return int64(entries[i-1].pos)
}

// truncate quita las entradas de lotes que empiezan en pos o después. Es
// raro (solo al truncar el log), así que copia la lista en vez de recortarla:
// un lector puede estar usando la anterior.
func (ix *offsetIndex) truncate(pos int64) {
	kept := make([]indexEntry, 0, len(ix.own))
	for _, e := range ix.own {
		if int64(e.pos) < pos {
			kept = append(kept, e)
		}
	}
	ix.own = kept
	published := ix.own
	ix.entries.Store(&published)
	ix.lastPos = -1
	if n := len(kept); n > 0 {
		ix.lastPos = int64(kept[n-1].pos)
	}
	if ix.fileErr == nil {
		ix.fileErr = ix.f.Truncate(int64(len(kept)) * indexEntrySize)
	}
}

func (ix *offsetIndex) close() error { return ix.f.Close() }
