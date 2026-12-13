package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/alinadelanoval/bitacora/internal/record"
)

// lengthPrefix son los bytes que hay que leer de un lote para saber cuánto
// mide: baseOffset (8) y batchLength (4).
const lengthPrefix = 12

// errBroken: una escritura falló y no se pudo deshacer; el segmento ya no
// acepta más lotes, para no dejar un hueco en medio del archivo.
var errBroken = errors.New("segmento inutilizable tras una escritura fallida")

// segmentFileName es el nombre del archivo de un segmento: su offset base con
// 20 dígitos, para que ordenar los nombres sea ordenar los segmentos.
func segmentFileName(base int64) string { return fmt.Sprintf("%020d.log", base) }

// Segment es un archivo de lotes completos, uno detrás de otro, tal como
// llegan por la red. Solo se añade al final. Lo escribe un único escritor;
// los lectores leen hasta size, que se publica después de cada escritura, así
// que nunca ven un lote a medio escribir.
type Segment struct {
	base   int64
	path   string
	f      *os.File
	index  *offsetIndex
	size   atomic.Int64 // bytes escritos y visibles
	broken bool         // solo lo toca el escritor
}

// createSegment crea un segmento vacío y su índice, con una entrada cada
// indexInterval bytes. Falla si los archivos ya existen: reabrir un segmento
// con datos es la recuperación, que todavía no existe.
func createSegment(dir string, base, indexInterval int64) (*Segment, error) {
	path := filepath.Join(dir, segmentFileName(base))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	ix, err := createIndex(dir, base, indexInterval)
	if err != nil {
		f.Close()
		return nil, err
	}
	return &Segment{base: base, path: path, f: f, index: ix}, nil
}

// append escribe un lote al final y devuelve la posición donde empieza. Si la
// escritura falla, devuelve el archivo a su tamaño anterior; si eso también
// falla, el segmento queda inutilizable.
func (s *Segment) append(batch []byte) (int64, error) {
	if s.broken {
		return 0, errBroken
	}
	pos := s.size.Load()
	if _, err := s.f.WriteAt(batch, pos); err != nil {
		if terr := s.f.Truncate(pos); terr != nil {
			s.broken = true
			return 0, fmt.Errorf("%w: %v; al deshacer: %v", errBroken, err, terr)
		}
		return 0, err
	}
	s.size.Store(pos + int64(len(batch)))
	return pos, nil
}

// truncate corta el archivo en pos, que debe ser el principio de un lote, y
// quita del índice los lotes que empezaban allí o después.
func (s *Segment) truncate(pos int64) error {
	if err := s.f.Truncate(pos); err != nil {
		return err
	}
	s.size.Store(pos)
	s.index.truncate(pos)
	return nil
}

func (s *Segment) sync() error { return s.f.Sync() }

func (s *Segment) close() error { return errors.Join(s.f.Close(), s.index.close()) }

// header lee la cabecera del lote que empieza en pos, sin comprobar su CRC.
func (s *Segment) header(pos int64) (record.Header, error) {
	buf := make([]byte, record.HeaderSize)
	if _, err := s.f.ReadAt(buf, pos); err != nil {
		if errors.Is(err, os.ErrClosed) {
			return record.Header{}, ErrClosed
		}
		return record.Header{}, fmt.Errorf("%w: cabecera en la posición %d: %v", record.ErrCorrupt, pos, err)
	}
	h, err := record.ParseHeader(buf)
	if err != nil {
		return h, err
	}
	if h.BatchLength < record.HeaderSize-lengthPrefix {
		return h, fmt.Errorf("%w: batchLength %d en la posición %d", record.ErrCorrupt, h.BatchLength, pos)
	}
	return h, nil
}

// batch lee el lote completo que empieza en pos y comprueba su longitud,
// versión y CRC: lo que se devuelve a un lector está siempre verificado.
func (s *Segment) batch(pos int64, h record.Header) ([]byte, error) {
	buf := make([]byte, lengthPrefix+int(h.BatchLength))
	if _, err := s.f.ReadAt(buf, pos); err != nil {
		if errors.Is(err, os.ErrClosed) {
			return nil, ErrClosed
		}
		return nil, fmt.Errorf("%w: lote en la posición %d: %v", record.ErrCorrupt, pos, err)
	}
	if _, err := record.Validate(buf); err != nil {
		return nil, fmt.Errorf("lote en la posición %d: %w", pos, err)
	}
	return buf, nil
}

// batchEnd es la posición donde termina el lote de cabecera h que empieza en pos.
func batchEnd(pos int64, h record.Header) int64 { return pos + lengthPrefix + int64(h.BatchLength) }
