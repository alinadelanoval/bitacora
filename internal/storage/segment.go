package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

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

// parseSegmentFileName devuelve el offset base de un nombre de segmento, o
// false si el nombre no tiene esa forma (20 dígitos y .log).
func parseSegmentFileName(name string) (int64, bool) {
	digits, ok := strings.CutSuffix(name, ".log")
	if !ok || len(digits) != 20 {
		return 0, false
	}
	base, err := strconv.ParseInt(digits, 10, 64)
	return base, err == nil && base >= 0
}

// Segment es un archivo de lotes completos, uno detrás de otro, tal como
// llegan por la red. Solo se añade al final. Lo escribe un único escritor;
// los lectores leen hasta size, que se publica después de cada escritura, así
// que nunca ven un lote a medio escribir.
type Segment struct {
	base    int64
	path    string
	f       *os.File
	index   *offsetIndex
	size    atomic.Int64 // bytes escritos y visibles
	broken  bool         // solo lo toca el escritor
	created time.Time    // para la rotación por edad; solo lo toca el escritor
}

// createSegment crea un segmento vacío y su índice, con una entrada cada
// indexInterval bytes. Falla si el segmento ya existe: para eso está
// openSegment. Si falla, no deja ningún archivo suyo.
func createSegment(dir string, base, indexInterval int64) (*Segment, error) {
	path := filepath.Join(dir, segmentFileName(base))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	ix, err := createIndex(dir, base, indexInterval)
	if err != nil {
		// Un .log sin índice ocuparía el nombre del segmento, y al abrir
		// parecería un segmento que no sigue al anterior.
		f.Close()
		return nil, errors.Join(err, os.Remove(path))
	}
	return &Segment{base: base, path: path, f: f, index: ix}, nil
}

// recovered resume lo que encontró openSegment.
type recovered struct {
	next      int64        // offset siguiente al último lote válido; la base si no hay lotes
	batches   int          // lotes válidos
	truncated int64        // bytes descartados al final del archivo
	epochs    []EpochStart // dónde sube la época dentro del segmento; las negativas las descarta epochCache
}

// openSegment abre un segmento existente, lo recorre lote a lote desde el
// principio y reconstruye su índice.
//
// Con verify (el segmento activo, el único que pudo quedar a medias en una
// caída), comprueba longitud, versión, CRC y que los offsets sigan siendo
// contiguos, y trunca el archivo en el primer lote que no lo cumpla o esté
// incompleto: lo que quedó a medio escribir no se entrega nunca como válido.
// Sin verify (un segmento inactivo, que se cerró completo), solo lee las
// cabeceras, y cualquier incoherencia es un error, no un truncado.
func openSegment(dir string, base, indexInterval int64, verify bool, producers *producerTable) (*Segment, recovered, error) {
	path := filepath.Join(dir, segmentFileName(base))
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, recovered{}, err
	}
	ix, err := rebuildIndex(dir, base, indexInterval)
	if err != nil {
		f.Close()
		return nil, recovered{}, err
	}
	s := &Segment{base: base, path: path, f: f, index: ix}
	rec, err := s.scan(verify, producers)
	if err == nil {
		err = ix.writeAll()
	}
	if err != nil {
		s.close()
		return nil, rec, fmt.Errorf("segmento %s: %w", path, err)
	}
	return s, rec, nil
}

// scan recorre el archivo de forma secuencial, con un búfer grande para que
// la recuperación de un segmento de 1 GB tarde poco. Anota en producers cada
// lote válido de un productor con identidad.
func (s *Segment) scan(verify bool, producers *producerTable) (recovered, error) {
	info, err := s.f.Stat()
	if err != nil {
		return recovered{}, err
	}
	fileSize := info.Size()
	r := bufio.NewReaderSize(io.NewSectionReader(s.f, 0, fileSize), 1<<20)
	rec := recovered{next: s.base}
	var buf []byte
	pos := int64(0)
	for {
		bad := "" // por qué el lote que empieza en pos no vale
		var prefix [lengthPrefix]byte
		if _, err := io.ReadFull(r, prefix[:]); err == io.EOF {
			break // fin exacto entre dos lotes
		} else if err != nil {
			bad = "cabecera incompleta"
		}
		var n int64
		if bad == "" {
			n = int64(int32(binary.BigEndian.Uint32(prefix[8:])))
			if n < record.HeaderSize-lengthPrefix || pos+lengthPrefix+n > fileSize {
				bad = fmt.Sprintf("batchLength %d", n)
			}
		}
		if bad == "" {
			if cap(buf) < lengthPrefix+int(n) {
				buf = make([]byte, lengthPrefix+int(n))
			}
			buf = buf[:lengthPrefix+int(n)]
			copy(buf, prefix[:])
			if _, err := io.ReadFull(r, buf[lengthPrefix:]); err != nil {
				bad = "lote incompleto"
			}
		}
		var h record.Header
		if bad == "" {
			if verify {
				h, err = record.Validate(buf)
			} else {
				h, err = record.ParseHeader(buf)
			}
			switch {
			case err != nil:
				bad = err.Error()
			case h.BaseOffset != rec.next:
				bad = fmt.Sprintf("el lote empieza en %d y se esperaba %d", h.BaseOffset, rec.next)
			}
		}
		if bad != "" {
			if !verify {
				return rec, fmt.Errorf("%w: posición %d: %s", record.ErrCorrupt, pos, bad)
			}
			if err := s.f.Truncate(pos); err != nil {
				return rec, err
			}
			rec.truncated = fileSize - pos
			break
		}
		s.index.add(h.BaseOffset, pos)
		if e := h.PartitionLeaderEpoch; len(rec.epochs) == 0 || e > rec.epochs[len(rec.epochs)-1].Epoch {
			rec.epochs = append(rec.epochs, EpochStart{Epoch: e, StartOffset: h.BaseOffset})
		}
		producers.record(h)
		rec.next = h.NextOffset()
		rec.batches++
		pos += lengthPrefix + n
	}
	s.size.Store(pos)
	return rec, nil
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

// remove borra los archivos del segmento y de su índice. Los descriptores
// siguen abiertos: un lector que ya los tenga puede terminar su lectura.
func (s *Segment) remove() error {
	return errors.Join(os.Remove(s.path), os.Remove(filepath.Join(filepath.Dir(s.path), indexFileName(s.base))))
}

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
