package raft

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
)

// Formato del archivo del log:
//
//	[versión: 1 byte]
//	registro, registro, …
//
// Cada registro guarda una entrada:
//
//	[longitud uint32][CRC-32C uint32][índice uint64][término uint64][tipo uint8][comando]
//
// La longitud cuenta los bytes que siguen al CRC, y el CRC (Castagnoli) los
// cubre todos. Los enteros van en big-endian.
const (
	fileLogVersion    = 1
	recordHeaderSize  = 8              // longitud + CRC
	entryFixedSize    = 8 + 8 + 1      // índice + término + tipo
	maxRecordDataSize = 64 << 20       // límite de cordura al leer una longitud
	recordMinDataSize = entryFixedSize // un registro sin comando
	fileLogHeaderSize = int64(1)       // el byte de versión
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// logFileName es el nombre del archivo del log dentro del directorio del nodo.
const logFileName = "raft-log"

// LogPath devuelve la ruta del archivo del log dentro del directorio dir.
func LogPath(dir string) string {
	return filepath.Join(dir, logFileName)
}

// ErrCorrupt indica que el archivo del log contiene un registro completo que
// no se puede aceptar: su CRC no coincide, su longitud es imposible o su
// índice o su término no siguen a los del registro anterior. Una caída durante
// la escritura no produce estos registros, así que pueden ser entradas ya
// confirmadas dañadas en el almacenamiento: el log no se abre y nada se
// descarta.
var ErrCorrupt = errors.New("raft: log corrupto")

// CorruptError describe dónde está el registro que impide abrir el log.
// errors.Is(err, ErrCorrupt) es cierto para todo CorruptError.
type CorruptError struct {
	Path   string // archivo del log
	Index  uint64 // índice que debía tener el registro
	Offset int64  // byte del archivo donde empieza el registro
	Reason string
}

func (e *CorruptError) Error() string {
	return fmt.Sprintf("raft: log corrupto en %s: registro de la entrada %d en el byte %d: %s",
		e.Path, e.Index, e.Offset, e.Reason)
}

func (e *CorruptError) Is(target error) bool { return target == ErrCorrupt }

// FileLog es un log que guarda sus entradas en un único archivo de solo
// añadir y las mantiene también en memoria para leerlas sin E/S.
//
// Append y TruncateFrom vuelven cuando el cambio es duradero (después de
// sincronizar el archivo). Si una escritura o una sincronización falla, el
// FileLog queda inutilizable: todas las operaciones de escritura posteriores
// devuelven el mismo error, porque ya no se sabe qué parte llegó al disco.
// Quien lo use debe detenerse y volver a abrirlo. No es seguro para varias
// goroutines; lo usa solo la goroutine que posee el estado del nodo.
type FileLog struct {
	memLogStore
	path    string
	f       *os.File
	offsets []int64 // offsets[i]: byte donde empieza el registro de la entrada i+1
	size    int64   // tamaño válido del archivo: donde se escribe el siguiente registro
	err     error   // primer error de escritura; si no es nil, el log no admite más cambios
}

// OpenFileLog abre el log guardado en path, o lo crea vacío si el archivo no
// existe. El directorio debe existir.
//
// Al abrir, recorre el archivo entero y comprueba cada registro. Un último
// registro incompleto, o un final del archivo relleno de ceros, es lo que deja
// una caída en mitad de una escritura que nunca se dio por terminada: se
// recorta y se registra un aviso en logger. Cualquier otro registro inválido
// devuelve un error que cumple errors.Is(err, ErrCorrupt), sin modificar el
// archivo. Si logger es nil, se usa slog.Default.
func OpenFileLog(path string, logger *slog.Logger) (*FileLog, error) {
	if logger == nil {
		logger = slog.Default()
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("raft: abrir el log: %w", err)
	}
	l := &FileLog{memLogStore: memLogStore{}, path: path, f: f}
	if err := l.load(logger); err != nil {
		f.Close()
		return nil, err
	}
	return l, nil
}

// load lee el archivo, reconstruye las entradas y los desplazamientos y
// recorta una cola incompleta.
func (l *FileLog) load(logger *slog.Logger) error {
	st, err := l.f.Stat()
	if err != nil {
		return fmt.Errorf("raft: leer el tamaño del log: %w", err)
	}
	if st.Size() == 0 {
		// Archivo nuevo, o creado justo antes de una caída: se escribe la
		// versión y se sincroniza también el directorio, para que la entrada
		// del directorio que apunta al archivo sea duradera.
		if _, err := l.f.WriteAt([]byte{fileLogVersion}, 0); err != nil {
			return fmt.Errorf("raft: escribir la versión del log: %w", err)
		}
		if err := l.f.Sync(); err != nil {
			return fmt.Errorf("raft: sincronizar el log: %w", err)
		}
		if err := syncDir(filepath.Dir(l.path)); err != nil {
			return err
		}
		l.size = fileLogHeaderSize
		return nil
	}

	r := bufio.NewReaderSize(io.NewSectionReader(l.f, 0, st.Size()), 1<<20)
	version, err := r.ReadByte()
	if err != nil {
		return fmt.Errorf("raft: leer la versión del log: %w", err)
	}
	if version != fileLogVersion {
		return fmt.Errorf("raft: versión de log %d no admitida", version)
	}

	off := fileLogHeaderSize
	var header [recordHeaderSize]byte
	for {
		index := l.LastIndex() + 1
		corrupt := func(reason string) error {
			return &CorruptError{Path: l.path, Index: index, Offset: off, Reason: reason}
		}
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if errors.Is(err, io.EOF) {
				break // el archivo termina justo después del último registro
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return l.cutTail(logger, off, st.Size(), "cabecera incompleta")
			}
			return fmt.Errorf("raft: leer el log: %w", err)
		}
		n := binary.BigEndian.Uint32(header[0:4])
		sum := binary.BigEndian.Uint32(header[4:8])

		if n == 0 && sum == 0 {
			// Ceros donde debía empezar un registro: si todo lo que queda
			// son ceros, es espacio que el sistema de archivos asignó sin que
			// llegaran los datos.
			zeros, err := onlyZeros(r)
			if err != nil {
				return fmt.Errorf("raft: leer el log: %w", err)
			}
			if zeros {
				return l.cutTail(logger, off, st.Size(), "final relleno de ceros")
			}
			return corrupt("longitud 0 seguida de datos")
		}
		if int64(n) > st.Size()-off-recordHeaderSize {
			return l.cutTail(logger, off, st.Size(), "registro incompleto")
		}
		if n < recordMinDataSize || n > maxRecordDataSize {
			return corrupt(fmt.Sprintf("longitud %d imposible", n))
		}
		data := make([]byte, n)
		if _, err := io.ReadFull(r, data); err != nil {
			return fmt.Errorf("raft: leer el log: %w", err)
		}
		if crc32.Checksum(data, castagnoli) != sum {
			return corrupt("el CRC no coincide")
		}
		e := decodeEntry(data)
		if e.Index != index {
			return corrupt(fmt.Sprintf("tiene el índice %d", e.Index))
		}
		if e.Term < l.LastTerm() {
			return corrupt(fmt.Sprintf("su término %d es menor que el anterior, %d", e.Term, l.LastTerm()))
		}
		l.entries = append(l.entries, e)
		l.offsets = append(l.offsets, off)
		off += recordHeaderSize + int64(n)
	}
	l.size = off
	return nil
}

// cutTail recorta el archivo en off, donde empieza un registro que una caída
// dejó a medias, y sincroniza el recorte.
func (l *FileLog) cutTail(logger *slog.Logger, off, fileSize int64, reason string) error {
	if err := l.f.Truncate(off); err != nil {
		return fmt.Errorf("raft: recortar la cola del log: %w", err)
	}
	if err := l.f.Sync(); err != nil {
		return fmt.Errorf("raft: sincronizar el log: %w", err)
	}
	logger.Warn("raft: descartada una escritura incompleta al final del log",
		"path", l.path, "offset", off, "bytes", fileSize-off, "reason", reason,
		"last_index", l.LastIndex())
	l.size = off
	return nil
}

// onlyZeros indica si todo lo que queda por leer en r son bytes a cero.
func onlyZeros(r *bufio.Reader) (bool, error) {
	var buf [4096]byte
	for {
		n, err := r.Read(buf[:])
		for _, b := range buf[:n] {
			if b != 0 {
				return false, nil
			}
		}
		if errors.Is(err, io.EOF) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
}

// appendRecord añade a buf el registro de e.
func appendRecord(buf []byte, e Entry) []byte {
	start := len(buf)
	buf = binary.BigEndian.AppendUint32(buf, uint32(entryFixedSize+len(e.Command)))
	buf = binary.BigEndian.AppendUint32(buf, 0) // el CRC se rellena al final
	buf = binary.BigEndian.AppendUint64(buf, e.Index)
	buf = binary.BigEndian.AppendUint64(buf, e.Term)
	buf = append(buf, byte(e.Type))
	buf = append(buf, e.Command...)
	data := buf[start+recordHeaderSize:]
	binary.BigEndian.PutUint32(buf[start+4:], crc32.Checksum(data, castagnoli))
	return buf
}

// decodeEntry interpreta los datos de un registro cuyo CRC ya se comprobó.
func decodeEntry(data []byte) Entry {
	e := Entry{
		Index: binary.BigEndian.Uint64(data[0:8]),
		Term:  binary.BigEndian.Uint64(data[8:16]),
		Type:  EntryType(data[16]),
	}
	if len(data) > entryFixedSize {
		e.Command = data[entryFixedSize:]
	}
	return e
}

// Append añade entries al final y vuelve cuando están en disco: las escribe
// con una sola escritura y sincroniza el archivo una vez. Si devuelve un
// error, las entradas no se añaden y el FileLog queda inutilizable.
func (l *FileLog) Append(entries ...Entry) error {
	if l.err != nil {
		return l.err
	}
	if len(entries) == 0 {
		return nil
	}
	next := l.LastIndex() + 1
	for i, e := range entries {
		if e.Index != next+uint64(i) {
			return fmt.Errorf("raft: entrada con índice %d; se esperaba %d", e.Index, next+uint64(i))
		}
		if entryFixedSize+len(e.Command) > maxRecordDataSize {
			return fmt.Errorf("raft: comando de %d bytes; el máximo es %d", len(e.Command), maxRecordDataSize-entryFixedSize)
		}
	}

	var buf []byte
	offsets := make([]int64, len(entries))
	for i, e := range entries {
		offsets[i] = l.size + int64(len(buf))
		buf = appendRecord(buf, e)
	}
	if _, err := l.f.WriteAt(buf, l.size); err != nil {
		return l.fail(fmt.Errorf("raft: escribir en el log: %w", err))
	}
	if err := l.f.Sync(); err != nil {
		return l.fail(fmt.Errorf("raft: sincronizar el log: %w", err))
	}

	// Las entradas en memoria no comparten el array de quien llama, que
	// puede reutilizar sus comandos después.
	for _, e := range entries {
		e.Command = cloneCommand(e.Command)
		l.entries = append(l.entries, e)
	}
	l.offsets = append(l.offsets, offsets...)
	l.size += int64(len(buf))
	return nil
}

// TruncateFrom borra la entrada index y las posteriores, y vuelve cuando el
// recorte está en disco. Con index igual a LastIndex()+1 no hace nada. Si
// devuelve un error de E/S, el FileLog queda inutilizable.
func (l *FileLog) TruncateFrom(index uint64) error {
	if l.err != nil {
		return l.err
	}
	if index < 1 || index > l.LastIndex()+1 {
		return fmt.Errorf("raft: no se puede truncar desde %d con el log en [1, %d]", index, l.LastIndex())
	}
	if index == l.LastIndex()+1 {
		return nil
	}
	off := l.offsets[index-1]
	if err := l.f.Truncate(off); err != nil {
		return l.fail(fmt.Errorf("raft: recortar el log: %w", err))
	}
	if err := l.f.Sync(); err != nil {
		return l.fail(fmt.Errorf("raft: sincronizar el log: %w", err))
	}
	if err := l.memLogStore.TruncateFrom(index); err != nil {
		return err
	}
	l.offsets = l.offsets[:index-1]
	l.size = off
	return nil
}

// fail guarda el primer error de escritura y lo devuelve.
func (l *FileLog) fail(err error) error {
	l.err = err
	return err
}

// Close cierra el archivo. Después de Close el FileLog no se puede usar.
func (l *FileLog) Close() error {
	if l.err == nil {
		l.err = errors.New("raft: log cerrado")
	}
	return l.f.Close()
}

func cloneCommand(c []byte) []byte {
	if c == nil {
		return nil
	}
	return append([]byte(nil), c...)
}
