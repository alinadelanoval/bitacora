// Package storage es el log local de cada réplica de una partición: guarda
// los lotes tal como llegan por la red (formato de internal/record), asigna
// los offsets en la líder y los sirve a consumidores y seguidoras.
//
// Lo usan el gestor de réplicas (replicación, ISR y high watermark) y los
// servicios gRPC (Produce, Fetch, ListOffsets). La interfaz se fija al empezar
// la Fase 2 para que las dos cadenas avancen en paralelo: quien la use puede
// programar contra una implementación falsa mientras se construye la real.
package storage

import (
	"context"
	"errors"
)

// Log es el log de una réplica de partición.
//
// Los offsets son contiguos y empiezan en LogStartOffset. Tres posiciones lo
// describen, siempre con LogStartOffset ≤ HighWatermark ≤ LogEndOffset:
//
//   - LogStartOffset: el primer offset disponible (0 mientras no haya
//     retención).
//   - HighWatermark: el límite de lo visible para los consumidores. Lo
//     calcula quien conoce el ISR (en la líder) o lo recibe de la líder (en
//     una seguidora), y lo fija con SetHighWatermark.
//   - LogEndOffset (LEO): el offset que recibirá el siguiente registro.
//
// Cada partición tiene un único escritor; las lecturas no bloquean a las
// escrituras ni ven datos a medio escribir. Toda operación que espera
// respeta la cancelación y el plazo de su contexto.
type Log interface {
	LogStartOffset() int64
	LogEndOffset() int64
	HighWatermark() int64

	// AppendAsLeader añade un lote recibido de un productor: le asigna
	// offsets desde el LEO, le pone la época de la líder y devuelve el offset
	// de su primer registro. Valida el lote con record.Validate y, si no la
	// supera, no escribe nada: record.ErrCorrupt (versión, longitud o CRC) o
	// record.ErrInvalid (una regla de forma del contrato).
	//
	// Un lote con identidad de productor se compara antes con los últimos
	// ProducerWindow lotes de ese productor en el log, en la misma operación
	// que lo escribe: si repite uno, no se escribe y devuelve el offset base
	// del original con ErrDuplicateSequence; si su secuencia no es la
	// siguiente, ErrOutOfOrderSequence sin escribir. Ver producerTable.
	AppendAsLeader(ctx context.Context, batch []byte, leaderEpoch int32) (baseOffset int64, err error)

	// AppendAsFollower añade lotes ya numerados por la líder, sin tocarlos.
	// El primero debe empezar en el LEO (ErrNonContiguous si no) y los
	// siguientes, cada uno donde termina el anterior.
	AppendAsFollower(ctx context.Context, batches []byte) error

	// Read devuelve lotes completos desde el que contiene offset, hasta
	// maxBytes y sin pasar del límite que marca iso. El primer lote puede
	// incluir registros anteriores a offset. Si el primer lote ocupa más que
	// maxBytes, se devuelve igualmente entero, para que un lector nunca se
	// atasque ante un lote grande. Un offset fuera de
	// [LogStartOffset, LogEndOffset] devuelve ErrOffsetOutOfRange; un offset
	// en el límite, un resultado vacío.
	Read(ctx context.Context, offset int64, maxBytes int, iso Isolation) (FetchResult, error)

	// HighWatermarkAdvanced devuelve un canal que se cierra la próxima vez
	// que avance el high watermark, o al cerrar el log. Sirve para esperar
	// datos nuevos sin sondear: quien espera pide el canal antes de leer, de
	// modo que un avance ocurrido entre la lectura y la espera no se pierde.
	HighWatermarkAdvanced() <-chan struct{}

	// SetHighWatermark fija el high watermark. Nunca retrocede ni pasa del
	// LEO: un valor menor que el actual se ignora y uno mayor que el LEO
	// devuelve ErrOffsetOutOfRange.
	SetHighWatermark(hw int64) error

	// TruncateTo descarta los registros desde offset (incluido). Lo usa una
	// seguidora para borrar lo que la líder nueva no tiene. No puede borrar
	// por debajo del high watermark: lo confirmado no se borra.
	TruncateTo(ctx context.Context, offset int64) error

	// LatestEpoch es la época de líder del último lote del log, o -1 si no
	// tiene lotes con época.
	LatestEpoch() int32

	// EndOffsetForEpoch dice dónde termina en este log la época epoch: la
	// época más alta que no pasa de epoch y el offset donde empieza la
	// siguiente. Lo pregunta una seguidora a la líder, con su última época,
	// para saber hasta dónde truncar sin perder lo confirmado:
	//
	//   - epoch negativa, o un log sin épocas: (-1, -1); la seguidora no
	//     puede decidir con esto.
	//   - epoch ≥ LatestEpoch: (LatestEpoch, LEO). Una líder que aún no ha
	//     escrito en su época actual responde como si esa época empezara en
	//     el LEO; quien llama debe rechazar antes una época mayor que la suya.
	//   - epoch menor que la primera del log: (epoch, el offset donde empieza
	//     la primera).
	//   - en otro caso: (la mayor época ≤ epoch, el offset donde empieza la
	//     siguiente).
	EndOffsetForEpoch(epoch int32) (leaderEpoch int32, endOffset int64)

	// Stats son los contadores del log desde que se abrió.
	Stats() Stats

	// Close detiene el escritor y cierra los archivos.
	Close() error
}

// Stats son los contadores de un log desde que se abrió.
type Stats struct {
	// BatchesWritten son los lotes escritos, de líder o de seguidora.
	BatchesWritten int64
	// DuplicatesDropped son los reintentos de un productor con identidad que
	// AppendAsLeader no escribió por repetir un lote del log.
	DuplicatesDropped int64
}

// Isolation decide hasta dónde lee Read.
type Isolation int

const (
	// ReadCommitted lee hasta el high watermark: lo que ven los consumidores.
	ReadCommitted Isolation = iota
	// ReadUncommitted lee hasta el LEO: lo que piden las seguidoras al replicar.
	ReadUncommitted
)

// FetchResult es el resultado de Read.
type FetchResult struct {
	// Batches son lotes completos, concatenados tal como están en disco.
	Batches []byte
	// Las tres posiciones del log en el momento de la lectura.
	LogStartOffset int64
	HighWatermark  int64
	LogEndOffset   int64
}

var (
	// ErrOffsetOutOfRange: el offset está fuera de [LogStartOffset, LogEndOffset].
	// Se traduce a ERROR_CODE_OFFSET_OUT_OF_RANGE.
	ErrOffsetOutOfRange = errors.New("offset fuera de rango")
	// ErrNonContiguous: un lote de una seguidora no empieza donde termina el log.
	ErrNonContiguous = errors.New("lote no contiguo")
	// ErrBelowHighWatermark: se pidió truncar registros ya confirmados.
	ErrBelowHighWatermark = errors.New("truncado por debajo del high watermark")
	// ErrClosed: el log está cerrado.
	ErrClosed = errors.New("log cerrado")
)
