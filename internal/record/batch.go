package record

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// ErrInvalid indica un lote bien formado que incumple una regla del contrato
// (docs/contract.md, «Formato del lote»). Se traduce a
// ERROR_CODE_INVALID_REQUEST; ErrCorrupt, a ERROR_CODE_CORRUPT_MESSAGE.
var ErrInvalid = errors.New("lote inválido")

// Validate comprueba un lote completo antes de escribirlo, con las dos
// familias de reglas del contrato. Primero las de integridad (ErrCorrupt):
// versión, longitud y CRC. Después las de forma (ErrInvalid): al menos un
// registro y no más de los que caben, lastOffsetDelta = recordCount - 1, attributes = 0 e identidad de
// productor completa o ausente. No decodifica los registros.
func Validate(data []byte) (Header, error) {
	h, err := ParseHeader(data)
	if err != nil {
		return h, err
	}
	if h.Magic != Magic {
		return h, fmt.Errorf("%w: magic %d", ErrCorrupt, h.Magic)
	}
	if lengthPrefixSize+int(h.BatchLength) != len(data) {
		return h, fmt.Errorf("%w: batchLength %d y %d bytes", ErrCorrupt, h.BatchLength, len(data))
	}
	if got := crc32.Checksum(data[crcStart:], castagnoli); got != h.CRC {
		return h, fmt.Errorf("%w: CRC guardado %08x y calculado %08x", ErrCorrupt, h.CRC, got)
	}
	switch {
	case h.RecordCount < 1:
		return h, fmt.Errorf("%w: recordCount %d", ErrInvalid, h.RecordCount)
	case !fits(h.RecordCount, len(data)-HeaderSize):
		return h, fmt.Errorf("%w: recordCount %d en %d bytes", ErrInvalid, h.RecordCount, len(data)-HeaderSize)
	case h.LastOffsetDelta != h.RecordCount-1:
		return h, fmt.Errorf("%w: lastOffsetDelta %d con recordCount %d", ErrInvalid, h.LastOffsetDelta, h.RecordCount)
	case h.Attributes != 0:
		return h, fmt.Errorf("%w: attributes %d", ErrInvalid, h.Attributes)
	}
	p := h.Producer
	none := p.ID == -1 && p.Epoch == -1 && p.BaseSequence == -1
	some := p.ID == -1 || p.Epoch == -1 || p.BaseSequence == -1
	if some && !none {
		return h, fmt.Errorf("%w: identidad de productor parcial %+v", ErrInvalid, p)
	}
	return h, nil
}

// NextOffset es el offset que sigue al último registro del lote.
func (h Header) NextOffset() int64 { return h.BaseOffset + int64(h.LastOffsetDelta) + 1 }

// SetBaseOffset escribe el offset base de un lote, en su sitio. El campo va
// antes de los bytes que cubre el CRC, así que el lote sigue siendo válido.
func SetBaseOffset(data []byte, base int64) {
	binary.BigEndian.PutUint64(data[0:], uint64(base))
}

// SetLeaderEpoch escribe la época de la líder que asignó los offsets, en su
// sitio. Tampoco está cubierto por el CRC.
func SetLeaderEpoch(data []byte, epoch int32) {
	binary.BigEndian.PutUint32(data[12:], uint32(epoch))
}
