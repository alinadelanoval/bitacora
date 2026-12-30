package record

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"
)

// withBody construye un lote con el CRC correcto, count registros en la
// cabecera y body en lugar de los registros.
func withBody(count int32, body []byte) []byte {
	b, _ := Encode([]Record{{TimestampMs: 1000}}, NoProducer)
	b = append(b[:HeaderSize:HeaderSize], body...)
	binary.BigEndian.PutUint32(b[8:], uint32(len(b)-lengthPrefixSize))
	binary.BigEndian.PutUint32(b[23:], uint32(count-1))
	binary.BigEndian.PutUint32(b[57:], uint32(count))
	resign(b)
	return b
}

// El CRC solo dice que los bytes son los que envió el productor. Un lote mal
// construido no puede tumbar a quien lo lee ni hacerle reservar memoria para
// registros que no existen.
func TestDecode_ValidCRCWithMalformedRecords_ReturnsErrCorrupt(t *testing.T) {
	pad := make([]byte, 16)
	for name, b := range map[string][]byte{
		"registro de longitud 0":        withBody(1, pad),
		"longitud que desborda un int":  withBody(1, append(binary.AppendVarint(nil, math.MaxInt64), pad...)),
		"campo que desborda un int":     withBody(1, append([]byte{28, 0, 0, 0}, binary.AppendVarint(nil, math.MaxInt64)...)),
		"más registros de los que hay":  withBody(math.MaxInt32, pad),
		"número de registros negativo":  withBody(-1, pad),
		"offset que no es su posición":  withBody(1, []byte{12, 0, 0, 8, 1, 1, 0}),
		"registro que acaba en el tipo": withBody(1, append([]byte{2}, pad...)[:8]),
	} {
		if _, _, err := Decode(b); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v; se esperaba ErrCorrupt", name, err)
		}
	}
}

func TestValidate_MoreRecordsThanFit_ReturnsErrInvalid(t *testing.T) {
	if _, err := Validate(withBody(math.MaxInt32, make([]byte, 16))); !errors.Is(err, ErrInvalid) {
		t.Fatalf("%v; se esperaba ErrInvalid", err)
	}
}

// Ningún lote que Validate acepta hace fallar a Decode con un panic. La
// longitud y el CRC se corrigen en cada caso para llegar a los registros.
func FuzzDecode_ValidatedBatch_NeverPanics(f *testing.F) {
	b, _ := Encode([]Record{{TimestampMs: 5, Key: []byte("k"), Value: []byte("vv")}, {TimestampMs: 9}}, NoProducer)
	f.Add(b)
	f.Add(withBody(1, make([]byte, 16)))
	f.Add(withBody(math.MaxInt32, make([]byte, 16)))
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) < HeaderSize {
			return
		}
		b = append([]byte(nil), b...)
		b[16] = Magic
		binary.BigEndian.PutUint32(b[8:], uint32(len(b)-lengthPrefixSize))
		resign(b)
		h, err := Validate(b)
		if err != nil {
			return
		}
		if _, recs, err := Decode(b); err == nil && len(recs) != int(h.RecordCount) {
			t.Fatalf("%d registros; la cabecera dice %d", len(recs), h.RecordCount)
		}
	})
}
