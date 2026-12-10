package record

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"

	"pgregory.net/rapid"
)

func validBatch(t *testing.T) []byte {
	t.Helper()
	b, err := Encode([]Record{{TimestampMs: 1000, Key: []byte("k"), Value: []byte("a")},
		{TimestampMs: 1001, Value: []byte("b")}}, NoProducer)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// resign recalcula el CRC tras cambiar un campo cubierto por él, para que la
// prueba falle por la regla de forma y no por el CRC.
func resign(b []byte) {
	binary.BigEndian.PutUint32(b[17:], crc32.Checksum(b[crcStart:], castagnoli))
}

func TestValidate_EncodedBatch_ReturnsHeader(t *testing.T) {
	h, err := Validate(validBatch(t))
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if h.RecordCount != 2 || h.NextOffset() != 2 {
		t.Fatalf("cabecera: %+v, NextOffset %d", h, h.NextOffset())
	}
}

func TestValidate_EachContractRule_RejectedWithItsError(t *testing.T) {
	cases := []struct {
		name   string
		change func(b []byte) []byte
		want   error
	}{
		{"menos bytes que la cabecera", func(b []byte) []byte { return b[:HeaderSize-1] }, ErrCorrupt},
		{"magic distinto de 2", func(b []byte) []byte { b[16] = 1; return b }, ErrCorrupt},
		{"longitud que no coincide", func(b []byte) []byte { return append(b, 0) }, ErrCorrupt},
		{"CRC que no coincide", func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b }, ErrCorrupt},
		{"sin registros", func(b []byte) []byte {
			binary.BigEndian.PutUint32(b[57:], 0)
			binary.BigEndian.PutUint32(b[23:], 0xffffffff)
			resign(b)
			return b
		}, ErrInvalid},
		{"lastOffsetDelta incoherente", func(b []byte) []byte {
			binary.BigEndian.PutUint32(b[23:], 5)
			resign(b)
			return b
		}, ErrInvalid},
		{"attributes distinto de 0", func(b []byte) []byte {
			binary.BigEndian.PutUint16(b[21:], 1)
			resign(b)
			return b
		}, ErrInvalid},
		{"identidad de productor parcial", func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[43:], 7) // producerId sí, época y secuencia no
			resign(b)
			return b
		}, ErrInvalid},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Validate(c.change(validBatch(t)))
			if !errors.Is(err, c.want) {
				t.Fatalf("Validate = %v, se esperaba %v", err, c.want)
			}
		})
	}
}

func TestValidate_CompleteProducerIdentity_Accepted(t *testing.T) {
	b, err := Encode([]Record{{Value: []byte("a")}}, Producer{ID: 7, Epoch: 0, BaseSequence: 0})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Validate(b); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestSetBaseOffsetAndLeaderEpoch_BatchStaysValid(t *testing.T) {
	b := validBatch(t)
	SetBaseOffset(b, 1_000_000)
	SetLeaderEpoch(b, 9)
	h, err := Validate(b)
	if err != nil {
		t.Fatalf("Validate tras cambiar offset y época: %v", err)
	}
	if h.BaseOffset != 1_000_000 || h.PartitionLeaderEpoch != 9 || h.NextOffset() != 1_000_002 {
		t.Fatalf("cabecera: %+v", h)
	}
	_, recs, err := Decode(b)
	if err != nil || recs[0].Offset != 1_000_000 || recs[1].Offset != 1_000_001 {
		t.Fatalf("Decode: %v %+v", err, recs)
	}
}

// genRecords genera registros con clave o valor ausentes (nil) o vacíos,
// marcas de tiempo no decrecientes y contenido arbitrario.
func genRecords(t *rapid.T) []Record {
	n := rapid.IntRange(1, 20).Draw(t, "n")
	ts := rapid.Int64Range(0, 1<<40).Draw(t, "ts")
	optBytes := func(label string) []byte {
		if rapid.Bool().Draw(t, label+"-nil") {
			return nil
		}
		return rapid.SliceOfN(rapid.Byte(), 0, 64).Draw(t, label)
	}
	recs := make([]Record, n)
	for i := range recs {
		ts += rapid.Int64Range(0, 5000).Draw(t, "dt")
		recs[i] = Record{TimestampMs: ts, Key: optBytes("key"), Value: optBytes("value")}
	}
	return recs
}

func genProducer(t *rapid.T) Producer {
	if rapid.Bool().Draw(t, "sin-identidad") {
		return NoProducer
	}
	return Producer{ID: rapid.Int64Min(0).Draw(t, "id"), Epoch: rapid.Int16Min(0).Draw(t, "epoch"),
		BaseSequence: rapid.Int32Min(0).Draw(t, "seq")}
}

func sameBytes(a, b []byte) bool { return (a == nil) == (b == nil) && bytes.Equal(a, b) }

func TestEncodeDecode_RandomBatches_RoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		recs, producer := genRecords(t), genProducer(t)
		base := rapid.Int64Range(0, 1<<50).Draw(t, "base")
		epoch := rapid.Int32Range(-1, 1<<20).Draw(t, "epoch")

		b, err := Encode(recs, producer)
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		SetBaseOffset(b, base)
		SetLeaderEpoch(b, epoch)
		if _, err := Validate(b); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		h, got, err := Decode(b)
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		if h.Producer != producer || h.PartitionLeaderEpoch != epoch || h.NextOffset() != base+int64(len(recs)) {
			t.Fatalf("cabecera %+v para %d registros desde %d", h, len(recs), base)
		}
		if len(got) != len(recs) {
			t.Fatalf("%d registros, esperados %d", len(got), len(recs))
		}
		for i, r := range got {
			w := recs[i]
			if r.Offset != base+int64(i) || r.TimestampMs != w.TimestampMs || !sameBytes(r.Key, w.Key) || !sameBytes(r.Value, w.Value) {
				t.Fatalf("registro %d: %+v, esperado %+v en el offset %d", i, r, w, base+int64(i))
			}
		}
	})
}
