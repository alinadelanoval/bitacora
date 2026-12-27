package replica

import (
	"context"
	"errors"
	"testing"

	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

func idempotentBatch(t *testing.T, seq int32, values ...string) []byte {
	t.Helper()
	recs := make([]record.Record, len(values))
	for i, v := range values {
		recs[i] = record.Record{TimestampMs: 1, Value: []byte(v)}
	}
	b, err := record.Encode(recs, record.Producer{ID: 4, Epoch: 0, BaseSequence: seq})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Con ACKS_ALL, el reintento de un lote escrito y aún sin confirmar espera
// como el original y responde ErrDuplicateSequence con su offset cuando lo
// tiene el ISR: antes, la líder podría perderlo y el productor lo daría por
// escrito.
func TestAppendCommitted_RetryOfUnconfirmedBatch_WaitsForCommitThenDuplicate(t *testing.T) {
	p := openNotifying(t, 1)
	if _, err := p.Append(context.Background(), batch(t, "x")); err != nil {
		t.Fatal(err)
	}
	b := idempotentBatch(t, 0, "a", "b")
	original := make(chan appended, 1)
	go func() {
		base, err := p.AppendCommitted(context.Background(), b)
		original <- appended{base, err}
	}()
	eventually(t, func() bool { return p.Log().LogEndOffset() == 3 })
	retry := make(chan appended, 1)
	go func() {
		base, err := p.AppendCommitted(context.Background(), b)
		retry <- appended{base, err}
	}()
	wantPending(t, retry, "reintento con el original sin confirmar")
	fetchFrom(t, p, "n2", 3)
	fetchFrom(t, p, "n3", 3)
	if r := result(t, original); r.err != nil || r.base != 1 {
		t.Fatalf("original: %+v; se esperaba offset 1", r)
	}
	if r := result(t, retry); !errors.Is(r.err, storage.ErrDuplicateSequence) || r.base != 1 {
		t.Fatalf("reintento: %+v; se esperaba offset 1 con ErrDuplicateSequence", r)
	}
	if leo := p.Log().LogEndOffset(); leo != 3 {
		t.Fatalf("LEO %d; el reintento se escribió", leo)
	}
}

// Con ACKS_LEADER, el reintento responde en el acto con el offset original, y
// un hueco se rechaza sin escribir.
func TestAppend_RetryAndGap_DuplicateAtOnceAndOutOfOrder(t *testing.T) {
	p := openNotifying(t, 1)
	b := idempotentBatch(t, 0, "a")
	if base, err := p.Append(context.Background(), b); err != nil || base != 0 {
		t.Fatalf("original: %d, %v", base, err)
	}
	if base, err := p.Append(context.Background(), b); !errors.Is(err, storage.ErrDuplicateSequence) || base != 0 {
		t.Fatalf("reintento: %d, %v; se esperaba 0 con ErrDuplicateSequence", base, err)
	}
	if _, err := p.Append(context.Background(), idempotentBatch(t, 3, "z")); !errors.Is(err, storage.ErrOutOfOrderSequence) {
		t.Fatalf("hueco: %v; se esperaba ErrOutOfOrderSequence", err)
	}
	if _, err := p.AppendCommitted(context.Background(), idempotentBatch(t, 3, "z")); !errors.Is(err, storage.ErrOutOfOrderSequence) {
		t.Fatalf("hueco con ACKS_ALL: %v; se esperaba ErrOutOfOrderSequence", err)
	}
	if leo := p.Log().LogEndOffset(); leo != 1 {
		t.Fatalf("LEO %d; se esperaba 1", leo)
	}
}

// Si la réplica deja de ser la líder mientras el reintento espera la
// confirmación, el resultado es indeterminado, como el del original.
func TestAppendCommitted_RetryWhenRetired_Unconfirmed(t *testing.T) {
	p := openNotifying(t, 1)
	b := idempotentBatch(t, 0, "a")
	if _, err := p.Append(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	retry := make(chan appended, 1)
	go func() {
		base, err := p.AppendCommitted(context.Background(), b)
		retry <- appended{base, err}
	}()
	wantPending(t, retry, "reintento sin confirmar")
	p.retire()
	if r := result(t, retry); !errors.Is(r.err, ErrUnconfirmed) {
		t.Fatalf("reintento tras retirarse: %+v; se esperaba ErrUnconfirmed", r)
	}
}
