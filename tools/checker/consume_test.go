package main

import (
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alinadelanoval/bitacora/tools/history"
)

// at añade un evento de grupo del miembro m en el instante us.
func (h *hist) at(us int64, op, m string, off int64, result string) *hist {
	e := history.Entry{Op: op, Group: "g", Member: m, ElapsedUs: us, Result: result}
	if op == history.OpRead {
		e.Reader = m
	}
	if off >= 0 {
		e.Offset = history.Int64(off)
	}
	return h.add(e)
}

func (h *hist) acquire(us int64, m string) *hist { return h.at(us, history.OpAcquire, m, -1, "") }
func (h *hist) release(us int64, m string) *hist { return h.at(us, history.OpRelease, m, -1, "") }
func (h *hist) reads(us int64, m string, off int64) *hist {
	return h.at(us, history.OpRead, m, off, "")
}
func (h *hist) commit(us int64, m string, next int64, result string) *hist {
	return h.at(us, history.OpCommit, m, next, result)
}

func (h *hist) watermark(us int64, epoch int32, hw int64) *hist {
	return h.add(history.Entry{Op: history.OpWatermark, ElapsedUs: us, LeaderEpoch: history.Int32(epoch), HighWatermark: history.Int64(hw)})
}

func TestCheckI06_ResumedPosition_ComparedWithTheCommit(t *testing.T) {
	const ok, unknown, fail = history.ResultOK, history.ResultIndeterminate, history.ResultFail
	// Un miembro lee del 0 al 7, confirma y muere; otro recibe la partición a los
	// 100 µs.
	resume := func(from int64, commits func(*hist)) *hist {
		h := (&hist{}).acquire(1, "c1")
		for off := range int64(8) {
			h.reads(2, "c1", off)
		}
		commits(h)
		return h.release(90, "c1").acquire(100, "c2").reads(110, "c2", from)
	}
	for _, tc := range []struct {
		name string
		h    *hist
		want string
		kind []string
	}{
		{"desde lo confirmado", resume(5, func(h *hist) { h.commit(10, "c1", 5, ok) }), Verified, nil},
		{"más atrás", resume(3, func(h *hist) { h.commit(10, "c1", 5, ok) }), Violated, []string{"position_lost"}},
		{"más adelante", resume(6, func(h *hist) { h.commit(10, "c1", 5, ok) }), Violated, []string{"silent_reset"}},
		{"vale el mayor, no el último", resume(5, func(h *hist) { h.commit(10, "c1", 5, ok).commit(20, "c1", 2, ok) }), Verified, nil},
		{"una rechazada no cuenta", resume(8, func(h *hist) { h.commit(10, "c1", 5, ok).commit(20, "c1", 8, fail) }), Violated, []string{"silent_reset"}},
		{"una indeterminada pudo guardarse", resume(8, func(h *hist) { h.commit(10, "c1", 5, ok).commit(20, "c1", 8, unknown) }), Verified, nil},
		{"o no", resume(5, func(h *hist) { h.commit(10, "c1", 5, ok).commit(20, "c1", 8, unknown) }), Verified, nil},
		{"vuelta atrás explícita", resume(1, func(h *hist) { h.commit(10, "c1", 5, ok).at(95, history.OpReset, "", 1, ok) }), Verified, nil},
		{"sin progreso", resume(0, func(*hist) {}), NotEvaluable, nil},
		{"seguido, y confirma lo leído", resume(0, func(h *hist) { h.commit(1, "c1", 0, ok) }).reads(111, "c2", 1).commit(112, "c2", 2, ok), Verified, nil},
		{"se salta registros", (&hist{}).acquire(1, "c1").reads(2, "c1", 0).reads(3, "c1", 5), Violated, []string{"skipped_records"}},
		{"relee al recibirla otra vez", (&hist{}).acquire(1, "c1").reads(2, "c1", 7).release(3, "c1").commit(4, "c0", 9, ok).acquire(5, "c1").reads(6, "c1", 9), Verified, nil},
		{"vuelve atrás", (&hist{}).acquire(1, "c1").reads(2, "c1", 4).reads(3, "c1", 5).reads(4, "c1", 4), Violated, []string{"nonmonotonic_read"}},
		{"repite el mismo", (&hist{}).acquire(1, "c1").reads(2, "c1", 4).reads(3, "c1", 4), Violated, []string{"nonmonotonic_read"}},
		{"confirma por detrás de lo leído", (&hist{}).acquire(1, "c1").reads(2, "c1", 4).commit(3, "c1", 2, ok), NotEvaluable, nil},
		{"confirma sin haber leído", (&hist{}).acquire(1, "c1").reads(2, "c1", 0).commit(3, "c1", 100, ok), Violated, []string{"commit_ahead"}},
		{"y se rechaza", (&hist{}).acquire(1, "c1").reads(2, "c1", 0).commit(3, "c1", 100, fail), NotEvaluable, nil},
	} {
		t.Run(tc.name, func(t *testing.T) { expect(t, prop(t, tc.h, "I-06"), tc.want, tc.kind...) })
	}
}

func TestCheckI07_PeriodsOfUse_NeverOverlap(t *testing.T) {
	const ok, fail = history.ResultOK, history.ResultFail
	for _, tc := range []struct {
		name string
		h    *hist
		want string
		kind []string
	}{
		{"uno detrás de otro", (&hist{}).acquire(1, "c1").release(5, "c1").acquire(5, "c2"), Verified, nil},
		{"a la vez", (&hist{}).acquire(1, "c1").acquire(4, "c2").release(5, "c1"), Violated, []string{"dual_owner"}},
		{"el mismo miembro reinicia", (&hist{}).acquire(1, "c1").acquire(4, "c1"), Verified, nil},
		{"confirma quien ya no la tiene", (&hist{}).acquire(1, "c1").release(5, "c1").acquire(6, "c2").commit(9, "c1", 3, ok),
			Violated, []string{"stale_commit"}},
		{"lee quien ya no la tiene", (&hist{}).acquire(1, "c1").release(5, "c1").acquire(6, "c2").reads(9, "c1", 3),
			Violated, []string{"foreign_read"}},
		{"termina de leer y nadie la ha recibido", (&hist{}).acquire(1, "c1").release(5, "c1").reads(9, "c1", 3), Verified, nil},
		{"y se rechaza", (&hist{}).acquire(1, "c1").release(5, "c1").acquire(6, "c2").commit(9, "c1", 3, fail), Verified, nil},
		{"orden de escritura distinto del real", (&hist{}).acquire(6, "c2").acquire(1, "c1").release(5, "c1"), Verified, nil},
		{"sin grupos", clean(), NotEvaluable, nil},
	} {
		t.Run(tc.name, func(t *testing.T) { expect(t, prop(t, tc.h, "I-07"), tc.want, tc.kind...) })
	}
	other := (&hist{}).acquire(1, "c1").acquire(2, "c2")
	other.es[1].Partition = 1
	expect(t, prop(t, other, "I-07"), Verified)
}

func TestCheckAI04_Watermark_OnlyGoesBackWithANewLeader(t *testing.T) {
	expect(t, prop(t, (&hist{}).watermark(1, 0, 5).watermark(2, 0, 9).watermark(3, 1, 7).watermark(4, 1, 12), "AI-04"), Verified)
	expect(t, prop(t, (&hist{}).watermark(1, 0, 5).watermark(2, 0, 9).watermark(3, 0, 7), "AI-04"), Violated, "hw_regression")
	// Una líder que se reinicia y conserva la época: baja y se recupera, en esa época o en otra.
	restarted := func() *hist { return (&hist{}).watermark(1, 0, 9).watermark(2, 0, 3).watermark(3, 0, 6) }
	expect(t, prop(t, restarted(), "AI-04"), Violated, "hw_regression", "hw_regression")
	expect(t, prop(t, restarted().watermark(4, 0, 9), "AI-04"), Verified)
	expect(t, prop(t, restarted().watermark(4, 1, 12), "AI-04"), Verified)
	expect(t, prop(t, restarted().watermark(4, 0, 9).watermark(5, 0, 8), "AI-04"), Violated, "hw_regression")
	expect(t, prop(t, clean(), "AI-04"), NotEvaluable)
}

// Cada propiedad de consumo, con un historial guardado que la cumple y otro que
// la viola.
func TestRun_StoredGroupHistories_ReportTheExpectedAnomaly(t *testing.T) {
	for file, kind := range map[string]string{
		"group_clean.ndjson": "", "position_lost.ndjson": "position_lost", "dual_owner.ndjson": "dual_owner",
		"duplicate.ndjson": "duplicate", "hw_regression.ndjson": "hw_regression",
	} {
		var out strings.Builder
		code := run([]string{"-history", filepath.Join("testdata", file)}, &out, io.Discard)
		if want := kind != ""; (code == 1) != want || code == 2 || !strings.Contains(out.String(), kind) {
			t.Errorf("%s: código %d; se esperaba la anomalía %q\n%s", file, code, kind, out.String())
		}
	}
}
