package raft

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

var quietLogger = slog.New(slog.DiscardHandler)

// openTestLog abre (o crea) el log de path y lo cierra al terminar la prueba.
func openTestLog(t *testing.T, path string) *FileLog {
	t.Helper()
	l, err := OpenFileLog(path, quietLogger)
	if err != nil {
		t.Fatalf("OpenFileLog: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

// sampleEntries devuelve las entradas 1 a n: la primera vacía (como la que
// añade un líder al empezar su término) y las demás con un comando.
func sampleEntries(n int) []Entry {
	out := make([]Entry, n)
	for i := range out {
		out[i] = Entry{Index: uint64(i + 1), Term: uint64(1 + i/2), Type: EntryCommand, Command: []byte{byte('a' + i), byte(i)}}
	}
	out[0].Type, out[0].Command = EntryNoop, nil
	return out
}

// encodeLog devuelve los bytes de un archivo de log con las entradas dadas,
// tal como los escribe FileLog.
func encodeLog(entries ...Entry) []byte {
	buf := []byte{fileLogVersion}
	for _, e := range entries {
		buf = appendRecord(buf, e)
	}
	return buf
}

func allEntries(l logStore) []Entry {
	if l.LastIndex() == 0 {
		return nil
	}
	return l.Entries(1, l.LastIndex())
}

func TestFileLog_NewFile_EmptyLogWithVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft-log")
	l := openTestLog(t, path)

	if l.LastIndex() != 0 || l.LastTerm() != 0 {
		t.Fatalf("LastIndex, LastTerm = %d, %d; se esperaba 0, 0", l.LastIndex(), l.LastTerm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, []byte{fileLogVersion}) {
		t.Fatalf("archivo = %v; se esperaba solo el byte de versión", data)
	}
}

func TestFileLog_AppendAndReopen_RestoresEntries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft-log")
	l := openTestLog(t, path)
	want := sampleEntries(5)
	if err := l.Append(want[:2]...); err != nil {
		t.Fatal(err)
	}
	if err := l.Append(want[2:]...); err != nil {
		t.Fatal(err)
	}
	l.Close()

	l2 := openTestLog(t, path)
	if got := allEntries(l2); !reflect.DeepEqual(got, want) {
		t.Fatalf("entradas tras reabrir = %+v; se esperaba %+v", got, want)
	}
	if l2.LastTerm() != 3 {
		t.Fatalf("LastTerm = %d; se esperaba 3", l2.LastTerm())
	}
}

func TestFileLog_Append_DoesNotKeepCallerCommand(t *testing.T) {
	l := openTestLog(t, filepath.Join(t.TempDir(), "raft-log"))
	cmd := []byte("x")
	if err := l.Append(Entry{Index: 1, Term: 1, Command: cmd}); err != nil {
		t.Fatal(err)
	}
	cmd[0] = 'y'
	if got := l.Entries(1, 1)[0].Command; string(got) != "x" {
		t.Fatalf("comando = %q; se esperaba %q", got, "x")
	}
}

func TestFileLog_AppendWithGap_ReturnsErrorAndWritesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft-log")
	l := openTestLog(t, path)
	if err := l.Append(Entry{Index: 2, Term: 1}); err == nil {
		t.Fatal("Append con un hueco no devolvió error")
	}
	if err := l.Append(Entry{Index: 1, Term: 1}); err != nil {
		t.Fatalf("Append tras un rechazo: %v", err)
	}
	if st, _ := os.Stat(path); st.Size() != int64(len(encodeLog(Entry{Index: 1, Term: 1}))) {
		t.Fatalf("tamaño = %d; el rechazo escribió algo", st.Size())
	}
}

func TestFileLog_TruncateFromAndReopen_KeepsPrefixAndNewSuffix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft-log")
	l := openTestLog(t, path)
	if err := l.Append(sampleEntries(6)...); err != nil {
		t.Fatal(err)
	}
	if err := l.TruncateFrom(5); err != nil {
		t.Fatal(err)
	}
	if err := l.Append(Entry{Index: 5, Term: 7, Command: []byte("nueva")}); err != nil {
		t.Fatal(err)
	}
	l.Close()

	l2 := openTestLog(t, path)
	if got, want := termsOf(l2), []uint64{1, 1, 2, 2, 7}; !reflect.DeepEqual(got, want) {
		t.Fatalf("términos = %v; se esperaba %v", got, want)
	}
	if got := l2.Entries(5, 5)[0].Command; string(got) != "nueva" {
		t.Fatalf("comando de la 5 = %q; se esperaba %q", got, "nueva")
	}
}

func TestFileLog_TruncateFromPastEnd_IsNoOp(t *testing.T) {
	l := openTestLog(t, filepath.Join(t.TempDir(), "raft-log"))
	if err := l.Append(sampleEntries(2)...); err != nil {
		t.Fatal(err)
	}
	if err := l.TruncateFrom(3); err != nil {
		t.Fatalf("TruncateFrom(3): %v", err)
	}
	if err := l.TruncateFrom(4); err == nil {
		t.Fatal("TruncateFrom(4) con el log en [1, 2] no devolvió error")
	}
	if l.LastIndex() != 2 {
		t.Fatalf("LastIndex = %d; se esperaba 2", l.LastIndex())
	}
}

// Una caída puede cortar la última escritura en cualquier byte. En todos los
// casos el log se abre con las entradas completas anteriores, el archivo
// queda recortado y se puede seguir escribiendo.
func TestFileLog_TornLastRecordAtEveryByte_RecoversPreviousEntries(t *testing.T) {
	entries := sampleEntries(3)
	full := encodeLog(entries...)
	prefix := len(encodeLog(entries[:2]...))

	for cut := prefix + 1; cut < len(full); cut++ {
		path := filepath.Join(t.TempDir(), "raft-log")
		if err := os.WriteFile(path, full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		l, err := OpenFileLog(path, quietLogger)
		if err != nil {
			t.Fatalf("corte en el byte %d: OpenFileLog: %v", cut, err)
		}
		if got := allEntries(l); !reflect.DeepEqual(got, entries[:2]) {
			t.Fatalf("corte en el byte %d: entradas = %+v", cut, got)
		}
		if st, _ := os.Stat(path); st.Size() != int64(prefix) {
			t.Fatalf("corte en el byte %d: tamaño = %d; se esperaba %d", cut, st.Size(), prefix)
		}
		if err := l.Append(entries[2]); err != nil {
			t.Fatalf("corte en el byte %d: Append tras recuperar: %v", cut, err)
		}
		l.Close()
		if data, _ := os.ReadFile(path); !bytes.Equal(data, full) {
			t.Fatalf("corte en el byte %d: el archivo no quedó igual que sin la caída", cut)
		}
	}
}

func TestFileLog_ZeroFilledTail_IsDiscarded(t *testing.T) {
	entries := sampleEntries(2)
	path := filepath.Join(t.TempDir(), "raft-log")
	data := append(encodeLog(entries...), make([]byte, 100)...)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	l := openTestLog(t, path)
	if got := allEntries(l); !reflect.DeepEqual(got, entries) {
		t.Fatalf("entradas = %+v; se esperaba %+v", got, entries)
	}
	if st, _ := os.Stat(path); st.Size() != int64(len(encodeLog(entries...))) {
		t.Fatalf("tamaño = %d; los ceros no se recortaron", st.Size())
	}
}

// openCorrupt escribe data en un archivo, comprueba que OpenFileLog lo
// rechaza como corrupto sin modificarlo y devuelve el error.
func openCorrupt(t *testing.T, data []byte) *CorruptError {
	t.Helper()
	path := filepath.Join(t.TempDir(), "raft-log")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := OpenFileLog(path, quietLogger)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("OpenFileLog = %v; se esperaba ErrCorrupt", err)
	}
	var ce *CorruptError
	if !errors.As(err, &ce) {
		t.Fatalf("el error %v no es un *CorruptError", err)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(after, data) {
		t.Fatal("el archivo cambió al rechazarlo")
	}
	return ce
}

func TestFileLog_BadChecksumInMiddleRecord_ReturnsErrCorrupt(t *testing.T) {
	entries := sampleEntries(3)
	data := encodeLog(entries...)
	second := len(encodeLog(entries[:1]...))
	data[second+recordHeaderSize+8] ^= 0x01 // un bit del término de la entrada 2

	ce := openCorrupt(t, data)
	if ce.Index != 2 || ce.Offset != int64(second) {
		t.Fatalf("CorruptError en la entrada %d, byte %d; se esperaba la 2, byte %d", ce.Index, ce.Offset, second)
	}
}

// Un último registro completo con el CRC mal puede ser una caída o una
// corrupción; como no se puede distinguir, no se descarta.
func TestFileLog_BadChecksumInLastCompleteRecord_ReturnsErrCorrupt(t *testing.T) {
	data := encodeLog(sampleEntries(3)...)
	data[len(data)-1] ^= 0xff

	if ce := openCorrupt(t, data); ce.Index != 3 {
		t.Fatalf("CorruptError en la entrada %d; se esperaba la 3", ce.Index)
	}
}

func TestFileLog_IndexGap_ReturnsErrCorrupt(t *testing.T) {
	data := encodeLog(Entry{Index: 1, Term: 1}, Entry{Index: 3, Term: 1})
	if ce := openCorrupt(t, data); ce.Index != 2 {
		t.Fatalf("CorruptError en la entrada %d; se esperaba la 2", ce.Index)
	}
}

func TestFileLog_DecreasingTerm_ReturnsErrCorrupt(t *testing.T) {
	data := encodeLog(Entry{Index: 1, Term: 3}, Entry{Index: 2, Term: 2})
	if ce := openCorrupt(t, data); ce.Index != 2 {
		t.Fatalf("CorruptError en la entrada %d; se esperaba la 2", ce.Index)
	}
}

func TestFileLog_ZerosFollowedByData_ReturnsErrCorrupt(t *testing.T) {
	data := append(encodeLog(sampleEntries(1)...), make([]byte, recordHeaderSize)...)
	data = append(data, appendRecord(nil, Entry{Index: 2, Term: 1})...)
	openCorrupt(t, data)
}

func TestFileLog_UnknownVersion_ReturnsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft-log")
	if err := os.WriteFile(path, []byte{fileLogVersion + 1}, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFileLog(path, quietLogger); err == nil {
		t.Fatal("OpenFileLog aceptó una versión desconocida")
	}
}

// Tras un error de escritura no se sabe qué llegó al disco: el log rechaza
// cualquier cambio posterior con el mismo error.
func TestFileLog_WriteError_LogRejectsLaterChanges(t *testing.T) {
	l := openTestLog(t, filepath.Join(t.TempDir(), "raft-log"))
	if err := l.Append(sampleEntries(2)...); err != nil {
		t.Fatal(err)
	}
	l.f.Close() // las escrituras siguientes fallan

	err := l.Append(Entry{Index: 3, Term: 2})
	if err == nil {
		t.Fatal("Append sobre un archivo cerrado no devolvió error")
	}
	if l.LastIndex() != 2 {
		t.Fatalf("LastIndex = %d; la entrada fallida se añadió en memoria", l.LastIndex())
	}
	if err2 := l.TruncateFrom(2); !errors.Is(err2, err) {
		t.Fatalf("TruncateFrom tras el error = %v; se esperaba %v", err2, err)
	}
}
