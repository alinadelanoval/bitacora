package raft

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// newDiskNode crea, sin arrancarlo, un nodo de un solo miembro con su log en
// el directorio dir. Devuelve también su FSM y su log, que la prueba cierra.
func newDiskNode(t *testing.T, dir string) (*Node, *recordFSM, *FileLog) {
	t.Helper()
	l, err := OpenFileLog(LogPath(dir), discardLogger)
	if err != nil {
		t.Fatalf("OpenFileLog: %v", err)
	}
	fsm := &recordFSM{}
	cfg := testConfig("n1", nil, dir)
	node, err := NewNode(cfg, fsm, NewMemNetwork().Transport(cfg.ID), NewStateStore(dir), WithLog(l))
	if err != nil {
		l.Close()
		t.Fatalf("NewNode: %v", err)
	}
	return node, fsm, l
}

func TestNode_FileLogRestart_ReappliesCommittedCommands(t *testing.T) {
	dir := t.TempDir()
	node, _, l := newDiskNode(t, dir)
	node.Start()
	waitFor(t, time.Second, "n1 líder", func() bool { return node.Status().Role == Leader })
	for _, cmd := range []string{"a", "b", "c"} {
		if _, err := node.Propose(context.Background(), []byte(cmd)); err != nil {
			t.Fatalf("Propose(%s): %v", cmd, err)
		}
	}
	node.Stop()
	l.Close()

	// El nodo vuelve con el log de disco y, al confirmar su nueva entrada
	// vacía, vuelve a aplicar todo lo anterior en el mismo orden.
	node2, fsm2, l2 := newDiskNode(t, dir)
	defer l2.Close()
	if got := node2.Status().LastIndex; got != 4 {
		t.Fatalf("LastIndex tras reiniciar = %d; se esperaba 4", got)
	}
	node2.Start()
	defer node2.Stop()
	waitFor(t, time.Second, "comandos aplicados de nuevo", func() bool { return len(fsm2.commands()) == 3 })
	if got := fsm2.commands(); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("aplicados tras reiniciar = %v; se esperaba [a b c]", got)
	}
}

func TestNewNode_LogTermAheadOfState_ReturnsError(t *testing.T) {
	dir := t.TempDir()
	l, err := OpenFileLog(LogPath(dir), discardLogger)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.Append(Entry{Index: 1, Term: 3}); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig("n1", nil, dir) // sin estado guardado: término 0
	if _, err := NewNode(cfg, &recordFSM{}, NewMemNetwork().Transport("n1"), NewStateStore(dir), WithLog(l)); err == nil {
		t.Fatal("NewNode aceptó un log con un término mayor que el guardado")
	}
}

// failingLog es un log en memoria cuyas escrituras fallan cuando fail es
// cierto. fail es atómico porque lo cambia la prueba y lo lee la goroutine del
// nodo.
type failingLog struct {
	memLogStore
	fail atomic.Bool
}

var errDiskFull = errors.New("disco lleno")

func (f *failingLog) Append(entries ...Entry) error {
	if f.fail.Load() {
		return errDiskFull
	}
	return f.memLogStore.Append(entries...)
}

func TestNode_LogWriteFails_NodeStopsWithErrStorage(t *testing.T) {
	cfg := testConfig("n1", nil, t.TempDir())
	node, err := NewNode(cfg, &recordFSM{}, NewMemNetwork().Transport(cfg.ID), NewStateStore(cfg.Dir))
	if err != nil {
		t.Fatal(err)
	}
	flog := &failingLog{}
	node.raftLog = flog
	node.Start()
	defer node.Stop()
	// El nodo anuncia que es líder antes de añadir la entrada vacía de su
	// término; hasta que esa entrada está confirmada, un fallo del disco la
	// alcanzaría a ella y no a la propuesta.
	waitFor(t, time.Second, "n1 líder con la entrada vacía confirmada", func() bool {
		s := node.Status()
		return s.Role == Leader && s.CommitIndex >= 1
	})

	flog.fail.Store(true)
	_, err = node.Propose(context.Background(), []byte("x"))
	if !errors.Is(err, ErrStorage) {
		t.Fatalf("Propose = %v; se esperaba ErrStorage", err)
	}
	select {
	case <-node.Done():
	case <-time.After(time.Second):
		t.Fatal("el nodo no se detuvo tras el error de almacenamiento")
	}
	if err := node.Err(); !errors.Is(err, ErrStorage) || !errors.Is(err, errDiskFull) {
		t.Fatalf("Err = %v; se esperaba ErrStorage con la causa", err)
	}
}

func TestNode_StoppedNormally_ErrIsNil(t *testing.T) {
	node := startNode(t, NewMemNetwork(), testConfig("n1", nil, t.TempDir()))
	node.Stop()
	if err := node.Err(); err != nil {
		t.Fatalf("Err tras Stop = %v; se esperaba nil", err)
	}
}

var testIdentity = Identity{Node: "n1", Cluster: "c-1"}

func TestCheckIdentity_EmptyDirWithoutInit_ReturnsErrNoIdentity(t *testing.T) {
	if err := CheckIdentity(t.TempDir(), testIdentity, false); !errors.Is(err, ErrNoIdentity) {
		t.Fatalf("CheckIdentity = %v; se esperaba ErrNoIdentity", err)
	}
}

func TestCheckIdentity_InitThenRestart_Accepts(t *testing.T) {
	dir := t.TempDir()
	if err := CheckIdentity(dir, testIdentity, true); err != nil {
		t.Fatalf("CheckIdentity con init: %v", err)
	}
	if err := CheckIdentity(dir, testIdentity, false); err != nil {
		t.Fatalf("CheckIdentity al reiniciar: %v", err)
	}
	if err := CheckIdentity(dir, testIdentity, true); err != nil {
		t.Fatalf("init sobre la misma identidad: %v", err)
	}
}

func TestCheckIdentity_OtherNodeOrCluster_ReturnsMismatch(t *testing.T) {
	dir := t.TempDir()
	if err := CheckIdentity(dir, testIdentity, true); err != nil {
		t.Fatal(err)
	}
	for _, id := range []Identity{{Node: "n2", Cluster: "c-1"}, {Node: "n1", Cluster: "c-2"}} {
		if err := CheckIdentity(dir, id, true); !errors.Is(err, ErrIdentityMismatch) {
			t.Fatalf("CheckIdentity(%+v) = %v; se esperaba ErrIdentityMismatch", id, err)
		}
	}
}

func TestCheckIdentity_StateWithoutIdentity_RefusesInit(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, stateFileName), []byte(`{"version":1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := CheckIdentity(dir, testIdentity, true); err == nil {
		t.Fatal("CheckIdentity inicializó un directorio que ya tenía estado")
	}
}
