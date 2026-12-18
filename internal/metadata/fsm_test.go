package metadata

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/raft"
)

// applyAt codifica cmd y lo aplica en f como la entrada index.
func applyAt(t *testing.T, f *FSM, index uint64, cmd Command) error {
	t.Helper()
	b, err := Encode(cmd)
	if err != nil {
		t.Fatalf("Encode(%#v): %v", cmd, err)
	}
	res := f.Apply(raft.CommittedEntry{Index: index, Term: 1, Command: b})
	if res == nil {
		return nil
	}
	return res.(error)
}

func mustBroker(t *testing.T, img *Image, node string) Broker {
	t.Helper()
	b, ok := img.Broker(node)
	if !ok {
		t.Fatalf("imagen %d sin la fila de %s", img.Index(), node)
	}
	return b
}

func TestFSMApply_RegisterBroker_AddsFencedRowWithEntryIndexAsEpoch(t *testing.T) {
	f := NewFSM()
	if err := applyAt(t, f, 12, RegisterBroker{Node: "n4", Addr: "127.0.0.1:9204", Incarnation: "b7e2"}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := Broker{Node: "n4", Addr: "127.0.0.1:9204", Incarnation: "b7e2", Epoch: 12, Fenced: true}
	if got := mustBroker(t, f.Current(), "n4"); got != want {
		t.Errorf("fila = %+v; quiero %+v", got, want)
	}
	if got := f.Current().Index(); got != 12 {
		t.Errorf("Index = %d; quiero 12", got)
	}
}

func TestFSMApply_SameIncarnationRegisteredAgain_KeepsEpoch(t *testing.T) {
	f := NewFSM()
	reg := RegisterBroker{Node: "n4", Addr: "127.0.0.1:9204", Incarnation: "b7e2"}
	applyAt(t, f, 12, reg)
	applyAt(t, f, 13, UnfenceBroker{Node: "n4", Epoch: 12})
	if err := applyAt(t, f, 15, reg); err != nil {
		t.Fatalf("Apply del reintento: %v", err)
	}
	got := mustBroker(t, f.Current(), "n4")
	if got.Epoch != 12 || got.Fenced {
		t.Errorf("fila = %+v; quiero epoch 12 y sin cercar", got)
	}
	if f.Current().Index() != 15 {
		t.Errorf("Index = %d; quiero 15", f.Current().Index())
	}
}

func TestFSMApply_NewIncarnation_NewEpochAndFenced(t *testing.T) {
	f := NewFSM()
	applyAt(t, f, 12, RegisterBroker{Node: "n4", Addr: "a:1", Incarnation: "b7e2"})
	applyAt(t, f, 13, UnfenceBroker{Node: "n4", Epoch: 12})
	applyAt(t, f, 19, RegisterBroker{Node: "n4", Addr: "a:2", Incarnation: "4c91"})
	want := Broker{Node: "n4", Addr: "a:2", Incarnation: "4c91", Epoch: 19, Fenced: true}
	if got := mustBroker(t, f.Current(), "n4"); got != want {
		t.Errorf("fila = %+v; quiero %+v", got, want)
	}
}

func TestFSMApply_FenceAndUnfenceWithCurrentEpoch_ChangeState(t *testing.T) {
	f := NewFSM()
	applyAt(t, f, 12, RegisterBroker{Node: "n4", Addr: "a:1", Incarnation: "b7e2"})
	if err := applyAt(t, f, 13, UnfenceBroker{Node: "n4", Epoch: 12}); err != nil {
		t.Fatalf("Unfence: %v", err)
	}
	if mustBroker(t, f.Current(), "n4").Fenced {
		t.Fatal("tras UnfenceBroker sigue cercado")
	}
	if err := applyAt(t, f, 14, FenceBroker{Node: "n4", Epoch: 12}); err != nil {
		t.Fatalf("Fence: %v", err)
	}
	if !mustBroker(t, f.Current(), "n4").Fenced {
		t.Fatal("tras FenceBroker no está cercado")
	}
}

func TestFSMApply_StaleEpoch_RejectedWithoutChange(t *testing.T) {
	f := NewFSM()
	applyAt(t, f, 12, RegisterBroker{Node: "n4", Addr: "a:1", Incarnation: "b7e2"})
	applyAt(t, f, 19, RegisterBroker{Node: "n4", Addr: "a:2", Incarnation: "4c91"})
	applyAt(t, f, 20, UnfenceBroker{Node: "n4", Epoch: 19})
	before := mustBroker(t, f.Current(), "n4")

	err := applyAt(t, f, 21, FenceBroker{Node: "n4", Epoch: 12})
	if !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("err = %v; quiero ErrStaleEpoch", err)
	}
	if got := mustBroker(t, f.Current(), "n4"); got != before {
		t.Errorf("fila = %+v; quiero sin cambios %+v", got, before)
	}
	if f.Current().Index() != 21 {
		t.Errorf("Index = %d; quiero 21: un comando rechazado también se aplica", f.Current().Index())
	}
}

func TestFSMApply_UnknownBroker_ReturnsErrUnknownBroker(t *testing.T) {
	f := NewFSM()
	if err := applyAt(t, f, 3, FenceBroker{Node: "n9", Epoch: 1}); !errors.Is(err, ErrUnknownBroker) {
		t.Fatalf("err = %v; quiero ErrUnknownBroker", err)
	}
}

func TestFSMApply_Barrier_OnlyAdvancesIndex(t *testing.T) {
	f := NewFSM()
	applyAt(t, f, 1, RegisterBroker{Node: "n1", Addr: "a:1", Incarnation: "x"})
	before := f.Current().Brokers()
	if err := applyAt(t, f, 2, Barrier{}); err != nil {
		t.Fatalf("Barrier: %v", err)
	}
	if !reflect.DeepEqual(f.Current().Brokers(), before) || f.Current().Index() != 2 {
		t.Errorf("imagen = %d %+v; quiero índice 2 y las mismas filas", f.Current().Index(), f.Current().Brokers())
	}
}

func TestFSMApply_UnreadableEntry_StopsApplying(t *testing.T) {
	f := NewFSM()
	applyAt(t, f, 1, RegisterBroker{Node: "n1", Addr: "a:1", Incarnation: "x"})
	res := f.Apply(raft.CommittedEntry{Index: 2, Term: 1, Command: []byte(`{"type":"Futuro","v":1}`)})
	if err, _ := res.(error); !errors.Is(err, ErrUnknownCommand) {
		t.Fatalf("Apply = %v; quiero ErrUnknownCommand", res)
	}
	select {
	case <-f.Failed():
	default:
		t.Fatal("Failed no se cerró")
	}
	if err := applyAt(t, f, 3, FenceBroker{Node: "n1", Epoch: 1}); !errors.Is(err, ErrUnknownCommand) {
		t.Errorf("Apply tras el fallo = %v; quiero el error del fallo", err)
	}
	if f.Current().Index() != 1 {
		t.Errorf("Index = %d; quiero 1: no se aplica nada tras el fallo", f.Current().Index())
	}
	if !errors.Is(f.Err(), ErrUnknownCommand) {
		t.Errorf("Err = %v; quiero ErrUnknownCommand", f.Err())
	}
}

func TestFSMApply_OldImage_NeverChanges(t *testing.T) {
	f := NewFSM()
	applyAt(t, f, 1, RegisterBroker{Node: "n1", Addr: "a:1", Incarnation: "x"})
	old := f.Current()
	applyAt(t, f, 2, UnfenceBroker{Node: "n1", Epoch: 1})
	applyAt(t, f, 3, RegisterBroker{Node: "n2", Addr: "a:2", Incarnation: "y"})
	if old.Index() != 1 || !mustBroker(t, old, "n1").Fenced {
		t.Errorf("la imagen 1 cambió: %d %+v", old.Index(), old.Brokers())
	}
	if _, ok := old.Broker("n2"); ok {
		t.Error("la imagen 1 tiene la fila de n2, añadida después")
	}
}

func TestFSM_SameEntriesInSameOrder_SameImage(t *testing.T) {
	cmds := []Command{
		RegisterBroker{Node: "n1", Addr: "a:1", Incarnation: "x"},
		RegisterBroker{Node: "n2", Addr: "a:2", Incarnation: "y"},
		UnfenceBroker{Node: "n1", Epoch: 1},
		FenceBroker{Node: "n2", Epoch: 7}, // rechazado: epoch obsoleto
		RegisterBroker{Node: "n2", Addr: "a:3", Incarnation: "z"},
		Barrier{},
	}
	build := func() *Image {
		f := NewFSM()
		for i, c := range cmds {
			applyAt(t, f, uint64(i+1), c)
		}
		return f.Current()
	}
	a, b := build(), build()
	if a.Index() != b.Index() || !reflect.DeepEqual(a.Brokers(), b.Brokers()) {
		t.Errorf("imágenes distintas:\n%d %+v\n%d %+v", a.Index(), a.Brokers(), b.Index(), b.Brokers())
	}
}

func TestFSMWatch_SeveralImagesBeforeReading_OneNotice(t *testing.T) {
	f := NewFSM()
	notices := f.Watch(t.Context())

	applyAt(t, f, 1, RegisterBroker{Node: "n1", Addr: "a:1", Incarnation: "x"})
	applyAt(t, f, 2, UnfenceBroker{Node: "n1", Epoch: 1})
	applyAt(t, f, 3, Barrier{})

	select {
	case <-notices:
	default:
		t.Fatal("no hay aviso tras tres imágenes")
	}
	select {
	case <-notices:
		t.Fatal("hay un segundo aviso: los avisos sin leer deben fundirse")
	default:
	}
	if f.Current().Index() != 3 {
		t.Errorf("tras el aviso, Current = %d; quiero 3", f.Current().Index())
	}
}

func TestFSMWatch_TwoReaders_EachGetsItsNotice(t *testing.T) {
	f := NewFSM()
	a, b := f.Watch(t.Context()), f.Watch(t.Context())
	applyAt(t, f, 1, Barrier{})
	for name, ch := range map[string]<-chan struct{}{"a": a, "b": b} {
		select {
		case <-ch:
		default:
			t.Errorf("el lector %s no recibió aviso", name)
		}
	}
}

func TestFSMWatch_ContextCanceled_ClosesChannel(t *testing.T) {
	f := NewFSM()
	ctx, cancel := context.WithCancel(context.Background())
	notices := f.Watch(ctx)
	cancel()
	select {
	case _, ok := <-notices:
		if ok {
			// Un aviso pendiente es posible; el siguiente valor debe ser el cierre.
			if _, ok := <-notices; ok {
				t.Fatal("el canal sigue abierto")
			}
		}
	case <-time.After(time.Second):
		t.Fatal("el canal no se cerró al cancelar ctx")
	}
	applyAt(t, f, 1, Barrier{}) // no debe enviar a un canal cerrado
}
