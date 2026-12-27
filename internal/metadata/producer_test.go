package metadata

import (
	"errors"
	"fmt"
	"testing"
)

func TestFSMApply_AllocateProducerID_OneIDPerRequest(t *testing.T) {
	f := NewFSM()
	for i, r := range []string{"a", "b", "a", "c"} {
		if err := applyAt(t, f, uint64(i+1), AllocateProducerID{RequestID: r}); err != nil {
			t.Fatal(err)
		}
	}
	for r, want := range map[string]int64{"a": 0, "b": 1, "c": 2} {
		if got, ok := f.Current().ProducerID(r); !ok || got != want {
			t.Errorf("identificador de %s = %d, %v; se esperaba %d", r, got, ok, want)
		}
	}
	if err := applyAt(t, f, 5, AllocateProducerID{}); !errors.Is(err, ErrNoRequestID) || f.Current().Index() != 5 {
		t.Errorf("sin petición: %v en el índice %d", err, f.Current().Index())
	}
}

// Una petición olvidada recibe un identificador nuevo, nunca uno ya entregado.
func TestFSMApply_AllocateProducerIDForgottenRequest_GetsAFreshID(t *testing.T) {
	f := NewFSM()
	n := uint64(rememberedProducers + 1)
	for i := range n {
		applyAt(t, f, i+1, AllocateProducerID{RequestID: fmt.Sprint("r", i)})
	}
	old := f.Current()
	if _, ok := old.ProducerID("r0"); ok || len(old.producers) != rememberedProducers {
		t.Fatalf("se recuerdan %d peticiones, r0 incluida: %v", len(old.producers), ok)
	}
	applyAt(t, f, n+1, AllocateProducerID{RequestID: "r0"})
	if got, _ := f.Current().ProducerID("r0"); got != int64(n) {
		t.Errorf("identificador %d; se esperaba %d, el siguiente libre", got, n)
	}
	if _, ok := old.ProducerID("r0"); ok {
		t.Error("la imagen anterior cambió")
	}
}
