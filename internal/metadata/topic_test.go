package metadata

import (
	"errors"
	"reflect"
	"testing"
)

// registerFive registra n1…n5 en las entradas 1 a 5.
func registerFive(t *testing.T, f *FSM) {
	t.Helper()
	for i, n := range []string{"n1", "n2", "n3", "n4", "n5"} {
		if err := applyAt(t, f, uint64(i+1), RegisterBroker{Node: n, Addr: "a-" + n, Incarnation: "i-" + n}); err != nil {
			t.Fatal(err)
		}
	}
}

func pedidos(requestID string) CreateTopic {
	return CreateTopic{RequestID: requestID, Topic: "pedidos", Partitions: []PartitionAssignment{
		{Replicas: []string{"n1", "n2", "n3"}}, {Replicas: []string{"n2", "n3", "n4"}},
	}}
}

func TestFSMApply_CreateTopic_LeaderIsFirstReplicaAndISRIsAllReplicas(t *testing.T) {
	f := NewFSM()
	registerFive(t, f)
	if err := applyAt(t, f, 6, pedidos("r1")); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got, ok := f.Current().Topic("pedidos")
	if !ok {
		t.Fatal("el tema no está en la imagen")
	}
	want := Topic{Name: "pedidos", RequestID: "r1", Created: 6, Partitions: []Partition{
		{Index: 0, Replicas: []string{"n1", "n2", "n3"}, ISR: []string{"n1", "n2", "n3"}, Leader: "n1", LeaderEpoch: 1},
		{Index: 1, Replicas: []string{"n2", "n3", "n4"}, ISR: []string{"n2", "n3", "n4"}, Leader: "n2", LeaderEpoch: 1},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("tema = %+v\nquiero  %+v", got, want)
	}
	if n := f.Current().PartitionCount(); n != 2 {
		t.Errorf("PartitionCount = %d; quiero 2", n)
	}
}

// Una petición cuya respuesta se perdió llega dos veces al log: la segunda
// entrada no crea nada y no es un error.
func TestFSMApply_CreateTopicSameRequestIDTwice_SecondIsANoOp(t *testing.T) {
	f := NewFSM()
	registerFive(t, f)
	applyAt(t, f, 6, pedidos("r1"))
	retry := pedidos("r1")
	retry.Partitions = retry.Partitions[:1] // aunque traiga otra asignación
	if err := applyAt(t, f, 7, retry); err != nil {
		t.Fatalf("Apply del reintento: %v", err)
	}
	got, _ := f.Current().Topic("pedidos")
	if got.Created != 6 || len(got.Partitions) != 2 {
		t.Errorf("tema = %+v; quiero el de la entrada 6, con 2 particiones", got)
	}
	if f.Current().Index() != 7 {
		t.Errorf("Index = %d; quiero 7", f.Current().Index())
	}
}

func TestFSMApply_CreateTopicOtherRequestID_ErrTopicExists(t *testing.T) {
	f := NewFSM()
	registerFive(t, f)
	applyAt(t, f, 6, pedidos("r1"))
	for _, id := range []string{"r2", ""} {
		if err := applyAt(t, f, 7, pedidos(id)); !errors.Is(err, ErrTopicExists) {
			t.Errorf("request_id %q: error = %v; quiero ErrTopicExists", id, err)
		}
	}
}

func TestFSMApply_CreateTopicInvalidAssignment_LeavesImageUnchanged(t *testing.T) {
	cases := map[string][]PartitionAssignment{
		"sin particiones":    nil,
		"partición vacía":    {{Replicas: nil}},
		"nodo repetido":      {{Replicas: []string{"n1", "n1"}}},
		"nodo no registrado": {{Replicas: []string{"n1", "n9"}}},
	}
	for name, parts := range cases {
		f := NewFSM()
		registerFive(t, f)
		err := applyAt(t, f, 6, CreateTopic{RequestID: "r1", Topic: "t", Partitions: parts})
		if !errors.Is(err, ErrInvalidAssignment) {
			t.Errorf("%s: error = %v; quiero ErrInvalidAssignment", name, err)
		}
		if _, ok := f.Current().Topic("t"); ok {
			t.Errorf("%s: el tema se creó", name)
		}
	}
}

func TestImageTopic_ModifyCopy_DoesNotChangeImage(t *testing.T) {
	f := NewFSM()
	registerFive(t, f)
	applyAt(t, f, 6, pedidos("r1"))
	t1, _ := f.Current().Topic("pedidos")
	t1.Partitions[0].ISR[0] = "x"
	all := f.Current().Topics()
	all[0].Partitions[0].Replicas[0] = "y"
	t2, _ := f.Current().Topic("pedidos")
	if t2.Partitions[0].ISR[0] != "n1" || t2.Partitions[0].Replicas[0] != "n1" {
		t.Errorf("la imagen cambió: %+v", t2.Partitions[0])
	}
}

// Los temas y los nodos viven en mapas distintos: cambiar uno no pierde el
// otro.
func TestFSMApply_BrokerChangeAfterTopic_KeepsTopic(t *testing.T) {
	f := NewFSM()
	registerFive(t, f)
	applyAt(t, f, 6, pedidos("r1"))
	applyAt(t, f, 7, UnfenceBroker{Node: "n1", Epoch: 1})
	if _, ok := f.Current().Topic("pedidos"); !ok {
		t.Fatal("el tema desapareció al cambiar un nodo")
	}
	if b := mustBroker(t, f.Current(), "n1"); b.Fenced {
		t.Error("n1 sigue cercado")
	}
}
