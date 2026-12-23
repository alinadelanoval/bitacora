package metadata

import (
	"errors"
	"slices"
	"testing"
)

// pedidosCreated deja en f a n1…n5 registrados (entradas 1 a 5) y el tema
// pedidos con p0 = n1, n2, n3 y p1 = n2, n3, n4 (entrada 6).
func pedidosCreated(t *testing.T) *FSM {
	t.Helper()
	f := NewFSM()
	registerFive(t, f)
	if err := applyAt(t, f, 6, pedidos("r1")); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestFSMApply_LeaderChange_NewLeaderAndBothEpochsUp(t *testing.T) {
	f := pedidosCreated(t)
	if err := applyAt(t, f, 7, LeaderChange{Topic: "pedidos", Partition: 0, Leader: "n2", ISR: []string{"n2", "n3"}, LeaderEpoch: 1}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	tp, _ := f.Current().Topic("pedidos")
	p := tp.Partitions[0]
	if p.Leader != "n2" || p.LeaderEpoch != 2 || p.PartitionEpoch != 1 || !slices.Equal(p.ISR, []string{"n2", "n3"}) {
		t.Fatalf("p0 = %+v; se esperaba líder n2, epochs 2 y 1, ISR [n2 n3]", p)
	}
	if !slices.Equal(p.Replicas, []string{"n1", "n2", "n3"}) {
		t.Fatalf("las réplicas cambiaron: %v", p.Replicas)
	}
	if q := tp.Partitions[1]; q.Leader != "n2" || q.LeaderEpoch != 1 {
		t.Fatalf("p1 cambió: %+v", q)
	}
}

func TestFSMApply_LeaderChangeRepeated_SecondIsStaleAndEpochUpOnce(t *testing.T) {
	f := pedidosCreated(t)
	c := LeaderChange{Topic: "pedidos", Partition: 0, Leader: "n2", ISR: []string{"n1", "n2", "n3"}, LeaderEpoch: 1}
	if err := applyAt(t, f, 7, c); err != nil {
		t.Fatal(err)
	}
	if err := applyAt(t, f, 8, c); !errors.Is(err, ErrStaleLeaderEpoch) {
		t.Fatalf("segundo cambio: %v; se esperaba ErrStaleLeaderEpoch", err)
	}
	tp, _ := f.Current().Topic("pedidos")
	if got := tp.Partitions[0].LeaderEpoch; got != 2 {
		t.Fatalf("epoch de líder %d; se esperaba 2", got)
	}
	if f.Current().Index() != 8 {
		t.Fatalf("índice %d; el comando rechazado también avanza la imagen", f.Current().Index())
	}
}

func TestFSMApply_LeaderChangeInvalid_Rejected(t *testing.T) {
	tests := []struct {
		name string
		c    LeaderChange
		want error
	}{
		{"tema desconocido", LeaderChange{Topic: "otro", Leader: "n1", ISR: []string{"n1"}, LeaderEpoch: 1}, ErrUnknownPartition},
		{"partición fuera de rango", LeaderChange{Topic: "pedidos", Partition: 2, Leader: "n1", ISR: []string{"n1"}, LeaderEpoch: 1}, ErrUnknownPartition},
		{"partición negativa", LeaderChange{Topic: "pedidos", Partition: -1, Leader: "n1", ISR: []string{"n1"}, LeaderEpoch: 1}, ErrUnknownPartition},
		{"líder fuera del ISR", LeaderChange{Topic: "pedidos", Leader: "n3", ISR: []string{"n1", "n2"}, LeaderEpoch: 1}, ErrInvalidLeader},
		{"ISR con un nodo que no es réplica", LeaderChange{Topic: "pedidos", Leader: "n1", ISR: []string{"n1", "n5"}, LeaderEpoch: 1}, ErrInvalidLeader},
		{"ISR vacío", LeaderChange{Topic: "pedidos", Leader: "n1", LeaderEpoch: 1}, ErrInvalidLeader},
		{"ISR repetido", LeaderChange{Topic: "pedidos", Leader: "n1", ISR: []string{"n1", "n1"}, LeaderEpoch: 1}, ErrInvalidLeader},
		{"epoch adelantado", LeaderChange{Topic: "pedidos", Leader: "n2", ISR: []string{"n2"}, LeaderEpoch: 3}, ErrStaleLeaderEpoch},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := pedidosCreated(t)
			before, _ := f.Current().Topic("pedidos")
			if err := applyAt(t, f, 7, tt.c); !errors.Is(err, tt.want) {
				t.Fatalf("error %v; se esperaba %v", err, tt.want)
			}
			after, _ := f.Current().Topic("pedidos")
			if after.Partitions[0].Leader != before.Partitions[0].Leader || after.Partitions[0].LeaderEpoch != 1 {
				t.Fatalf("la partición cambió: %+v", after.Partitions[0])
			}
		})
	}
}

func TestFSMApply_LeaderChange_PreviousImageUnchanged(t *testing.T) {
	f := pedidosCreated(t)
	old := f.Current()
	if err := applyAt(t, f, 7, LeaderChange{Topic: "pedidos", Partition: 0, Leader: "n3", ISR: []string{"n3"}, LeaderEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	tp, _ := old.Topic("pedidos")
	if tp.Partitions[0].Leader != "n1" || tp.Partitions[0].LeaderEpoch != 1 {
		t.Fatalf("la imagen 6 cambió: %+v", tp.Partitions[0])
	}
}

func TestEncodeDecode_LeaderChange_RoundTrip(t *testing.T) {
	c := LeaderChange{Topic: "pedidos", Partition: 1, Leader: "n3", ISR: []string{"n3", "n4"}, LeaderEpoch: 2}
	b, err := Encode(c)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	lc, ok := got.(LeaderChange)
	if !ok || lc.Topic != c.Topic || lc.Partition != c.Partition || lc.Leader != c.Leader || lc.LeaderEpoch != c.LeaderEpoch || !slices.Equal(lc.ISR, c.ISR) {
		t.Fatalf("Decode = %#v; se esperaba %#v", got, c)
	}
}

// Una réplica que salió del ISR puede no tener todo lo confirmado: un cambio
// de líder decidido antes de que saliera no la devuelve a él ni la nombra.
func TestFSMApply_LeaderChangeDecidedOnAnOldISR_Rejected(t *testing.T) {
	f := pedidosCreated(t)
	if err := applyAt(t, f, 7, ISRChange{Topic: "pedidos", ISR: []string{"n1", "n2"}, LeaderEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	for i, c := range []LeaderChange{
		{Topic: "pedidos", Leader: "n3", ISR: []string{"n2", "n3"}, LeaderEpoch: 1},
		{Topic: "pedidos", Leader: "n2", ISR: []string{"n1", "n2", "n3"}, LeaderEpoch: 1},
	} {
		if err := applyAt(t, f, uint64(8+i), c); !errors.Is(err, ErrInvalidLeader) {
			t.Fatalf("%+v: %v; se esperaba ErrInvalidLeader", c, err)
		}
	}
}

func TestFSMApply_LeaderChangeWithoutLeader_KeepsTheISR(t *testing.T) {
	f := pedidosCreated(t)
	if err := applyAt(t, f, 7, LeaderChange{Topic: "pedidos", ISR: []string{"n1", "n2", "n3"}, LeaderEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	tp, _ := f.Current().Topic("pedidos")
	if p := tp.Partitions[0]; p.Leader != "" || p.LeaderEpoch != 2 || len(p.ISR) != 3 {
		t.Fatalf("p0 = %+v; se esperaba sin líder, epoch 2 y el mismo ISR", p)
	}
}

func TestFSMApply_ISRChange_OnlyISRAndPartitionEpoch(t *testing.T) {
	f := pedidosCreated(t)
	if err := applyAt(t, f, 7, ISRChange{Topic: "pedidos", ISR: []string{"n1", "n3"}, LeaderEpoch: 1}); err != nil {
		t.Fatal(err)
	}
	tp, _ := f.Current().Topic("pedidos")
	p := tp.Partitions[0]
	if p.Leader != "n1" || p.LeaderEpoch != 1 || p.PartitionEpoch != 1 || !slices.Equal(p.ISR, []string{"n1", "n3"}) {
		t.Fatalf("p0 = %+v; se esperaba líder n1, epochs 1 y 1, ISR [n1 n3]", p)
	}
	// n2 puede volver cuando está disponible; un nodo recién registrado
	// empieza cercado.
	b, _ := f.Current().Broker("n2")
	if err := applyAt(t, f, 8, UnfenceBroker{Node: "n2", Epoch: b.Epoch}); err != nil {
		t.Fatal(err)
	}
	if err := applyAt(t, f, 9, ISRChange{Topic: "pedidos", ISR: []string{"n1", "n2", "n3"}, LeaderEpoch: 1, PartitionEpoch: 1}); err != nil {
		t.Fatal(err)
	}
}

func TestFSMApply_ISRChangeInvalid_Rejected(t *testing.T) {
	tests := []struct {
		name string
		c    ISRChange
		want error
	}{
		{"tema desconocido", ISRChange{Topic: "otro", ISR: []string{"n1"}}, ErrUnknownPartition},
		{"partición fuera de rango", ISRChange{Topic: "pedidos", Partition: 2, ISR: []string{"n1"}}, ErrUnknownPartition},
		{"epoch de líder viejo", ISRChange{Topic: "pedidos", ISR: []string{"n1"}, LeaderEpoch: 1, PartitionEpoch: 2}, ErrStaleLeaderEpoch},
		{"epoch de partición viejo", ISRChange{Topic: "pedidos", ISR: []string{"n1"}, LeaderEpoch: 2, PartitionEpoch: 1}, ErrStalePartitionEpoch},
		{"sin el líder", ISRChange{Topic: "pedidos", ISR: []string{"n2"}, LeaderEpoch: 2, PartitionEpoch: 2}, ErrInvalidISR},
		{"vacío", ISRChange{Topic: "pedidos", LeaderEpoch: 2, PartitionEpoch: 2}, ErrInvalidISR},
		{"repetido", ISRChange{Topic: "pedidos", ISR: []string{"n1", "n1"}, LeaderEpoch: 2, PartitionEpoch: 2}, ErrInvalidISR},
		{"no es réplica", ISRChange{Topic: "pedidos", ISR: []string{"n1", "n5"}, LeaderEpoch: 2, PartitionEpoch: 2}, ErrInvalidISR},
		{"añade un nodo cercado", ISRChange{Topic: "pedidos", ISR: []string{"n1", "n2"}, LeaderEpoch: 2, PartitionEpoch: 2}, ErrInvalidISR},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := pedidosCreated(t)
			for i, c := range []Command{ // n2 está cercado: solo se ha registrado
				LeaderChange{Topic: "pedidos", Leader: "n1", ISR: []string{"n1", "n2", "n3"}, LeaderEpoch: 1},
				ISRChange{Topic: "pedidos", ISR: []string{"n1", "n3"}, LeaderEpoch: 2, PartitionEpoch: 1},
			} {
				if err := applyAt(t, f, uint64(7+i), c); err != nil {
					t.Fatal(err)
				}
			}
			before, _ := f.Current().Topic("pedidos")
			if err := applyAt(t, f, 9, tt.c); !errors.Is(err, tt.want) {
				t.Fatalf("error %v; se esperaba %v", err, tt.want)
			}
			after, _ := f.Current().Topic("pedidos")
			if after.Partitions[0].PartitionEpoch != before.Partitions[0].PartitionEpoch {
				t.Fatalf("la partición cambió: %+v", after.Partitions[0])
			}
		})
	}
}
