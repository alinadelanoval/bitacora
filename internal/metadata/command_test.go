package metadata

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestEncodeDecode_EveryCommand_RoundTrips(t *testing.T) {
	cmds := []Command{
		RegisterBroker{Node: "n4", Addr: "127.0.0.1:9204", Incarnation: "b7e2c41f"},
		FenceBroker{Node: "n4", Epoch: 12},
		UnfenceBroker{Node: "n4", Epoch: 12},
		Barrier{},
		CreateTopic{RequestID: "r-8f31", Topic: "pedidos", Partitions: []PartitionAssignment{
			{Replicas: []string{"n1", "n2", "n3"}}, {Replicas: []string{"n2", "n3", "n4"}}}},
		ISRChange{Topic: "pedidos", Partition: 1, ISR: []string{"n2"}, LeaderEpoch: 1, PartitionEpoch: 3},
		GroupChange{Group: "g", Revision: 4, State: twoMembers()},
		CommitOffsets{Group: "g", Revision: 4, Offsets: offsets(10, 0)},
		ResetOffsets{Group: "g", Revision: 4, Offsets: offsets(3)},
		AllocateProducerID{RequestID: "r-8f31"},
	}
	for _, want := range cmds {
		b, err := Encode(want)
		if err != nil {
			t.Fatalf("Encode(%#v): %v", want, err)
		}
		got, err := Decode(b)
		if err != nil {
			t.Fatalf("Decode(%s): %v", b, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("Decode(Encode(%#v)) = %#v", want, got)
		}
	}
}

// Los bytes guardados en testdata fijan el formato: si cambia el nombre de un
// campo, las entradas ya escritas en el log dejarían de leerse igual.
func TestDecode_StoredEntries_StillDecode(t *testing.T) {
	cases := map[string]Command{
		"register_broker_v1.json": RegisterBroker{Node: "n4", Addr: "127.0.0.1:9204", Incarnation: "b7e2c41f"},
		"fence_broker_v1.json":    FenceBroker{Node: "n4", Epoch: 12},
		"unfence_broker_v1.json":  UnfenceBroker{Node: "n4", Epoch: 12},
		"barrier_v1.json":         Barrier{},
		"create_topic_v1.json": CreateTopic{RequestID: "r-8f31", Topic: "pedidos", Partitions: []PartitionAssignment{
			{Replicas: []string{"n1", "n2", "n3"}}, {Replicas: []string{"n2", "n3", "n4"}}}},
		"leader_change_v1.json":        LeaderChange{Topic: "pedidos", Partition: 0, Leader: "n2", ISR: []string{"n2", "n3"}, LeaderEpoch: 0},
		"isr_change_v1.json":           ISRChange{Topic: "pedidos", Partition: 0, ISR: []string{"n1", "n2"}, LeaderEpoch: 2, PartitionEpoch: 5},
		"group_change_v1.json":         GroupChange{Group: "g", Revision: 4, State: twoMembers()},
		"commit_offsets_v1.json":       CommitOffsets{Group: "g", Revision: 4, Offsets: offsets(10, 0)},
		"reset_offsets_v1.json":        ResetOffsets{Group: "g", Revision: 4, Offsets: offsets(3)},
		"allocate_producer_id_v1.json": AllocateProducerID{RequestID: "r-8f31"},
	}
	for name, want := range cases {
		b, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(b)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if enc, _ := Encode(want); string(enc) != string(b) {
			t.Errorf("%s: Encode = %s, guardado %s", name, enc, b)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: Decode = %#v, se esperaba %#v", name, got, want)
		}
	}
}

func TestDecode_NotUnderstood_ReturnsErrUnknownCommand(t *testing.T) {
	cases := map[string]string{
		"tipo desconocido":     `{"type":"DeleteBroker","v":1,"payload":{"node":"n4"}}`,
		"versión mayor":        `{"type":"FenceBroker","v":2,"payload":{"node":"n4","epoch":12}}`,
		"sin versión":          `{"type":"FenceBroker","payload":{"node":"n4","epoch":12}}`,
		"campo desconocido":    `{"type":"FenceBroker","v":1,"payload":{"node":"n4","epoch":12,"reason":"x"}}`,
		"clave de sobre extra": `{"type":"Barrier","v":1,"crc":7}`,
		"datos sobrantes":      `{"type":"Barrier","v":1} {"type":"Barrier","v":1}`,
		"no es JSON":           `RegisterBroker n4`,
	}
	for name, in := range cases {
		if _, err := Decode([]byte(in)); !errors.Is(err, ErrUnknownCommand) {
			t.Errorf("%s: Decode(%s) error = %v, se esperaba ErrUnknownCommand", name, in, err)
		}
	}
}
