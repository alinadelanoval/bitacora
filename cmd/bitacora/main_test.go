package main

import (
	"bytes"
	"strings"
	"testing"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

func TestPrintStatus_ThreeBrokers_TableAndSummary(t *testing.T) {
	var out bytes.Buffer
	printStatus(&out, &controllerv1.ClusterStatusResponse{
		NodeId: "n3", Role: "follower", Term: 6, LeaderId: "n1", AppliedIndex: 21,
		Brokers: []*controllerv1.Broker{
			{NodeId: "n1", ClientAddr: "127.0.0.1:9201", BrokerEpoch: 3},
			{NodeId: "n4", ClientAddr: "127.0.0.1:9204", BrokerEpoch: 19},
			{NodeId: "n5", ClientAddr: "127.0.0.1:9205", BrokerEpoch: 7, Fenced: true},
		},
	})
	want := `NODO  DIRECCIÓN       EPOCH  ESTADO
n1    127.0.0.1:9201  3      disponible
n4    127.0.0.1:9204  19     disponible
n5    127.0.0.1:9205  7      cercado

controlador: n1 · term: 6 · respondió: n3 (follower, imagen hasta el índice 21)
`
	if out.String() != want {
		t.Errorf("salida:\n%s\nquiero:\n%s", out.String(), want)
	}
}

func TestRun_WrongArguments_ExitTwoWithUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"cluster"}, {"cluster", "status"}, {"topic", "list"}} {
		var out, errOut bytes.Buffer
		if code := run(args, &out, &errOut); code != 2 || !strings.Contains(errOut.String(), "uso:") {
			t.Errorf("run(%q) = %d, %q; quiero 2 con el uso", args, code, errOut.String())
		}
	}
}

func TestRun_NodeNotListening_ExitOne(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"cluster", "status", "--addr", "127.0.0.1:1", "--timeout", "500ms"}, &out, &errOut); code != 1 {
		t.Errorf("código = %d (%s); quiero 1", code, errOut.String())
	}
}

func TestPrintTopics_TwoPartitions_OneRowEach(t *testing.T) {
	var out bytes.Buffer
	printTopics(&out, []*bitacorav1.TopicMetadata{{Topic: "pedidos", Partitions: []*bitacorav1.PartitionMetadata{
		{Partition: 0, LeaderId: "n1", ReplicaIds: []string{"n1", "n2", "n3", "n4"}, IsrIds: []string{"n1", "n2", "n3", "n4"}},
		{Partition: 1, LeaderId: "n2", LeaderEpoch: 2, ReplicaIds: []string{"n2", "n3", "n4", "n5"}, IsrIds: []string{"n2", "n4"}},
	}}})
	want := `TEMA     PARTICIÓN  LÍDER  ÉPOCA  RÉPLICAS     ISR
pedidos  0          n1     0      n1,n2,n3,n4  n1,n2,n3,n4
pedidos  1          n2     2      n2,n3,n4,n5  n2,n4
`
	if out.String() != want {
		t.Errorf("salida:\n%s\nquiero:\n%s", out.String(), want)
	}
}

func TestPrintTopicList_TwoTopics_PartitionsAndReplicationFactor(t *testing.T) {
	var out bytes.Buffer
	printTopicList(&out, []*bitacorav1.TopicMetadata{
		{Topic: "a", Partitions: []*bitacorav1.PartitionMetadata{{ReplicaIds: []string{"n1", "n2"}}}},
		{Topic: "pedidos", Partitions: []*bitacorav1.PartitionMetadata{{ReplicaIds: []string{"n1"}}, {ReplicaIds: []string{"n2"}}}},
	})
	want := `TEMA     PARTICIONES  RÉPLICAS
a        1            2
pedidos  2            1
`
	if out.String() != want {
		t.Errorf("salida:\n%s\nquiero:\n%s", out.String(), want)
	}
}

func TestRun_TopicsWithoutNameOrAddr_ExitTwo(t *testing.T) {
	for _, args := range [][]string{{"topics", "create"}, {"topics", "describe", "--addr", "x:1"}, {"topics", "list"}, {"topics", "create", "t"}} {
		var out, errOut bytes.Buffer
		if code := run(args, &out, &errOut); code != 2 {
			t.Errorf("run(%q) = %d, %q; quiero 2", args, code, errOut.String())
		}
	}
}
