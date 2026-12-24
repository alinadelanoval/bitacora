package main

import (
	"bytes"
	"strings"
	"testing"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

func tp(topic string, p int32) *bitacorav1.TopicPartition {
	return &bitacorav1.TopicPartition{Topic: topic, Partition: p}
}

func TestPrintGroup_MembersPartitionsCommittedAndLag(t *testing.T) {
	var out bytes.Buffer
	printGroup(&out, &groupView{
		desc: &controllerv1.DescribeGroupResponse{NodeId: "n2", AppliedIndex: 40, GroupEpoch: 5, Members: []*controllerv1.GroupMember{
			{MemberId: "m1", MemberEpoch: 5, Topics: []string{"pedidos"}, Current: []*bitacorav1.TopicPartition{tp("pedidos", 0)}},
			{MemberId: "m2", MemberEpoch: 4, Topics: []string{"pedidos"}, Current: []*bitacorav1.TopicPartition{tp("pedidos", 1), tp("pedidos", 2)},
				Revoking: []*bitacorav1.TopicPartition{tp("pedidos", 2)}},
		}},
		rows: []partitionRow{
			{topic: "pedidos", partition: 0, member: "m1", committed: 10, hw: 15},
			{topic: "pedidos", partition: 1, member: "m2", committed: -1, hw: 8},
			{topic: "pedidos", partition: 2, member: "m2", committed: 4, hw: -1},
			{topic: "pedidos", partition: 3, committed: 2, hw: 2},
		},
		unknown: []string{"pedidos-2: sin líder disponible"},
	})
	want := `MIEMBRO  ÉPOCA  TEMAS    PARTICIONES          DEJANDO
m1       5      pedidos  pedidos-0            -
m2       4      pedidos  pedidos-1,pedidos-2  pedidos-2

TEMA     PARTICIÓN  MIEMBRO  CONFIRMADO  HW  RETRASO
pedidos  0          m1       10          15  5
pedidos  1          m2       -           8   8
pedidos  2          m2       4           ?   ?
pedidos  3          -        2           2   0
sin high watermark de pedidos-2: sin líder disponible

época del grupo: 5 · respondió: n2 (imagen hasta el índice 40)
`
	if out.String() != want {
		t.Errorf("salida:\n%s\nquiero:\n%s", out.String(), want)
	}
}

func TestPrintGroup_NoMembers(t *testing.T) {
	var out bytes.Buffer
	printGroup(&out, &groupView{desc: &controllerv1.DescribeGroupResponse{NodeId: "n1", AppliedIndex: 3}})
	want := "sin miembros\n\népoca del grupo: 0 · respondió: n1 (imagen hasta el índice 3)\n"
	if out.String() != want {
		t.Errorf("salida:\n%q\nquiero:\n%q", out.String(), want)
	}
}

func TestRun_GroupDescribeWithoutNameOrAddr_ExitTwo(t *testing.T) {
	for _, args := range [][]string{{"group", "describe"}, {"group", "describe", "--addr", "x:1"}, {"group", "describe", "g"}} {
		var out, errOut bytes.Buffer
		if code := run(args, &out, &errOut); code != 2 || !strings.Contains(errOut.String(), "uso:") {
			t.Errorf("run(%q) = %d, %q; quiero 2 con el uso", args, code, errOut.String())
		}
	}
}

func TestRun_GroupDescribeNodeNotListening_ExitOne(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"group", "describe", "g", "--addr", "127.0.0.1:1", "--timeout", "500ms"}, &out, &errOut); code != 1 {
		t.Errorf("código = %d (%s); quiero 1", code, errOut.String())
	}
}

func TestPrintReplicas_LeaderWithISRFollowersAndOneUnknown(t *testing.T) {
	var out bytes.Buffer
	printReplicas(&out, []replicaRow{
		{topic: "pedidos", partition: 0, node: "n1", status: &controllerv1.ReplicaStatus{Role: "leader", LeaderEpoch: 2,
			LatestEpoch: 2, LogEndOffset: 12, HighWatermark: 10, IsrIds: []string{"n1", "n2"}}},
		{topic: "pedidos", partition: 0, node: "n2", status: &controllerv1.ReplicaStatus{Role: "follower", LeaderEpoch: 2,
			LatestEpoch: 1, LogEndOffset: 10, HighWatermark: 10}},
		{topic: "pedidos", partition: 0, node: "n3", missing: "sin dirección: el nodo no está disponible"},
	})
	want := `TEMA     PARTICIÓN  NODO  ROL        ÉPOCA  ÉPOCA DEL LOG  LEO  HW  ISR
pedidos  0          n1    líder      2      2              12   10  n1,n2
pedidos  0          n2    seguidora  2      1              10   10  -
pedidos  0          n3    ?          ?      ?              ?    ?   ?
sin estado de pedidos-0 en n3: sin dirección: el nodo no está disponible
`
	if out.String() != want {
		t.Errorf("salida:\n%s\nquiero:\n%s", out.String(), want)
	}
}
