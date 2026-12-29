package main

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"

	"google.golang.org/grpc"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// fakeNode es un nodo con el tema pedidos: dos particiones que lidera él, con
// registros de 10 a 50. El grupo ha confirmado 30 en la partición 0 y nada en
// la 1. Atiende la API interna y la pública en la misma dirección.
type fakeNode struct {
	pb.UnimplementedAdminServer
	pb.UnimplementedLogServer
	addr    string
	since   int64 // primer offset desde cualquier fecha
	members []*controllerv1.GroupMember
	code    pb.ErrorCode // respuesta de ResetGroupOffsets
	got     *pb.ResetGroupOffsetsRequest
}

// fakeInternal es la API interna del mismo nodo.
type fakeInternal struct {
	controllerv1.UnimplementedControllerServer
	node *fakeNode
}

func (f fakeInternal) DescribeGroup(context.Context, *controllerv1.DescribeGroupRequest) (*controllerv1.DescribeGroupResponse, error) {
	return &controllerv1.DescribeGroupResponse{Members: f.node.members, Offsets: []*pb.CommittedOffset{
		{TopicPartition: tp("pedidos", 0), NextOffset: 30}, {TopicPartition: tp("otro", 1), NextOffset: 7}}}, nil
}

func (f fakeInternal) ClusterStatus(context.Context, *controllerv1.ClusterStatusRequest) (*controllerv1.ClusterStatusResponse, error) {
	return &controllerv1.ClusterStatusResponse{Brokers: []*controllerv1.Broker{{NodeId: "n1", ClientAddr: f.node.addr}}}, nil
}

func (f *fakeNode) GetMetadata(context.Context, *pb.GetMetadataRequest) (*pb.GetMetadataResponse, error) {
	return &pb.GetMetadataResponse{Nodes: []*pb.NodeMetadata{{NodeId: "n1", Address: f.addr}},
		Topics: []*pb.TopicMetadata{{Topic: "pedidos", Partitions: []*pb.PartitionMetadata{
			{Partition: 0, LeaderId: "n1"}, {Partition: 1, LeaderId: "n1"}}}}}, nil
}

func (f *fakeNode) ListOffsets(_ context.Context, r *pb.ListOffsetsRequest) (*pb.ListOffsetsResponse, error) {
	return &pb.ListOffsetsResponse{Offset: map[pb.OffsetPosition]int64{
		pb.OffsetPosition_OFFSET_POSITION_EARLIEST:  10,
		pb.OffsetPosition_OFFSET_POSITION_LATEST:    50,
		pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP: f.since}[r.GetPosition()]}, nil
}

func (f *fakeNode) ResetGroupOffsets(_ context.Context, r *pb.ResetGroupOffsetsRequest) (*pb.ResetGroupOffsetsResponse, error) {
	f.got = r
	return &pb.ResetGroupOffsetsResponse{Error: f.code}, nil
}

func startFake(t *testing.T, f *fakeNode) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f.addr = lis.Addr().String()
	srv := grpc.NewServer()
	controllerv1.RegisterControllerServer(srv, fakeInternal{node: f})
	pb.RegisterAdminServer(srv, f)
	pb.RegisterLogServer(srv, f)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
}

func reset(f *fakeNode, args ...string) (code int, out, errOut string) {
	var o, e bytes.Buffer
	code = run(append([]string{"group", "reset", "g", "--topic", "pedidos", "--addr", f.addr}, args...), &o, &e)
	return code, o.String(), e.String()
}

func TestGroupReset_EachTarget_SendsItsOffset(t *testing.T) {
	for _, tc := range []struct {
		args  string
		since int64
		want  int64
	}{
		{"--to-earliest", 0, 10}, {"--to-latest", 0, 50},
		{"--to-offset 37", 0, 37}, {"--to-offset 10", 0, 10}, {"--to-offset 50", 0, 50},
		{"--to-datetime 2026-12-29T10:00:00Z", 22, 22},
		{"--to-datetime 2026-12-29T10:00:00Z", -1, 50}, // nada desde esa fecha
		{"--shift-by 5", 0, 35}, {"--shift-by -20", 0, 10}, {"--shift-by=0", 0, 30},
	} {
		t.Run(tc.args, func(t *testing.T) {
			f := &fakeNode{since: tc.since}
			startFake(t, f)
			code, _, errOut := reset(f, append(strings.Fields(tc.args), "--partition", "0", "--execute")...)
			if code != 0 || f.got == nil {
				t.Fatalf("código %d, %s", code, errOut)
			}
			if f.got.GetGroupId() != "g" || f.got.GetRequestId() == "" || len(f.got.GetOffsets()) != 1 ||
				f.got.GetOffsets()[0].GetNextOffset() != tc.want {
				t.Errorf("petición %v; quiero el offset %d", f.got, tc.want)
			}
		})
	}
}

func TestGroupReset_AllPartitions_ShowsBeforeAndAfter(t *testing.T) {
	f := &fakeNode{}
	startFake(t, f)
	code, out, errOut := reset(f, "--to-offset", "20", "--execute")
	want := `TEMA     PARTICIÓN  ANTES  DESPUÉS  PRIMERO  HW  POR LEER
pedidos  0          30     20       10       50  30
pedidos  1          -      20       10       50  30

posición de g fijada; el log no cambia
`
	if code != 0 || out != want || len(f.got.GetOffsets()) != 2 {
		t.Errorf("código %d, petición %v, salida:\n%s%s", code, f.got, out, errOut)
	}
}

func TestGroupReset_DryRun_SendsNothing(t *testing.T) {
	f := &fakeNode{members: []*controllerv1.GroupMember{{MemberId: "m1"}}}
	startFake(t, f)
	code, out, errOut := reset(f, "--to-earliest", "--dry-run")
	if code != 0 || f.got != nil || !strings.Contains(out, "no ha cambiado") || !strings.Contains(out, "consumidores activos (1)") {
		t.Errorf("código %d, petición %v, salida:\n%s%s", code, f.got, out, errOut)
	}
}

func TestGroupReset_Rejected_ExitOneAndSaysWhy(t *testing.T) {
	for _, tc := range []struct {
		name, args string
		code       pb.ErrorCode
		want       string
		sent       bool
	}{
		{"offset por encima del HW", "--to-offset 51", 0, "fuera de lo que se puede leer, de 10 a 50", false},
		{"offset ya borrado", "--to-offset 9", 0, "fuera de lo que se puede leer", false},
		{"desplazamiento fuera de rango", "--shift-by 21 --partition 0", 0, "el offset 51 está fuera", false},
		{"desplazamiento sin posición", "--shift-by 1", 0, "pedidos-1: el grupo no ha confirmado nada", false},
		{"partición que no existe", "--to-latest --partition 7", 0, "no tiene la partición 7", false},
		{"grupo con consumidores", "--to-earliest", pb.ErrorCode_ERROR_CODE_GROUP_NOT_EMPTY, "detenlos antes", true},
		{"token sin permiso", "--to-earliest", pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED, "PERMISSION_DENIED", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeNode{code: tc.code}
			startFake(t, f)
			code, _, errOut := reset(f, append(strings.Fields(tc.args), "--execute")...)
			if code != 1 || !strings.Contains(errOut, tc.want) || (f.got != nil) != tc.sent {
				t.Errorf("código %d, enviada %v, error %q; quiero 1, %v y %q", code, f.got != nil, errOut, tc.sent, tc.want)
			}
		})
	}
}

func TestGroupReset_InvalidOrder_ExitTwo(t *testing.T) {
	for _, args := range []string{
		"", "g --to-earliest --addr x:1 --execute", "g --topic t --to-earliest --execute", "g --topic t --addr x:1 --execute",
		"g --topic t --to-earliest --to-latest --addr x:1 --execute", "g --topic t --to-earliest=false --addr x:1 --execute",
		"g --topic t --to-offset 3 --shift-by 1 --addr x:1 --execute", "g --topic t --to-datetime ayer --addr x:1 --execute",
	} {
		var out, errOut bytes.Buffer
		if code := run(append([]string{"group", "reset"}, strings.Fields(args)...), &out, &errOut); code != 2 || errOut.Len() == 0 {
			t.Errorf("group reset %s = %d, %q; quiero 2 con el motivo", args, code, errOut.String())
		}
	}
}
