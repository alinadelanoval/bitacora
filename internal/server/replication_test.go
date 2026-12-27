package server

import (
	"context"
	"testing"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/replica"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

func appendInEpoch(t *testing.T, l storage.Log, epoch int32, values ...string) {
	t.Helper()
	if _, err := l.AppendAsLeader(context.Background(), encode(t, values...), epoch); err != nil {
		t.Fatal(err)
	}
}

func offsetForLeaderEpoch(t *testing.T, parts replica.Manager, tp string, p, epoch int32) *pb.OffsetForLeaderEpochResponse {
	t.Helper()
	resp, err := NewReplicationService(parts).OffsetForLeaderEpoch(ctx(t),
		&pb.OffsetForLeaderEpochRequest{Topic: tp, Partition: p, LeaderEpoch: epoch})
	if err != nil {
		t.Fatalf("OffsetForLeaderEpoch: %v", err)
	}
	return resp
}

func TestOffsetForLeaderEpoch_Leader_AnswersWhereTheEpochEnds(t *testing.T) {
	l := openPartition(t)
	appendInEpoch(t, l, 1, "a", "b") // 0–1
	appendInEpoch(t, l, 3, "c")      // 2, LEO 3 (la época de la líder es 3)
	parts := catalog{l}
	for _, c := range []struct {
		ask   int32
		epoch int32
		end   int64
	}{
		{1, 1, 2},
		{2, 1, 2}, // la época 2 no escribió nada aquí
		{3, 3, 3},
	} {
		resp := offsetForLeaderEpoch(t, parts, topic, 0, c.ask)
		if resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE || resp.GetLeaderEpoch() != c.epoch || resp.GetEndOffset() != c.end {
			t.Errorf("época %d: %v; se esperaba (%d, %d)", c.ask, resp, c.epoch, c.end)
		}
	}
}

func TestOffsetForLeaderEpoch_LeaderWithoutWritesInItsEpoch_EndsAtTheLEO(t *testing.T) {
	l := openPartition(t)
	appendInEpoch(t, l, 1, "a", "b")
	resp := offsetForLeaderEpoch(t, catalog{l}, topic, 0, leaderEpoch)
	if resp.GetLeaderEpoch() != 1 || resp.GetEndOffset() != 2 {
		t.Fatalf("%v; se esperaba (1, 2)", resp)
	}
}

func TestOffsetForLeaderEpoch_Rejections_ReturnTheirErrorCode(t *testing.T) {
	l := openPartition(t)
	appendInEpoch(t, l, 1, "a")
	for _, c := range []struct {
		name  string
		parts replica.Manager
		topic string
		epoch int32
		want  pb.ErrorCode
	}{
		{"época negativa", catalog{l}, topic, -1, pb.ErrorCode_ERROR_CODE_INVALID_REQUEST},
		{"tema desconocido", catalog{l}, "otro", 1, pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION},
		{"no es la líder", notLeader{}, topic, 1, pb.ErrorCode_ERROR_CODE_NOT_LEADER},
		{"época posterior a la de la líder", catalog{l}, topic, leaderEpoch + 1, pb.ErrorCode_ERROR_CODE_NOT_LEADER},
	} {
		resp := offsetForLeaderEpoch(t, c.parts, c.topic, 0, c.epoch)
		if resp.GetError() != c.want || resp.GetLeaderEpoch() != -1 || resp.GetEndOffset() != -1 {
			t.Errorf("%s: %v; se esperaba %v con -1 y -1", c.name, resp, c.want)
		}
	}
}

// Solo responde la líder de la época por la que pregunta la seguidora: el log
// de una anterior aún puede cambiar.
func TestOffsetForLeaderEpoch_CurrentEpoch_OnlyThatLeaderAnswers(t *testing.T) {
	l := openPartition(t)
	appendInEpoch(t, l, 1, "a", "b")
	for _, c := range []struct {
		current int32
		want    pb.ErrorCode
	}{
		{0, pb.ErrorCode_ERROR_CODE_NONE}, // no enviada
		{leaderEpoch - 1, pb.ErrorCode_ERROR_CODE_FENCED_LEADER_EPOCH},
		{leaderEpoch, pb.ErrorCode_ERROR_CODE_NONE},
		{leaderEpoch + 1, pb.ErrorCode_ERROR_CODE_NOT_LEADER},
	} {
		resp, err := NewReplicationService(catalog{l}).OffsetForLeaderEpoch(ctx(t), &pb.OffsetForLeaderEpochRequest{
			Topic: topic, LeaderEpoch: 1, CurrentLeaderEpoch: c.current})
		if err != nil || resp.GetError() != c.want {
			t.Errorf("época actual %d: %v, %v; se esperaba %v", c.current, resp, err, c.want)
		}
		if c.want != pb.ErrorCode_ERROR_CODE_NONE && (resp.GetLeaderEpoch() != -1 || resp.GetEndOffset() != -1) {
			t.Errorf("época actual %d: el rechazo trae datos: %v", c.current, resp)
		}
	}
}
