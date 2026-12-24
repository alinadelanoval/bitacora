package server

import (
	"context"
	"testing"

	ctlpb "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/replica"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

type fixedStatuses []replica.ReplicaStatus

func (f fixedStatuses) Status(topics ...string) []replica.ReplicaStatus {
	var out []replica.ReplicaStatus
	for _, r := range f {
		if len(topics) == 0 || r.Topic == topics[0] {
			out = append(out, r)
		}
	}
	return out
}

// Status da las réplicas pedidas con su rol y posiciones, y los contadores del
// nodo con todas sus réplicas, aunque solo se pidan algunas.
func TestNodeStatus_ReplicasOfTheTopicAndCountersOfTheWholeNode(t *testing.T) {
	reps := fixedStatuses{
		{Topic: "a", Partition: 0, Role: replica.Leader, Leader: "n1", LeaderEpoch: 3, LogEndOffset: 9, HighWatermark: 7,
			LatestEpoch: 3, ISR: []string{"n1", "n2"}, Stats: storage.Stats{BatchesWritten: 4, DuplicatesDropped: 1}},
		{Topic: "b", Partition: 1, Role: replica.Follower, Leader: "n2", LeaderEpoch: 2, LogEndOffset: 5, HighWatermark: 5,
			LatestEpoch: 2, Stats: storage.Stats{BatchesWritten: 6}},
	}
	log := NewLogService(catalog{openPartition(t)})
	s := NewNodeStatus("n1", reps, log, func() int64 { return 2 })
	resp, err := s.Status(context.Background(), &ctlpb.NodeStatusRequest{Topics: []string{"a"}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetNodeId() != "n1" || len(resp.GetReplicas()) != 1 {
		t.Fatalf("respuesta %v; se esperaba n1 con la réplica de a", resp)
	}
	r := resp.GetReplicas()[0]
	if r.GetRole() != "leader" || r.GetLeaderEpoch() != 3 || r.GetLogEndOffset() != 9 || r.GetHighWatermark() != 7 ||
		r.GetLatestEpoch() != 3 || len(r.GetIsrIds()) != 2 || r.GetBatchesWritten() != 4 || r.GetDuplicatesDropped() != 1 {
		t.Errorf("réplica %v", r)
	}
	c := resp.GetCounters()
	if c.GetBatchesWritten() != 10 || c.GetDuplicatesDropped() != 1 || c.GetGroupExpulsions() != 2 {
		t.Errorf("contadores %v; se esperaban 10 lotes, 1 duplicado y 2 expulsiones", c)
	}
	all, _ := s.Status(context.Background(), &ctlpb.NodeStatusRequest{})
	if len(all.GetReplicas()) != 2 || all.GetReplicas()[1].GetRole() != "follower" {
		t.Errorf("sin temas: %v; se esperaban las dos réplicas", all.GetReplicas())
	}
}

// Las peticiones que traen otra época de líder se cuentan; las que no la
// traen (0) o traen la vigente, no.
func TestLogService_EpochRejections_CountedInProduceAndFetch(t *testing.T) {
	s := NewLogService(catalog{openPartition(t)})
	zero := int32(0)
	for _, epoch := range []int32{0, leaderEpoch, leaderEpoch - 1, leaderEpoch + 1} {
		s.Produce(context.Background(), &pb.ProduceRequest{Topic: topic, Partition: &zero, LeaderEpoch: epoch,
			Acks: pb.Acks_ACKS_LEADER, TimeoutMs: 1000, RecordBatch: encode(t, "x")})
		s.Fetch(context.Background(), &pb.FetchRequest{Topic: topic, Partition: &zero, LeaderEpoch: epoch, MaxBytes: 1 << 10})
	}
	if n := s.EpochRejections(); n != 4 {
		t.Fatalf("%d rechazos por época; se esperaban 4 (época anterior y posterior, en Produce y Fetch)", n)
	}
	status := NewNodeStatus("n1", fixedStatuses{}, s, nil)
	resp, _ := status.Status(context.Background(), &ctlpb.NodeStatusRequest{})
	if resp.GetCounters().GetEpochRejections() != 4 || resp.GetCounters().GetGroupExpulsions() != 0 {
		t.Fatalf("contadores %v", resp.GetCounters())
	}
}
