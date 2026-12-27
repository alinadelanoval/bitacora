package server

import (
	"context"

	"google.golang.org/grpc"

	ctlpb "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	"github.com/alinadelanoval/bitacora/internal/replica"
)

// ReplicaStatuses da el estado de las réplicas locales (replica.Local).
type ReplicaStatuses interface {
	Status(topics ...string) []replica.ReplicaStatus
}

// NodeStatus implementa el servicio interno Node: el estado de este nodo, sus
// réplicas locales y sus contadores. Se registra en el puerto interno y en la
// dirección para clientes, para que la CLI lo pida a cada réplica con la
// dirección que anuncia GetMetadata.
type NodeStatus struct {
	ctlpb.UnimplementedNodeServer
	node     string
	replicas ReplicaStatuses
	log      *LogService
	expelled func() int64 // expulsiones de grupo; nil si este proceso no coordina
}

// NewNodeStatus crea el servicio del nodo node.
func NewNodeStatus(node string, replicas ReplicaStatuses, log *LogService, expelled func() int64) *NodeStatus {
	return &NodeStatus{node: node, replicas: replicas, log: log, expelled: expelled}
}

// Register registra el servicio en srv.
func (s *NodeStatus) Register(srv *grpc.Server) { ctlpb.RegisterNodeServer(srv, s) }

// Status devuelve las réplicas locales de los temas pedidos (todas si no se
// pide ninguno) y los contadores del nodo, que suman los de todas sus
// réplicas.
func (s *NodeStatus) Status(_ context.Context, req *ctlpb.NodeStatusRequest) (*ctlpb.NodeStatusResponse, error) {
	resp := &ctlpb.NodeStatusResponse{NodeId: s.node, Counters: &ctlpb.NodeCounters{
		EpochRejections: s.log.EpochRejections(), OverloadRejections: s.log.RejectedWrites(),
		PendingWrites: s.log.PendingWrites()}}
	if s.expelled != nil {
		resp.Counters.GroupExpulsions = s.expelled()
	}
	for _, r := range s.replicas.Status() {
		resp.Counters.BatchesWritten += r.Stats.BatchesWritten
		resp.Counters.DuplicatesDropped += r.Stats.DuplicatesDropped
	}
	for _, r := range s.replicas.Status(req.GetTopics()...) {
		role := "follower"
		if r.Role == replica.Leader {
			role = "leader"
		}
		resp.Replicas = append(resp.Replicas, &ctlpb.ReplicaStatus{Topic: r.Topic, Partition: r.Partition, Role: role,
			LeaderId: r.Leader, LeaderEpoch: r.LeaderEpoch, LogStartOffset: r.LogStartOffset,
			LogEndOffset: r.LogEndOffset, HighWatermark: r.HighWatermark, LatestEpoch: r.LatestEpoch, IsrIds: r.ISR,
			BatchesWritten: r.Stats.BatchesWritten, DuplicatesDropped: r.Stats.DuplicatesDropped})
	}
	return resp, nil
}
