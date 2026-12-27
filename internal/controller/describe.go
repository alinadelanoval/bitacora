package controller

import (
	"context"
	"slices"
	"strings"

	grp "github.com/alinadelanoval/bitacora/internal/group"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// groupIDMax es la longitud máxima de un identificador de grupo
// (docs/contract.md, «Nombres»).
const groupIDMax = 64

// DescribeGroup devuelve el grupo tal como lo ve este nodo, con su copia de
// los metadatos: sus miembros, las particiones de cada uno y su progreso
// confirmado. Un grupo en el que nadie ha entrado sale vacío.
func (s *GRPCServer) DescribeGroup(_ context.Context, req *controllerv1.DescribeGroupRequest) (*controllerv1.DescribeGroupResponse, error) {
	id := req.GetGroupId()
	if id == "" || len(id) > groupIDMax || !ValidTopicName(id) {
		return &controllerv1.DescribeGroupResponse{Error: bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST}, nil
	}
	img := s.ml.Current()
	g := img.Group(id)
	resp := &controllerv1.DescribeGroupResponse{NodeId: string(s.status().ID), AppliedIndex: img.Index(),
		GroupEpoch: g.State.Epoch}
	for _, m := range g.State.Members {
		resp.Members = append(resp.Members, &controllerv1.GroupMember{MemberId: m.ID, MemberEpoch: m.Epoch,
			Topics: slices.Clone(m.Topics), Current: topicPartitions(m.Current), Revoking: topicPartitions(m.Revoking)})
	}
	parts := make([]grp.Partition, 0, len(g.Offsets))
	for p := range g.Offsets {
		parts = append(parts, p)
	}
	slices.SortFunc(parts, func(a, b grp.Partition) int {
		if c := strings.Compare(a.Topic, b.Topic); c != 0 {
			return c
		}
		return int(a.Index - b.Index)
	})
	for _, p := range parts {
		resp.Offsets = append(resp.Offsets, &bitacorav1.CommittedOffset{
			TopicPartition: &bitacorav1.TopicPartition{Topic: p.Topic, Partition: p.Index}, NextOffset: g.Offsets[p]})
	}
	return resp, nil
}

func topicPartitions(parts []grp.Partition) []*bitacorav1.TopicPartition {
	out := make([]*bitacorav1.TopicPartition, len(parts))
	for i, p := range parts {
		out[i] = &bitacorav1.TopicPartition{Topic: p.Topic, Partition: p.Index}
	}
	return out
}
