package cluster

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

func (s *ShardGroup) prepareMetadataVoterLayout(ctx context.Context, state PlacementState) error {
	if s.replicaOptions == nil || s.replicaOptions.PrepareMetadataVotersAuthorize == nil {
		return errors.New("cluster: missing metadata voter guard authorization")
	}
	if err := state.Validate(); err != nil {
		return err
	}
	if err := s.replicaOptions.PrepareMetadataVotersAuthorize(ctx, state); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.prepareLayoutVersion(4)
}

// 参与者来自已经完整验证且持久化的能力报告。接收端仍须重新核对授权，
// 不能把发送端持有一份报告当成本地落盘守卫的充分条件。
func (s *ShardGroup) PrepareMetadataVoterAgreement(ctx context.Context, state PlacementState, agreement PlacementAgreement, fenced map[NodeID]uint64) error {
	if s.transport == nil {
		return errors.New("cluster: missing metadata voter guard transport")
	}
	var err error
	if len(fenced) > 0 {
		err = agreement.ValidateSourceFenceFor(state, fenced)
	} else {
		err = agreement.ValidateFor(state)
	}
	if err != nil {
		return err
	}
	nodes := make([]NodeID, 0, len(agreement.Members))
	for node := range agreement.Members {
		nodes = append(nodes, node)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.transport.controlReplica(ctx, node, state, state.Base, 0, "prepare-metadata-voters"); err != nil {
			return fmt.Errorf("cluster: prepare metadata voter guard %s: %w", node, err)
		}
	}
	return nil
}
