package cluster

import (
	"context"
	"errors"
)

const FencedPlacementRecoveryCapability = "fenced-placement-recovery-v1"

func (s *ShardGroup) placementOmissions(ctx context.Context, state PlacementState) (map[NodeID]uint64, error) {
	if s.replicaOptions == nil || s.replicaOptions.PlacementOmissions == nil {
		return nil, nil
	}
	omitted, err := s.replicaOptions.PlacementOmissions(ctx, state)
	if err != nil {
		return nil, err
	}
	for node, generation := range omitted {
		if node == "" || generation == 0 {
			return nil, errors.New("cluster: invalid recovery omission")
		}
		if err := validateMigrationFenceTarget(state, node); err != nil {
			return nil, err
		}
	}
	return omitted, nil
}
