package cluster

import (
	"context"
	"errors"
	"testing"
)

func TestPlacementOmissionsRequireAuthorityAndExcludeTargets(t *testing.T) {
	state, err := routingTestState().PlanMembers(2, map[NodeID]string{"b": "b:1", "c": "c:1"})
	if err != nil {
		t.Fatal(err)
	}
	group := &ShardGroup{}
	if omitted, err := group.placementOmissions(context.Background(), state); err != nil || len(omitted) != 0 {
		t.Fatal(omitted, err)
	}
	denied := errors.New("fence unconfirmed")
	group.replicaOptions = &ShardOptions{PlacementOmissions: func(context.Context, PlacementState) (map[NodeID]uint64, error) {
		return map[NodeID]uint64{"a": 1}, denied
	}}
	if omitted, err := group.placementOmissions(context.Background(), state); !errors.Is(err, denied) || omitted != nil {
		t.Fatal("failed proof omitted node", omitted, err)
	}
	for _, node := range []NodeID{"a", "b", ""} {
		group.replicaOptions.PlacementOmissions = func(context.Context, PlacementState) (map[NodeID]uint64, error) {
			return map[NodeID]uint64{node: 1}, nil
		}
		_, err := group.placementOmissions(context.Background(), state)
		if (node == "a") != (err == nil) {
			t.Fatal(node, err)
		}
	}
}
