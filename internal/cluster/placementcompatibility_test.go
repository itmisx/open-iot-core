package cluster

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlacementCompatibilityChecksAllCurrentAndTargetNodes(t *testing.T) {
	state, err := routingTestState().PlanMembers(2, map[NodeID]string{"b": "b:1", "c": "c:1"})
	if err != nil {
		t.Fatal(err)
	}
	var visited []NodeID
	check := func(_ context.Context, node NodeID) error { visited = append(visited, node); return nil }
	if err := confirmPlacementParticipants(context.Background(), state, check); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(visited, []NodeID{"a", "b", "c"}) {
		t.Fatal(visited)
	}
	unavailable := errors.New("incompatible")
	err = confirmPlacementParticipants(context.Background(), state, func(_ context.Context, node NodeID) error {
		if node == "b" {
			return unavailable
		}
		return nil
	})
	if !errors.Is(err, unavailable) || !strings.Contains(err.Error(), "b") {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := confirmPlacementParticipants(ctx, state, check); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	invalid := state
	invalid.Generation = 0
	if err := confirmPlacementParticipants(context.Background(), invalid, check); err == nil {
		t.Fatal("接受无效布局")
	}
}

func TestPlacementCompatibilityMTLSRechecksBeforeMutation(t *testing.T) {
	groups, addrs := newTLSPair(t)
	state := routingTestState()
	for _, replicas := range state.Current {
		for node, replica := range replicas {
			replica.Address = addrs[node]
			replicas[node] = replica
		}
	}
	var err error
	state, err = state.PlanMembers(1, addrs)
	if err != nil {
		t.Fatal(err)
	}
	var denied atomic.Bool
	shards := map[NodeID]*ShardGroup{}
	for node, g := range groups {
		sg := &ShardGroup{base: state.Base, count: state.Count, transport: g,
			replicaOptions: &ShardOptions{PlacementSource: func(context.Context) (PlacementState, error) {
				if node == "b" && denied.Load() {
					return PlacementState{}, errors.New("协议检查未通过")
				}
				return state, nil
			}}}
		if err := g.registerShardGroup(sg); err != nil {
			t.Fatal(err)
		}
		shards[node] = sg
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := shards["a"].ConfirmPlacementCompatibility(ctx, state); err != nil {
		t.Fatal(err)
	}
	agreement, err := shards["a"].NegotiatePlacementCapabilities(ctx, state)
	if err != nil || agreement.ValidateFor(state) != nil {
		t.Fatal(agreement, err)
	}
	denied.Store(true)
	if _, err := shards["a"].NegotiatePlacementCapabilities(ctx, state); err == nil {
		t.Fatal("协商复用了失效报告")
	}
	// 没有 NodeHost：若沿用上次成功结果进入成员变更，就会触发非法访问。
	progress := shards["a"].AdvanceReplicas(ctx, state)
	if len(progress) != 1 || progress[0].Step != "compatibility" || !strings.Contains(progress[0].Error, "节点 b") {
		t.Fatal(progress)
	}
}

func TestControlOnlyNodeParticipatesInCapabilityMTLS(t *testing.T) {
	groups, addrs := newTLSPair(t)
	state := PlacementState{Version: 1, Generation: 2, Base: 16, Count: 1, Current: map[uint64]map[NodeID]PlacementReplica{16: {"a": {ID: 1, Address: addrs["a"]}}}, HighWater: map[uint64]uint64{16: 1}}
	var denied atomic.Bool
	shards := map[NodeID]*ShardGroup{}
	for id, g := range groups {
		sg := &ShardGroup{base: 16, count: 1, transport: g, replicaOptions: &ShardOptions{
			PlacementSource: func(context.Context) (PlacementState, error) {
				if id == "b" && denied.Load() {
					return PlacementState{}, errors.New("control-only unavailable")
				}
				return state, nil
			},
			PlacementParticipants: func(context.Context) ([]NodeID, error) { return []NodeID{"a", "b"}, nil },
		}}
		if err := g.registerShardGroup(sg); err != nil {
			t.Fatal(err)
		}
		shards[id] = sg
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	agreement, err := shards["a"].NegotiatePlacementCapabilities(ctx, state)
	if err != nil || len(agreement.Members) != 2 || agreement.Members["b"].Node != "b" || agreement.ValidateFor(state) != nil {
		t.Fatal(agreement, err)
	}
	denied.Store(true)
	if _, err := shards["a"].NegotiatePlacementCapabilities(ctx, state); err == nil || !strings.Contains(err.Error(), "b") {
		t.Fatal("仅控制面节点被跳过", err)
	}
}
