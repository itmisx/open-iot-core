package cluster

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlacementCapabilityNetworkQueriesAreConcurrentAndFresh(t *testing.T) {
	groups, addrs := newTLSPair(t)
	state := routingTestState()
	for _, replicas := range state.Current {
		for id, replica := range replicas {
			replica.Address = addrs[id]
			replicas[id] = replica
		}
	}
	entered := make(chan NodeID, 4)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	var reject atomic.Bool
	shards := map[NodeID]*ShardGroup{}
	for _, id := range []NodeID{"a", "b"} {
		transport := groups[id]
		sg := &ShardGroup{base: state.Base, count: state.Count, transport: transport,
			replicaOptions: &ShardOptions{PlacementSource: func(ctx context.Context) (PlacementState, error) {
				entered <- id
				select {
				case <-release:
				case <-ctx.Done():
					return PlacementState{}, ctx.Err()
				}
				if id == "b" && reject.Load() {
					return PlacementState{}, errors.New("fresh authority rejected")
				}
				return state, nil
			}}}
		if err := transport.registerShardGroup(sg); err != nil {
			t.Fatal(err)
		}
		shards[id] = sg
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		agreement, err := shards["a"].NegotiatePlacementCapabilities(ctx, state)
		if err == nil {
			err = agreement.ValidateFor(state)
		}
		done <- err
	}()
	seen := map[NodeID]bool{}
	for len(seen) < 2 {
		select {
		case id := <-entered:
			seen[id] = true
		case <-ctx.Done():
			t.Fatal("慢节点阻塞其他能力读取", ctx.Err())
		}
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	reject.Store(true)
	if _, err := shards["a"].NegotiatePlacementCapabilities(ctx, state); err == nil || !strings.Contains(err.Error(), "fresh authority rejected") {
		t.Fatal("复用了上一轮成功报告", err)
	}
}

func TestPlacementCapabilityInvalidParticipantsFailBeforeNetwork(t *testing.T) {
	for _, participants := range [][]NodeID{{""}, {"b", "a"}, {"a", "a"}} {
		sg := &ShardGroup{transport: &TLSGroup{}, replicaOptions: &ShardOptions{
			PlacementParticipants: func(context.Context) ([]NodeID, error) { return participants, nil },
		}}
		if _, err := sg.NegotiatePlacementCapabilities(context.Background(), routingTestState()); err == nil || !strings.Contains(err.Error(), "唯一且排序") {
			t.Fatal("无效参与者未在查询前拒绝", participants, err)
		}
	}
}
