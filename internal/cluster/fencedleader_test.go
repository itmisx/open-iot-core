package cluster

import (
	"sync/atomic"
	"testing"
)

func TestFencedLeaderInvalidatesAccessCache(t *testing.T) {
	p, err := newShardPlacement(16, map[NodeID]uint64{"a": 1, "b": 2, "c": 3}, 1, 3)
	if err != nil {
		t.Fatal(err)
	}
	s := &ShardGroup{base: 16, count: 1, replica: 9, placement: p,
		replicaNode: map[uint64]NodeID{1: "a", 2: "b", 3: "c"}, leaderCache: make([]atomic.Uint64, 1)}
	s.leaderCache[0].Store(1)
	if n, err := s.BalanceLeadersExcluding(map[NodeID]uint64{"a": 1}); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if got := s.leaderCache[0].Load(); got != 0 {
		t.Fatal("fenced cache retained", got)
	}
	s.leaderCache[0].Store(2)
	if _, err := s.BalanceLeadersExcluding(map[NodeID]uint64{"a": 1}); err != nil {
		t.Fatal(err)
	}
	if got := s.leaderCache[0].Load(); got != 2 {
		t.Fatal("healthy cache discarded", got)
	}
}
