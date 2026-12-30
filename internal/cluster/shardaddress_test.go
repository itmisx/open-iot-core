package cluster

import (
	"errors"
	"sync/atomic"
	"testing"
)

type countedAddressMembership struct {
	replicationGroup
	reads atomic.Int64
}

func (g *countedAddressMembership) Members() []Member {
	g.reads.Add(1)
	return g.replicationGroup.Members()
}

func TestPlacedProposalDoesNotReadMetadataMembership(t *testing.T) {
	groups, _ := newTLSPair(t)
	a := groups["a"]
	counted := &countedAddressMembership{replicationGroup: a.g()}
	a.group.Store(&groupRef{g: counted})
	state := PlacementState{Version: 1, Generation: 1, Base: 16, Count: 1,
		Current:   map[uint64]map[NodeID]PlacementReplica{16: {"b": {ID: 2, Address: a.peers["b"]}}},
		HighWater: map[uint64]uint64{16: 2}}
	route, err := routingSnapshotForState(state, "a", false)
	if err != nil {
		t.Fatal(err)
	}
	s := &ShardGroup{transport: a}
	s.routing.Store(route)
	// b没有数据组；必须收到其明确拒绝，证明实际完成mTLS转发而非本地短路。
	if _, err := s.proposePlaced(16, []byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Fatal("unexpected target response", err)
	}
	if reads := counted.reads.Load(); reads != 0 {
		t.Fatalf("data proposal performed %d metadata membership reads", reads)
	}
}
