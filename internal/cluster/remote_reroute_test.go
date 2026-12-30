package cluster

import (
	"encoding/gob"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestSafeRerouteAcceptsRecoveredRemoteLeader(t *testing.T) {
	groups, addrs := newTLSPair(t)
	_ = waitLeader(t, []*TLSGroup{groups["a"], groups["b"]}, 10*time.Second)
	replicas := replicasOf(addrs)
	fsms := map[NodeID]*shardFSM{"a": newShardFSM(), "b": newShardFSM()}
	shards := map[NodeID]*ShardGroup{}
	for _, id := range []NodeID{"a", "b"} {
		sg, err := groups[id].StartSessionShards(ShardOptions{Count: 1, Replicas: replicas, Peers: addrs, Bootstrap: id == "a", Apply: fsms[id].apply, AppliedIndex: fsms[id].appliedIndex, SnapshotTo: func(uint64, io.Writer) error { return nil }, RestoreFrom: func(uint64, io.Reader) error { return nil }, ApplyTimeout: 2 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		shards[id] = sg
		t.Cleanup(func() { _ = sg.Close() })
	}
	deadline := time.Now().Add(10 * time.Second)
	for !shards["a"].Ready() || !shards["b"].Ready() {
		if time.Now().After(deadline) {
			t.Fatal("shards not ready")
		}
		time.Sleep(20 * time.Millisecond)
	}
	leader, _, ready, err := shards["a"].nh.GetLeaderID(shardSessionBase)
	if err != nil || !ready {
		t.Fatal(leader, ready, err)
	}
	leaderID := shards["a"].replicaNode[leader]
	follower := NodeID("a")
	if leaderID == follower {
		follower = "b"
	}
	// A request was explicitly rejected before proposal while this remote leader
	// was unavailable. Its identity can remain unchanged when it becomes ready.
	start := time.Now()
	if _, err := shards[follower].proposeAfterLeaderChange(shardSessionBase, leader, []byte("once-after-recovery")); err != nil {
		t.Fatal("healthy remote leader with unchanged ID was never retried", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("waited for an unnecessary leader identity change")
	}
	if got := fsms[leaderID].count(shardSessionBase); got != 1 {
		t.Fatalf("applied %d commands, want exactly one", got)
	}
	// A reply proving only an uncertain outcome must not be retried, even when
	// the next attempt could reach the healthy leader through a fresh connection.
	transport := groups[follower]
	transport.pool.drop(leaderID)
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	transport.pool.put(leaderID, &peerConn{c: client, addr: addrs[leaderID], enc: gob.NewEncoder(client), dec: gob.NewDecoder(client)})
	done := make(chan struct{})
	go func() {
		defer close(done)
		var request wireMsg
		if gob.NewDecoder(server).Decode(&request) == nil {
			_ = gob.NewEncoder(server).Encode(wireResp{Err: ErrNoQuorum.Error()})
		}
	}()
	if _, err := shards[follower].proposeAfterLeaderChange(shardSessionBase, leader, []byte("uncertain-do-not-replay")); !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("uncertain outcome was hidden: %v", err)
	}
	<-done
	if got := fsms[leaderID].count(shardSessionBase); got != 1 {
		t.Fatalf("uncertain command replayed: %d applies", got)
	}

}
