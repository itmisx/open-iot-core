package cluster

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestMetadataVoterLimitConcurrentAdmission(t *testing.T) {
	ca, key, pem := mintCA(t)
	addrs := map[NodeID]string{"a": freeAddr(t), "b": freeAddr(t), "c": freeAddr(t)}
	groups := make(map[NodeID]*TLSGroup)
	for i, id := range []NodeID{"a", "b", "c"} {
		cold := &fakeCold{}
		peers, replicas := map[NodeID]string{id: addrs[id]}, map[NodeID]uint64{id: uint64(i + 1)}
		g, err := ListenTLS(TLSOptions{ID: id, Addr: addrs[id], Peers: peers, Replicas: replicas, TLS: mintNode(t, ca, key, pem, string(id), int64(20+i)), Dir: t.TempDir(), Bootstrap: id == "a",
			Apply: cold.apply, AppliedIndex: cold.index, SnapshotTo: cold.snapshot, RestoreFrom: cold.restore})
		if err != nil {
			t.Fatal(err)
		}
		groups[id] = g
		t.Cleanup(func() { _ = g.Close() })
	}
	a := groups["a"]
	waitLeader(t, []*TLSGroup{a}, 15*time.Second)
	var wg sync.WaitGroup
	results := make(chan error, 2)
	start := make(chan struct{})
	for i, id := range []NodeID{"b", "c"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results <- a.AddVotingMemberWithinLimit(id, addrs[id], uint64(i+2), 2)
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("并发争抢一个投票名额成功数=%d", successes)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ms, err := a.g().(*dragonGroup).nh.SyncGetShardMembership(ctx, metaShardID)
	if err != nil || len(ms.Nodes) != 2 {
		t.Fatalf("投票上限失效: %+v %v", ms, err)
	}
	if err := a.Propose([]byte("bounded-quorum")); err != nil {
		t.Fatal(err)
	}
}
