package cluster

import (
	"context"
	"errors"
	"fmt"
	dbconfig "github.com/lni/dragonboat/v4/config"
	"io"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"
)

// 慢状态机模拟新副本回放：同一NodeHost上的另一分片仍须能提交，不能
// 仅靠Raft日志独立就假定状态机应用也是独立的。
func TestShardApplyIsolation(t *testing.T) {
	groups, addrs := newTLSCluster(t, []NodeID{"a"})
	g := groups["a"]
	waitLeader(t, []*TLSGroup{g}, 10*time.Second)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	start := func(base uint64, slow bool) *ShardGroup {
		fsm := newShardFSM()
		sg, err := g.StartShardGroup(ShardOptions{
			Base: base, Count: 1, LayoutName: fmt.Sprintf("isolation-%d.json", base),
			Replicas: replicasOf(addrs), Peers: addrs, Bootstrap: true,
			Apply: func(shard, index uint64, data []byte) (uint64, error) {
				if slow {
					close(entered)
					<-release
				}
				return fsm.apply(shard, index, data)
			}, AppliedIndex: fsm.appliedIndex,
			SnapshotTo:   func(uint64, io.Writer) error { return nil },
			RestoreFrom:  func(uint64, io.Reader) error { return nil },
			ApplyTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sg.Close() })
		deadline := time.Now().Add(10 * time.Second)
		for !sg.Ready() && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if !sg.Ready() {
			t.Fatal("分片未就绪", base)
		}
		return sg
	}
	shadow, session := start(2, true), start(18, false)
	slowDone := make(chan error, 1)
	go func() { _, err := shadow.ProposeShard(2, []byte("replay")); slowDone <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("未进入受阻状态机")
	}
	fastDone := make(chan error, 1)
	go func() { _, err := session.ProposeShard(18, []byte("checkpoint")); fastDone <- err }()
	select {
	case err := <-fastDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("影子分片应用阻塞了独立会话分片")
	}
	unblock()
	if err := <-slowDone; err != nil {
		t.Fatal(err)
	}
}

func TestApplyIsolationCoversSupportedShardRange(t *testing.T) {
	got, original := isolatedApplyEngineConfig(), dbconfig.GetDefaultEngineConfig()
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
	seen := make(map[uint64]uint64)
	for shard := uint64(1); shard < shardSessionBase+64; shard++ {
		slot := shard % got.ApplyShards
		if previous, exists := seen[slot]; exists {
			t.Fatalf("分片%d与%d共享应用线程", previous, shard)
		}
		seen[slot] = shard
	}
	got.ApplyShards = original.ApplyShards
	if got != original {
		t.Fatal("隔离应用线程修改了其他执行/日志分区参数")
	}
}

func TestApplyIsolationReopensDefaultEngineData(t *testing.T) {
	dir, addr, cold := t.TempDir(), freeLocalAddr(t), &fakeCold{}
	old := startSingleNode(t, dir, addr, cold)
	oldClosed := false
	defer func() {
		if !oldClosed {
			old.Close()
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		leader, _, ready, err := old.GetLeaderID(metaShardID)
		if err == nil && ready && leader == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := old.SyncPropose(ctx, old.GetNoOPSession(metaShardID), []byte("before")); err != nil {
		t.Fatal(err)
	}
	before := cold.index()
	old.Close()
	oldClosed = true
	g, err := newDragonGroup(DragonOptions{
		ID: "a", Dir: dir, Replicas: map[NodeID]uint64{"a": 1}, Peers: map[NodeID]string{"a": addr},
		Apply: cold.apply, AppliedIndex: cold.index, SnapshotTo: cold.snapshot, RestoreFrom: cold.restore,
		Transport: &dragonTransportFactory{dial: func(string) (net.Conn, error) { return nil, errors.New("单节点不应拨号") }},
		Bootstrap: true, RTT: 50 * time.Millisecond, ApplyTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	deadline = time.Now().Add(10 * time.Second)
	for !g.IsLeader() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !g.IsLeader() {
		t.Fatal("升级后未当选")
	}
	if err := g.Propose([]byte("after")); err != nil {
		t.Fatal(err)
	}
	if got := cold.seen(); !reflect.DeepEqual(got, []string{"before", "after"}) {
		t.Fatal(got)
	}
	if cold.index() <= before {
		t.Fatal("原盘恢复后日志未递增")
	}
}
