package cluster

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func routingTestState() PlacementState {
	return PlacementState{Version: 1, Generation: 2, Base: 16, Count: 2,
		Current: map[uint64]map[NodeID]PlacementReplica{
			16: {"a": {11, "a:1"}, "b": {22, "b:1"}},
			17: {"a": {22, "a:1"}, "b": {11, "b:1"}},
		}, HighWater: map[uint64]uint64{16: 22, 17: 22}}
}

func TestShardRoutingUsesPerShardIdentity(t *testing.T) {
	state := routingTestState()
	route, err := routingSnapshotForState(state, "a", false)
	if err != nil {
		t.Fatal(err)
	}
	if route.local(16) != 11 || route.local(17) != 22 || route.node(16, 11) != "a" || route.node(17, 11) != "b" {
		t.Fatal("跨分片身份混淆")
	}
	s := &ShardGroup{base: 16, count: 2, replica: 999}
	s.routing.Store(route)
	seen := map[uint64]bool{}
	for i := 0; len(seen) < 2 && i < 100; i++ {
		key := fmt.Sprint(i)
		shard := s.ShardOf(key)
		seen[shard] = true
		if !s.HasLocalReplica(key) || !s.HasLocalReplicaBytes([]byte(key)) {
			t.Fatal("错误使用共享副本号")
		}
		want := NodeID("a")
		if shard == 17 {
			want = "b"
		}
		if node, ok := s.PreferredNode(key); !ok || node != want {
			t.Fatal(shard, node, ok)
		}
		nodes := s.ReplicaNodes(key)
		if len(nodes) != 2 || nodes[0] != want {
			t.Fatal(nodes)
		}
	}
	if len(seen) != 2 {
		t.Fatal("未覆盖全部分片")
	}
	// 公开的副本切片与输入状态都不能反向修改已发布路由。
	state.Current[16]["a"] = PlacementReplica{99, "a:changed"}
	if route.local(16) != 11 || route.addresses[16][11] != "a:1" {
		t.Fatal("快照持有输入映射")
	}
	old := s.PlacementFingerprint()
	route2, err := routingSnapshotForState(routingTestState(), "b", false)
	if err != nil {
		t.Fatal(err)
	}
	s.routing.Store(route2)
	if s.PlacementFingerprint() == old {
		t.Fatal("指纹未区分逐分片本地身份")
	}
}

func TestShardRoutingConcurrentPublication(t *testing.T) {
	state := routingTestState()
	a, err := routingSnapshotForState(state, "a", false)
	if err != nil {
		t.Fatal(err)
	}
	state.Generation++
	state.Current[16] = map[NodeID]PlacementReplica{"c": {11, "c:1"}, "d": {22, "d:1"}}
	state.Current[17] = map[NodeID]PlacementReplica{"c": {22, "c:1"}, "d": {11, "d:1"}}
	b, err := routingSnapshotForState(state, "c", false)
	if err != nil {
		t.Fatal(err)
	}
	s := &ShardGroup{base: 16, count: 2}
	s.routing.Store(a)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 3000; j++ {
				nodes := s.ReplicaNodes("client")
				if !(reflect.DeepEqual(nodes, []NodeID{"a", "b"}) || reflect.DeepEqual(nodes, []NodeID{"b", "a"}) || reflect.DeepEqual(nodes, []NodeID{"c", "d"}) || reflect.DeepEqual(nodes, []NodeID{"d", "c"})) {
					t.Errorf("混合路由快照: %v", nodes)
					return
				}
			}
		}()
	}
	for i := 0; i < 3000; i++ {
		s.routing.Store(b)
		s.routing.Store(a)
	}
	wg.Wait()
	if a.node(16, 11) != "a" {
		t.Fatal("发布新快照改坏旧快照")
	}
}

func TestInitialRoutingPreservesPlacementAndFingerprint(t *testing.T) {
	p, err := newShardPlacement(16, map[NodeID]uint64{"a": 1, "b": 2, "c": 3}, 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	s := &ShardGroup{base: 16, count: 4, replica: 2, placement: p, replicaNode: map[uint64]NodeID{1: "a", 2: "b", 3: "c"}}
	s.replicaOptions = &ShardOptions{Peers: map[NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1"}}
	before := s.PlacementFingerprint()
	route := initialRoutingSnapshot(s)
	s.routing.Store(route)
	if s.PlacementFingerprint() != before {
		t.Fatal("初始快照改变历史迁移指纹")
	}
	s.placement.byShard[0][0] = 99
	s.replicaNode[1] = "other"
	s.replicaOptions.Peers["a"] = "a:changed"
	if route.placement.members(16)[0] != 1 || route.node(16, 1) != "a" || route.addresses[16][1] != "a:1" {
		t.Fatal("初始快照未复制可变映射")
	}
}

func TestShardRoutingLeaderCacheDoesNotCrossSnapshots(t *testing.T) {
	state := routingTestState()
	old, err := routingSnapshotForState(state, "a", false)
	if err != nil {
		t.Fatal(err)
	}
	state.Generation++
	fresh, err := routingSnapshotForState(state, "a", false)
	if err != nil {
		t.Fatal(err)
	}
	s := &ShardGroup{base: 16, count: 2}
	s.routing.Store(old)
	s.rememberLeader(16, 11)
	if old.leaderCache[0].Load() != 11 {
		t.Fatal("未缓存有效 leader")
	}
	s.routing.Store(fresh)
	// 模拟旧路由的远程状态响应在新布局发布后才到达。
	s.rememberLeaderIn(*old, 16, 22)
	if fresh.leaderCache[0].Load() != 0 {
		t.Fatal("旧请求污染新代缓存")
	}
	s.rememberLeader(16, 99)
	if fresh.leaderCache[0].Load() != 0 {
		t.Fatal("缓存了不属于放置的副本")
	}
}

type countedAddressMembership struct {
	replicationGroup
	reads atomic.Int64
}

func (g *countedAddressMembership) Members(ctx context.Context) []Member {
	g.reads.Add(1)
	return g.replicationGroup.Members(ctx)
}

// blockedMembership 模拟失去多数派：成员读一直没有结果，直到 ctx 被取消。
type blockedMembership struct {
	countedAddressMembership
	entered chan struct{}
}

func (g *blockedMembership) Members(ctx context.Context) []Member {
	g.reads.Add(1)
	select {
	case g.entered <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
	case <-time.After(time.Second): // 与真实实现一样有界，只是短一些。
	}
	return nil
}

// 失去多数派时，就绪探测只等一次成员读，而且关闭能立即叫停它（CLU-322）。
// 逐副本各等一次就会把等待乘以副本数，零副本节点曾因此 15 秒都退不出去。
func TestRemoteReadinessReadsMembersOnceAndStopsOnCancel(t *testing.T) {
	groups, _ := newTLSPair(t)
	a := groups["a"]
	real := a.g()
	blocked := &blockedMembership{entered: make(chan struct{}, 1)}
	blocked.replicationGroup = real
	a.group.Store(&groupRef{g: blocked})
	defer a.group.Store(&groupRef{g: real})
	state := PlacementState{Version: 1, Generation: 1, Base: 16, Count: 1,
		Current: map[uint64]map[NodeID]PlacementReplica{16: {
			"x": {ID: 2, Address: "127.0.0.1:1"}, "y": {ID: 3, Address: "127.0.0.1:2"}, "z": {ID: 4, Address: "127.0.0.1:3"}}},
		HighWater: map[uint64]uint64{16: 4}}
	route, err := routingSnapshotForState(state, "a", false)
	if err != nil {
		t.Fatal(err)
	}
	s := &ShardGroup{base: 16, count: 1, transport: a, nh: real.(*dragonGroup).nh}
	s.routing.Store(route)
	if s.RemoteAccessReady(context.Background()) {
		t.Fatal("对端都不可达却报告就绪")
	}
	if reads := blocked.reads.Load(); reads != 1 {
		t.Fatalf("一次探测读了 %d 遍成员表，期望 1", reads)
	}
	<-blocked.entered
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan bool, 1)
	go func() { done <- s.RemoteAccessReady(ctx) }()
	<-blocked.entered
	cancel()
	select {
	case ready := <-done:
		if ready {
			t.Fatal("被叫停的探测报告就绪")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("取消之后探测仍在等成员表")
	}
	// 关闭叫停全部成员读：在途的立即返回，之后回最近一次读到的列表。
	a.lastMembers.Store(&[]Member{{ID: "late-joiner", Addr: "known"}})
	members := make(chan []Member, 1)
	go func() { members <- a.Members() }()
	<-blocked.entered
	a.StopMemberReads()
	select {
	case got := <-members:
		if len(got) != 1 || got[0].ID != "late-joiner" {
			t.Fatalf("叫停之后没有沿用最近的成员列表: %+v", got)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("叫停之后成员读仍在等")
	}
	if addr := a.addrOf("late-joiner"); addr != "known" {
		t.Fatalf("叫停之后丢了后加入节点的地址: %q", addr)
	}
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

type noEvictionMembershipRead struct{ replicationGroup }

func (noEvictionMembershipRead) Members(context.Context) []Member {
	panic("驱逐通知不应读取共识成员表")
}

func TestEvictionUsesKnownAddressWithoutConsensus(t *testing.T) {
	for _, learned := range []bool{false, true} {
		name := "configured"
		if learned {
			name = "authenticated"
		}
		t.Run(name, func(t *testing.T) {
			g := &TLSGroup{id: "a", reqTO: time.Second}
			g.group.Store(&groupRef{g: noEvictionMembershipRead{}})
			if learned {
				g.learned = map[string]NodeID{"known-address": "b"}
			} else {
				g.peers = map[NodeID]string{"b": "known-address"}
			}
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			g.pool.put("b", &peerConn{c: client, addr: "known-address", enc: gob.NewEncoder(client), dec: gob.NewDecoder(client)})
			done := make(chan error, 1)
			go func() {
				var req wireMsg
				if err := gob.NewDecoder(server).Decode(&req); err != nil {
					done <- err
					return
				}
				valid := req.Kind == wireOwnershipKind && req.Ownership != nil && req.Ownership.Eviction != nil && req.Ownership.Eviction.ClientID == "device"
				done <- gob.NewEncoder(server).Encode(wireResp{OK: valid})
			}()
			if err := g.forwardOwnershipEviction("b", Eviction{ClientID: "device"}); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
