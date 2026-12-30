package cluster

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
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
