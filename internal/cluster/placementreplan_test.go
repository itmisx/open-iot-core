package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

func replanFixture(t *testing.T) PlacementState {
	t.Helper()
	s, err := testPlacementState(t).plan(map[uint64]map[NodeID]string{
		16: {"a": "a:1", "c": "c:1", "d": "d:1"},
		17: {"a": "a:1", "c": "c:1", "d": "d:1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func replanDesired(replacement NodeID) map[uint64]map[NodeID]string {
	return map[uint64]map[NodeID]string{
		16: {"a": "a:1", "c": "c:1", replacement: string(replacement) + ":1"},
		17: {"a": "a:1", "c": "c:1", replacement: string(replacement) + ":1"},
	}
}

func TestPlacementReplanRetainsIdentitiesAcrossRepeatedFailure(t *testing.T) {
	s := replanFixture(t)
	before, _ := json.Marshal(s)
	next, err := s.replan(replanDesired("e"))
	if err != nil {
		t.Fatal(err)
	}
	if next.Version != 3 || next.Generation != s.Generation+1 || next.RoutingTarget || !reflect.DeepEqual(next.Current, s.Current) {
		t.Fatal("交接前重规划改变了有效布局", next)
	}
	for shard := next.Base; shard < next.Base+next.Count; shard++ {
		if next.Target[shard]["c"] != s.Target[shard]["c"] || next.Target[shard]["e"].ID != 12 || next.HighWater[shard] != 12 || next.Abandoned[shard]["d"] != s.Target[shard]["d"] {
			t.Fatal("重规划未保留身份或未记录废弃副本", next)
		}
	}
	raw, err := json.Marshal(next)
	if err != nil {
		t.Fatal(err)
	}
	var recovered PlacementState
	if err := json.Unmarshal(raw, &recovered); err != nil {
		t.Fatal(err)
	}
	second, err := recovered.replan(replanDesired("f"))
	if err != nil {
		t.Fatal(err)
	}
	for shard := second.Base; shard < second.Base+second.Count; shard++ {
		if second.HighWater[shard] != 13 || second.Target[shard]["f"].ID != 13 || len(second.Abandoned[shard]) != 2 || second.Abandoned[shard]["e"].ID != 12 {
			t.Fatal("恢复重规划复用了身份或丢弃了旧废弃集合", second)
		}
	}
	plans, err := second.migrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range plans {
		if len(p.Abandoned) != 2 || p.Abandoned[11] != "d:1" || p.Abandoned[12] != "e:1" || p.From[11] != "" || p.To[11] != "" {
			t.Fatal("废弃目标被混入有效布局", p)
		}
	}
	after, _ := json.Marshal(s)
	if string(before) != string(after) {
		t.Fatal("重规划修改了源记录")
	}
	second.Abandoned[16]["d"] = PlacementReplica{99, "changed"}
	if next.Abandoned[16]["d"].ID != 11 || recovered.Abandoned[16]["d"].ID != 11 {
		t.Fatal("重规划共享可变废弃集合")
	}
}

func TestPlacementReplanAfterHandoffUsesServingTarget(t *testing.T) {
	s, err := replanFixture(t).RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	next, err := s.replan(replanDesired("e"))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(next.Current, s.Target) || next.RoutingTarget {
		t.Fatal("交接后退回了旧 Current", next)
	}
	for shard := next.Base; shard < next.Base+next.Count; shard++ {
		if next.Abandoned[shard]["b"] != s.Current[shard]["b"] || len(next.Abandoned[shard]) != 1 {
			t.Fatal("交接后丢失旧布局遗留身份", next)
		}
		if next.Current[shard]["d"].ID != 11 || next.Target[shard]["e"].ID != 12 {
			t.Fatal("交接后的服务身份或新分配错误", next)
		}
	}
	routed, err := next.RouteTargetRecord()
	if err != nil || routed.Version != 3 || !routed.RoutingTarget {
		t.Fatal(routed, err)
	}
	settled, err := routed.SettledRecord()
	if err != nil || settled.Abandoned != nil || settled.Version != 3 || settled.HighWater[16] != 12 {
		t.Fatal("完成时回退了版本/身份或未清理意图", settled, err)
	}
	future, err := settled.plan(replanDesired("f"))
	if err != nil || future.Version != 3 || future.Target[16]["f"].ID != 13 {
		t.Fatal("后续普通迁移回退了身份或协议", future, err)
	}
}

func TestPlacementReplanRejectsUnsafeOrInvalidTargets(t *testing.T) {
	for name, mutate := range map[string]func(*PlacementState, map[uint64]map[NodeID]string){
		"无在途目标":     func(s *PlacementState, _ map[uint64]map[NodeID]string) { s.Target = nil },
		"代数耗尽":      func(s *PlacementState, _ map[uint64]map[NodeID]string) { s.Generation = ^uint64(0) },
		"身份耗尽":      func(s *PlacementState, _ map[uint64]map[NodeID]string) { s.HighWater[16] = ^uint64(0) },
		"缺少分片":      func(_ *PlacementState, d map[uint64]map[NodeID]string) { delete(d, 16) },
		"错误分片":      func(_ *PlacementState, d map[uint64]map[NodeID]string) { d[18] = d[16]; delete(d, 16) },
		"空分片":       func(_ *PlacementState, d map[uint64]map[NodeID]string) { d[16] = nil },
		"空节点":       func(_ *PlacementState, d map[uint64]map[NodeID]string) { d[16][""] = "z:1" },
		"改绑目标地址":    func(_ *PlacementState, d map[uint64]map[NodeID]string) { d[16]["c"] = "changed" },
		"地址冲突":      func(_ *PlacementState, d map[uint64]map[NodeID]string) { d[16]["e"] = "d:1" },
		"立即复用待退役主机": func(s *PlacementState, d map[uint64]map[NodeID]string) { s.RoutingTarget = true; d[16]["b"] = "b:1" },
	} {
		t.Run(name, func(t *testing.T) {
			s, desired := replanFixture(t), replanDesired("e")
			mutate(&s, desired)
			before, _ := json.Marshal(s)
			if _, err := s.replan(desired); err == nil {
				t.Fatal("接受不安全重规划")
			}
			after, _ := json.Marshal(s)
			if string(before) != string(after) {
				t.Fatal("拒绝后修改源记录")
			}
		})
	}
	s := replanFixture(t)
	if _, err := s.replan(replanDesired("d")); !errors.Is(err, ErrPlacementUnchanged) {
		t.Fatal("相同目标应为无变化", err)
	}
}

func TestPlacementStateValidatesAbandonedRecords(t *testing.T) {
	for name, mutate := range map[string]func(*PlacementState){
		"旧版本":   func(s *PlacementState) { s.Version = 2 },
		"稳定布局":  func(s *PlacementState) { s.Target = nil },
		"越界分片":  func(s *PlacementState) { s.Abandoned[18] = s.Abandoned[16] },
		"空集合":   func(s *PlacementState) { s.Abandoned[16] = nil },
		"重复ID":  func(s *PlacementState) { s.Abandoned[16]["d"] = PlacementReplica{1, "d:1"} },
		"复用主机":  func(s *PlacementState) { s.Abandoned[16]["a"] = PlacementReplica{11, "other"} },
		"重复地址":  func(s *PlacementState) { s.Abandoned[16]["d"] = PlacementReplica{11, "a:1"} },
		"超出高水位": func(s *PlacementState) { s.Abandoned[16]["d"] = PlacementReplica{13, "d:1"} },
	} {
		t.Run(name, func(t *testing.T) {
			s, err := replanFixture(t).replan(replanDesired("e"))
			if err != nil {
				t.Fatal(err)
			}
			mutate(&s)
			if err := s.Validate(); err == nil {
				t.Fatal("接受损坏废弃副本记录")
			}
		})
	}
}

func TestReplannedPlacementRequiresCapabilityAndAllParticipants(t *testing.T) {
	state, err := replanFixture(t).replan(replanDesired("e"))
	if err != nil {
		t.Fatal(err)
	}
	digest, _ := placementDigest(state)
	query := func(_ context.Context, node NodeID) (PlacementCapabilityReport, error) {
		return PlacementCapabilityReport{node, state.Generation, digest, placementCapabilities()}, nil
	}
	if _, err := negotiatePlacementReports(context.Background(), state, query); err == nil {
		t.Fatal("旧能力通过重规划协商")
	}
	var visited []NodeID
	agreement, err := negotiatePlacementReports(context.Background(), state, func(ctx context.Context, node NodeID) (PlacementCapabilityReport, error) {
		visited = append(visited, node)
		report, err := query(ctx, node)
		report.Supported = append(report.Supported, PlacementReplanCapability)
		return report, err
	})
	if err != nil || agreement.ValidateFor(state) != nil || !reflect.DeepEqual(visited, []NodeID{"a", "b", "c", "d", "e"}) {
		t.Fatal("废弃节点未参与能力确认", visited, agreement, err)
	}
	delete(agreement.Members, "d")
	if err := agreement.ValidateFor(state); err == nil {
		t.Fatal("遗漏废弃节点仍接受普通协商")
	}
}

func TestReplannedLayoutGuardNeverDowngrades(t *testing.T) {
	dir := t.TempDir()
	layout := &ShardLayout{Count: 2, RF: 0, Replicas: map[NodeID]uint64{"a": 1, "b": 9}}
	group := &ShardGroup{transport: &TLSGroup{dir: dir}, replicaOptions: &ShardOptions{Layout: layout}}
	state, err := replanFixture(t).replan(replanDesired("e"))
	if err != nil {
		t.Fatal(err)
	}
	if err := group.preparePlacementLayout(state); err != nil {
		t.Fatal(err)
	}
	if err := group.prepareDynamicLayout(); err != nil {
		t.Fatal(err)
	}
	want := makeSessionLayout(layout.Count, layout.RF, layout.Replicas)
	if err := ensureSessionLayout(dir, want, true); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, sessionLayoutName))
	if err != nil {
		t.Fatal(err)
	}
	var got sessionLayoutRecord
	if err := json.Unmarshal(raw, &got); err != nil || got.Version != 3 {
		t.Fatal("旧阶段准备/恢复降级了守卫", got, err)
	}
}

func TestReplannedCurrentRoutingCannotUndoTargetHandoff(t *testing.T) {
	old, err := replanFixture(t).RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	next, err := old.replan(replanDesired("e"))
	if err != nil {
		t.Fatal(err)
	}
	group := &ShardGroup{transport: &TLSGroup{id: "access"}, base: next.Base, count: next.Count}
	prior, err := routingSnapshotForState(old, "access", false)
	if err != nil {
		t.Fatal(err)
	}
	group.routing.Store(prior)
	if err := group.installReplannedCurrentRouting(context.Background(), next); err != nil {
		t.Fatal(err)
	}
	baseline := group.routing.Load()
	if baseline.generation != next.Generation || baseline.targetRouting || baseline.node(16, 11) != "d" || baseline.node(16, 9) != "" || baseline.node(16, 12) != "" {
		t.Fatal("使用了旧 Current、废弃副本或尚未追平的新目标", baseline)
	}
	if err := group.installReplannedCurrentRouting(context.Background(), next); err != nil || group.routing.Load() != baseline {
		t.Fatal("同代重复发布清空缓存", err)
	}
	routed, err := next.RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	if err := group.installTargetRouting(context.Background(), routed); err != nil {
		t.Fatal(err)
	}
	target := group.routing.Load()
	if err := group.installReplannedCurrentRouting(context.Background(), next); err == nil || group.routing.Load() != target {
		t.Fatal("迟到的基准发布覆盖了已交接目标", err)
	}
}

func TestReplannedLayoutGuardConcurrentVersions(t *testing.T) {
	for round := 0; round < 32; round++ {
		dir := t.TempDir()
		layout := &ShardLayout{Count: 1, RF: 1, Replicas: map[NodeID]uint64{"a": 1}}
		group := &ShardGroup{transport: &TLSGroup{dir: dir}, replicaOptions: &ShardOptions{Layout: layout}}
		start := make(chan struct{})
		results := make(chan error, 8)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			minimum := 2 + i%2
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				results <- group.prepareLayoutVersion(minimum)
			}()
		}
		close(start)
		wg.Wait()
		close(results)
		for err := range results {
			if err != nil {
				t.Fatal(err)
			}
		}
		raw, err := os.ReadFile(filepath.Join(dir, sessionLayoutName))
		if err != nil {
			t.Fatal(err)
		}
		var got sessionLayoutRecord
		if err := json.Unmarshal(raw, &got); err != nil || got.Version != 3 {
			t.Fatalf("并发准备降级守卫: round=%d record=%+v err=%v", round, got, err)
		}
	}
}

func TestReplannedLayoutGuardRejectsClosedGroup(t *testing.T) {
	dir := t.TempDir()
	group := &ShardGroup{transport: &TLSGroup{dir: dir}, replicaOptions: &ShardOptions{Layout: &ShardLayout{Count: 1, RF: 1, Replicas: map[NodeID]uint64{"a": 1}}}, lifecycleClosed: true}
	if err := group.prepareLayoutVersion(3); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed group prepared guard: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, sessionLayoutName)); !os.IsNotExist(err) {
		t.Fatalf("closed group changed guard: %v", err)
	}
}

func TestPlacementReplanRealRaftBeforeAndAfterHandoff(t *testing.T) {
	for _, scenario := range []string{"unstarted", "stopped-learner", "published-target"} {
		t.Run(scenario, func(t *testing.T) {
			afterHandoff := scenario == "published-target"
			groups, addrs := newTLSCluster(t, []NodeID{"a", "b", "c"})
			layout := ShardLayout{Version: 1, Generation: 1, Base: 16, Count: 1, RF: 1,
				Replicas: map[NodeID]uint64{"a": 1}, Peers: map[NodeID]string{"a": addrs["a"]}}
			initial, err := InitialPlacementState(layout)
			if err != nil {
				t.Fatal(err)
			}
			desired := map[uint64]map[NodeID]string{16: {"b": addrs["b"]}}
			if !afterHandoff {
				desired[16]["a"] = addrs["a"]
			}
			first, err := initial.plan(desired)
			if err != nil {
				t.Fatal(err)
			}
			var authority atomic.Pointer[PlacementState]
			authority.Store(&first)
			shards, fsms := map[NodeID]*ShardGroup{}, map[NodeID]*shardFSM{}
			for i, id := range []NodeID{"a", "b", "c"} {
				f := newShardFSM()
				fsms[id] = f
				sg, err := groups[id].StartSessionShards(ShardOptions{Layout: &layout, Count: 1, ReplicationFactor: 1,
					Replicas: map[NodeID]uint64{id: uint64(i + 1)}, Peers: map[NodeID]string{id: addrs[id]}, Bootstrap: id == "a",
					PlacementSource: func(context.Context) (PlacementState, error) { return *authority.Load(), nil },
					PrepareReplica:  func(uint64, uint64, bool) error { return nil },
					Apply:           f.apply, AppliedIndex: f.appliedIndex, SnapshotTo: func(uint64, io.Writer) error { return nil }, RestoreFrom: func(uint64, io.Reader) error { return nil },
				})
				if err != nil {
					t.Fatal(err)
				}
				shards[id] = sg
				t.Cleanup(func() { _ = sg.Close() })
			}
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			pause := func() {
				t.Helper()
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(20 * time.Millisecond):
				}
			}
			for !shards["a"].Ready() {
				pause()
			}
			if _, err := shards["a"].Propose("device", []byte("before-replan")); err != nil {
				t.Fatal(err)
			}
			leader := func() *ShardGroup {
				t.Helper()
				for {
					for _, group := range shards {
						group.lifecycleMu.Lock()
						local := group.runningReplicas[16]
						group.lifecycleMu.Unlock()
						id, _, ready, err := group.nh.GetLeaderID(16)
						if err == nil && ready && local != 0 && id == local {
							return group
						}
					}
					pause()
				}
			}
			advance := func(state PlacementState, handoff migrationHandoffCheck) replicaMigrationProgress {
				t.Helper()
				attempt, stop := context.WithTimeout(ctx, time.Second)
				defer stop()
				p, err := leader().stepPlacementShard(attempt, state, 16, handoff)
				if err != nil && !errors.Is(err, errMigrationHandoff) && !errors.Is(err, dragonboat.ErrShardNotReady) && !errors.Is(err, dragonboat.ErrRejected) && !errors.Is(err, dragonboat.ErrTimeout) && !errors.Is(err, context.DeadlineExceeded) && err.Error() != dragonboat.ErrShardNotReady.Error() {
					t.Fatal(p, err)
				}
				return p
			}
			if scenario != "unstarted" {
				if p := advance(first, nil); p.Step != migrationAdd {
					t.Fatal(p)
				}
			}
			if afterHandoff {
				for {
					advance(first, nil)
					attempt, stop := context.WithTimeout(ctx, time.Second)
					err := shards["a"].TargetsReady(attempt, first)
					stop()
					if err == nil {
						break
					}
					pause()
				}
				first, err = first.RouteTargetRecord()
				if err != nil {
					t.Fatal(err)
				}
				authority.Store(&first)
				if err := shards["a"].ConfirmRouting(ctx, first); err != nil {
					t.Fatal(err)
				}
			} else if scenario == "stopped-learner" {
				// 停掉已加入的 learner，控制面继续在线；不冒充整机离线恢复验收。
				b := shards["b"]
				b.lifecycleMu.Lock()
				err = b.nh.StopReplica(16, 2)
				delete(b.runningReplicas, 16)
				b.lifecycleMu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
			}
			retained, abandoned := NodeID("a"), NodeID("b")
			if afterHandoff {
				retained, abandoned = "b", "a"
			}
			next, err := first.replan(map[uint64]map[NodeID]string{16: {retained: addrs[retained], "c": addrs["c"]}})
			if err != nil {
				t.Fatal(err)
			}
			authority.Store(&next)
			for {
				advance(next, nil)
				attempt, stop := context.WithTimeout(ctx, time.Second)
				err := shards[retained].TargetsReady(attempt, next)
				stop()
				if err == nil {
					break
				}
				pause()
			}
			routed, err := next.RouteTargetRecord()
			if err != nil {
				t.Fatal(err)
			}
			authority.Store(&routed)
			if err := shards[retained].ConfirmRouting(ctx, routed); err != nil {
				t.Fatal(err)
			}
			if err := shards[retained].TargetsSettled(ctx, routed); err == nil {
				t.Fatal("废弃身份尚未清理就宣告收敛")
			}
			permit := func(ctx context.Context, _ replicaMigration) error {
				return shards[retained].ConfirmRouting(ctx, routed)
			}
			for {
				p := advance(routed, permit)
				if p.Step == migrationComplete {
					break
				}
				pause()
			}
			if err := shards[retained].TargetsSettled(ctx, routed); err != nil {
				t.Fatal(err)
			}
			if err := shards[retained].RetireOldReplicas(ctx, routed); err != nil {
				t.Fatal(err)
			}
			old := routed.Abandoned[16][abandoned]
			if retired, err := replicaRetired(groups[abandoned].dir, 16, old.ID); err != nil || !retired {
				t.Fatal("废弃身份没有本地持久退役标记", retired, err)
			}
			assertReplicaTombstone(t, leader().nh, 16, old.ID)
			if !afterHandoff {
				if err := shards[abandoned].ensureTargetReplica(ctx, first, 16); err == nil {
					t.Fatal("迟到的旧目标启动复活了废弃 learner")
				}
			}
			if _, err := shards["c"].Propose("device", []byte("after-replan")); err != nil {
				t.Fatal(err)
			}
			if err := shards["c"].replicaBarrier(ctx, 16, routed.Target[16]["c"].ID); err != nil {
				t.Fatal(err)
			}
			if got := fsms["c"].entries(16); !reflect.DeepEqual(got, []string{"before-replan", "after-replan"}) {
				t.Fatal("新副本丢失数据", got)
			}
		})
	}
}
