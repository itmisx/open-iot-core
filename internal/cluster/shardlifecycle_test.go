package cluster

import (
	"context"
	"errors"
	"github.com/lni/dragonboat/v4"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTargetReplicaLifecycleRealRaft(t *testing.T) {
	groups, addrs := newTLSCluster(t, []NodeID{"a", "b"})
	layout := ShardLayout{Version: 1, Generation: 1, Base: 16, Count: 1, RF: 1, Replicas: map[NodeID]uint64{"a": 1}, Peers: map[NodeID]string{"a": addrs["a"]}}
	state, err := InitialPlacementState(layout)
	if err != nil {
		t.Fatal(err)
	}
	state, err = state.plan(map[uint64]map[NodeID]string{16: {"a": addrs["a"], "b": addrs["b"]}})
	if err != nil {
		t.Fatal(err)
	}
	var authority atomic.Pointer[PlacementState]
	authority.Store(&state)
	var prepared atomic.Int32
	shards := map[NodeID]*ShardGroup{}
	fsms := map[NodeID]*shardFSM{}
	for i, id := range []NodeID{"a", "b"} {
		f := newShardFSM()
		fsms[id] = f
		node := id
		sg, err := groups[id].StartSessionShards(ShardOptions{Layout: &layout, Count: 1, ReplicationFactor: 1,
			PlacementSource: func(context.Context) (PlacementState, error) { return *authority.Load(), nil },
			Replicas:        map[NodeID]uint64{id: uint64(i + 1)}, Peers: map[NodeID]string{id: addrs[id]}, Bootstrap: id == "a",
			PrepareReplica: func(shard, replica uint64, fresh bool) error {
				if node == "b" {
					if !fresh || replica != 2 {
						return errors.New("错误的 learner 身份")
					}
					prepared.Add(1)
				}
				return nil
			},
			Apply: f.apply, AppliedIndex: f.appliedIndex, SnapshotTo: func(uint64, io.Writer) error { return nil }, RestoreFrom: func(uint64, io.Reader) error { return nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		shards[id] = sg
		t.Cleanup(func() { _ = sg.Close() })
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for !shards["a"].Ready() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	leader := shards["a"].nh
	if _, err := leader.SyncPropose(ctx, leader.GetNoOPSession(16), []byte("before-learner")); err != nil {
		t.Fatal(err)
	}
	b := shards["b"]
	stale := state
	stale.Generation--
	if err := groups["a"].controlReplica(ctx, "b", stale, 16, 2, "start"); err == nil {
		t.Fatal("过期请求启动了 learner")
	}
	if prepared.Load() != 0 {
		t.Fatal("过期请求调用了准备回调")
	}
	progress, err := shards["a"].stepPlacementShard(ctx, state, 16, nil)
	if err != nil || progress.Step != migrationAdd {
		t.Fatal(progress, err)
	}
	for i := 0; i < 2; i++ {
		if err := groups["a"].controlReplica(ctx, "b", state, 16, 2, "start"); err != nil {
			t.Fatal(err)
		}
	}
	// learner 不得因为启动成功就被当作业务本地副本或就绪节点。
	if b.HasLocalReplica("device") || b.Ready() {
		t.Fatal("learner 提前承接数据面")
	}
	if _, err := leader.SyncPropose(ctx, leader.GetNoOPSession(16), []byte("during-catch-up")); err != nil {
		t.Fatal(err)
	}
	for {
		attempt, stop := context.WithTimeout(ctx, time.Second)
		err = groups["a"].controlReplica(attempt, "b", state, 16, 2, "barrier")
		stop()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
	}
	if prepared.Load() != 1 {
		t.Fatal("重复初始化", prepared.Load())
	}
	if got := fsms["b"].entries(16); len(got) != 2 || got[0] != "before-learner" || got[1] != "during-catch-up" {
		t.Fatalf("learner 未追平有序写入: %v", got)
	}
	if err := b.replicaBarrier(ctx, 16, 1); !errors.Is(err, ErrNotMember) {
		t.Fatal("屏障未校验生命期", err)
	}
	progress, err = shards["a"].stepPlacementShard(ctx, state, 16, nil)
	if err != nil || progress.Step != migrationPromote {
		t.Fatal(progress, err)
	}
	progress, err = shards["a"].stepPlacementShard(ctx, state, 16, nil)
	if err != nil || progress.Step != migrationComplete {
		t.Fatal(progress, err)
	}
	membership, err := leader.SyncGetShardMembership(ctx, 16)
	if err != nil || len(membership.Nodes) != 2 || len(membership.NonVotings) != 0 {
		t.Fatal(membership, err)
	}
	// 即使两个目标候选都已是 voter，也不能发布排除当前 leader 的路由。
	currentLeader, _, ready, err := leader.GetLeaderID(16)
	if err != nil || !ready {
		t.Fatal("无法取得迁移中的 leader", err)
	}
	for node, replica := range state.Target[16] {
		if replica.ID == currentLeader {
			continue
		}
		withoutLeader := state
		withoutLeader.Target = map[uint64]map[NodeID]PlacementReplica{16: {node: replica}}
		if err := shards[node].targetReplicaReady(ctx, withoutLeader, 16, replica.ID); err == nil || !strings.Contains(err.Error(), "尚未接管 leader") {
			t.Fatal("只凭 voter 身份发布了排除当前 leader 的路由", err)
		}
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.ensureTargetReplica(ctx, state, 16); !errors.Is(err, ErrClosed) {
		t.Fatal("关闭后仍能启动", err)
	}
	// 仍在途的目标恢复不能被当成初始 bootstrap 或业务副本。
	opt := *b.replicaOptions
	opt.State = &state
	opt.Replicas = map[NodeID]uint64{"b": 2}
	opt.Peers = map[NodeID]string{"b": addrs["b"]}
	var restarted *ShardGroup
	for {
		restarted, err = groups["b"].StartSessionShards(opt)
		if err == nil {
			break
		}
		if !errors.Is(err, dragonboat.ErrShardAlreadyExist) || ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	for {
		attempt, stop := context.WithTimeout(ctx, time.Second)
		err = restarted.replicaBarrier(attempt, 16, 2)
		stop()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
	}
	if restarted.HasLocalReplica("device") || restarted.Ready() {
		t.Fatal("在途恢复提前发布了目标路由")
	}
	if got := fsms["b"].entries(16); len(got) != 2 {
		t.Fatal("恢复丢失或重复了已应用数据", got)
	}
	if err := shards["a"].TargetsReady(ctx, state); err != nil {
		t.Fatal(err)
	}
	if err := shards["a"].ConfirmRouting(ctx, state); err == nil {
		t.Fatal("未提交路由阶段就确认交接")
	}
	routed, err := state.RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	authority.Store(&routed)
	if err := shards["a"].ConfirmRouting(ctx, routed); err != nil {
		t.Fatal(err)
	}
	if !restarted.HasLocalReplica("device") || !restarted.Ready() {
		t.Fatal("目标路由未生效")
	}
	if _, err := restarted.Propose("device", []byte("after-handoff")); err != nil {
		t.Fatal(err)
	}
	if err := restarted.replicaBarrier(ctx, 16, 2); err != nil {
		t.Fatal(err)
	}
	if got := fsms["b"].entries(16); len(got) != 3 || got[2] != "after-handoff" {
		t.Fatal("交接后写入未复制", got)
	}
	beforeRoute := restarted.routing.Load()
	if err := shards["a"].ConfirmRouting(ctx, routed); err != nil {
		t.Fatal(err)
	}
	if restarted.routing.Load() != beforeRoute {
		t.Fatal("重试替换了相同代路由缓存")
	}
	if err := shards["a"].TargetsSettled(ctx, routed); err != nil {
		t.Fatal(err)
	}
	settled, err := routed.SettledRecord()
	if err != nil {
		t.Fatal(err)
	}
	shrinking, err := settled.plan(map[uint64]map[NodeID]string{16: {"a": addrs["a"]}})
	if err != nil {
		t.Fatal(err)
	}
	authority.Store(&shrinking)
	progress, err = shards["a"].stepPlacementShard(ctx, shrinking, 16, nil)
	if !errors.Is(err, errMigrationHandoff) || progress.Step != migrationHandoff {
		t.Fatal("未交接就允许删除", progress, err)
	}
	shrinking, err = shrinking.RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	authority.Store(&shrinking)
	if err := shards["a"].ConfirmRouting(ctx, shrinking); err != nil {
		t.Fatal(err)
	}
	if err := shards["a"].RetireOldReplicas(ctx, shrinking); err == nil {
		t.Fatal("仍在 Raft 成员中就停止了旧副本")
	}
	if retired, err := replicaRetired(groups["b"].dir, 16, 2); err != nil || retired {
		t.Fatal("未完成迁移时提前持久化退役", retired, err)
	}
	permit := func(ctx context.Context, _ replicaMigration) error { return shards["a"].ConfirmRouting(ctx, shrinking) }
	progress, err = shards["a"].stepPlacementShard(ctx, shrinking, 16, permit)
	if err != nil || progress.Step != migrationRemove {
		t.Fatal(progress, err)
	}
	if err := shards["a"].TargetsSettled(ctx, shrinking); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := shards["a"].RetireOldReplicas(ctx, shrinking); err != nil {
			t.Fatal(err)
		}
	}
	// 已经停掉的旧副本直接确认，不再向目标重做一遍（CLU-318）；没停过的
	// 身份不得走这条近路。
	expired, stop := context.WithCancel(ctx)
	stop()
	if err := restarted.retireReplica(expired, shrinking, 16, 2); err != nil {
		t.Fatal("已退役的副本又重做了全量确认", err)
	}
	if err := restarted.retireReplica(expired, shrinking, 16, 99); err == nil {
		t.Fatal("没有退役记录的身份跳过了全量确认")
	}
	restarted.lifecycleMu.Lock()
	running := restarted.runningReplicas[16]
	restarted.lifecycleMu.Unlock()
	if running != 0 || restarted.HasLocalReplica("device") {
		t.Fatal("旧副本未退役")
	}
	// 退役响应返回后、控制面写入完成布局前崩溃：恢复仍会读到旧 Current。
	if err := restarted.Close(); err != nil {
		t.Fatal(err)
	}
	opt.State = &shrinking
	opt.PrepareReplica = func(shard, replica uint64, fresh bool) error {
		return nil
	}
	var retiredRestart *ShardGroup
	until := time.Now().Add(5 * time.Second)
	for {
		retiredRestart, err = groups["b"].StartSessionShards(opt)
		if err == nil {
			break
		}
		if !errors.Is(err, dragonboat.ErrShardAlreadyExist) || time.Now().After(until) {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Cleanup(func() { _ = retiredRestart.Close() })
	if retiredRestart.HasLocalReplica("device") {
		t.Fatal("退役窗口重启重新发布了旧副本")
	}
	retiredRestart.lifecycleMu.Lock()
	running = retiredRestart.runningReplicas[16]
	retiredRestart.lifecycleMu.Unlock()
	if running != 0 {
		t.Fatal("退役窗口重启重新启动了已退役身份", running)
	}
	// 模拟旧 start 已通过权威检查，但在退役后才取得本地生命周期锁。
	if err := retiredRestart.ensureTargetReplica(ctx, state, 16); err == nil {
		t.Fatal("迟到的已授权 start 复活了本地退役身份")
	}
	if err := shards["a"].ConfirmRouting(ctx, shrinking); err != nil {
		t.Fatal(err)
	}
	if err := shards["a"].RetireOldReplicas(ctx, shrinking); err != nil {
		t.Fatal(err)
	}
	if _, err := shards["a"].Propose("device", []byte("after-shrink")); err != nil {
		t.Fatal(err)
	}
	if err := retiredRestart.Close(); err != nil {
		t.Fatal(err)
	}
	rollback := shrinking
	rollback.RoutingTarget = false
	opt.State = &rollback
	if resurrected, err := groups["b"].StartSessionShards(opt); err == nil {
		_ = resurrected.Close()
		t.Fatal("旧路由仍要求已退役身份时未拒绝恢复")
	}
}
