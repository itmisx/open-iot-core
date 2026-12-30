package cluster

import (
	"context"
	"errors"
	"io"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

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
