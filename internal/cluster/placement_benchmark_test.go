package cluster

import (
	"errors"
	"fmt"
	"testing"
)

// 控制面纯规划成本；不启动 Raft，不代表搬迁耗时或 MQTT 吞吐。
func BenchmarkPlacementScaleOut(b *testing.B) {
	benchmarkPlacementResize(b, false)
}

func BenchmarkPlacementScaleIn(b *testing.B) {
	benchmarkPlacementResize(b, true)
}

func benchmarkPlacementResize(b *testing.B, shrink bool) {
	for _, nodes := range []int{3, 7, 15, 31, 63} {
		from, to := nodes, nodes+1
		if shrink {
			from, to = to, from
		}
		b.Run(fmt.Sprintf("%d-to-%d", from, to), func(b *testing.B) {
			members := map[NodeID]string{}
			replicas := map[NodeID]uint64{}
			for i := 0; i < from; i++ {
				id := NodeID(fmt.Sprintf("node-%03d", i))
				members[id] = fmt.Sprintf("127.0.0.1:%d", 20000+i)
				replicas[id] = uint64(i + 1)
			}
			current, err := rendezvousPlacement(16, 64, 3, members)
			if err != nil {
				b.Fatal(err)
			}
			state := PlacementState{Version: 1, Generation: 2, Base: 16, Count: 64, Current: map[uint64]map[NodeID]PlacementReplica{}, HighWater: map[uint64]uint64{}}
			for shard, owners := range current {
				state.Current[shard] = map[NodeID]PlacementReplica{}
				state.HighWater[shard] = uint64(from)
				for id, addr := range owners {
					state.Current[shard][id] = PlacementReplica{ID: replicas[id], Address: addr}
				}
			}
			joined := NodeID(fmt.Sprintf("node-%03d", nodes))
			if shrink {
				delete(members, joined)
			} else {
				members[joined] = fmt.Sprintf("127.0.0.1:%d", 20000+nodes)
			}
			plan, err := state.PlanMembers(3, members)
			if err != nil && !errors.Is(err, ErrPlacementUnchanged) {
				b.Fatal(err)
			}
			moved := 0
			if err == nil && len(plan.Target) != int(state.Count) {
				b.Fatal("目标分片不完整")
			}
			for shard, target := range plan.Target {
				if len(target) != 3 {
					b.Fatal("RF 变化", target)
				}
				kept := 0
				for id, old := range state.Current[shard] {
					if target[id] == old {
						kept++
					}
				}
				_, affected := target[joined]
				if shrink {
					if affected {
						b.Fatal("缩容目标仍持有副本", shard)
					}
					_, affected = state.Current[shard][joined]
				}
				if affected {
					if kept != 2 {
						b.Fatal("单节点变更更换多个副本", shard)
					}
					moved++
				} else if kept != 3 {
					b.Fatal("无关分片发生迁移", shard)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := state.PlanMembers(3, members); err != nil && !errors.Is(err, ErrPlacementUnchanged) {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(moved), "moved-shards")
			b.ReportMetric(float64(moved)/192*100, "replicas-pct")
		})
	}
}
