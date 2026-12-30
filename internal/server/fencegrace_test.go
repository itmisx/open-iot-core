package server

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
)

func TestFenceGraceRequiresFullPeriodAfterObservation(t *testing.T) {
	var grace fenceGracePeriod
	start := time.Now()
	if grace.elapsed("a", 1, start) || grace.elapsed("a", 1, start.Add(clusterServiceLeaseTTL-time.Nanosecond)) {
		t.Fatal("未等满期限")
	}
	if !grace.elapsed("a", 1, start.Add(clusterServiceLeaseTTL)) {
		t.Fatal("恰好到期仍拒绝")
	}
	if grace.elapsed("b", 2, start.Add(clusterServiceLeaseTTL)) {
		t.Fatal("其他节点沿用旧等待")
	}
	if !grace.elapsed("a", 1, start.Add(clusterServiceLeaseTTL)) {
		t.Fatal("其他围栏重置了原等待")
	}
	if grace.elapsed("a", 3, start.Add(clusterServiceLeaseTTL)) {
		t.Fatal("新围栏代数沿用旧等待")
	}
}

func TestFencedRetirementRequiresCompleteFenceConfirmation(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) { clusterConfig(t, c, "a") })
	r.start()
	ctx := context.Background()
	if err := r.s.finishNodeRetirement(ctx, "a"); err == nil || len(r.s.fenceGrace) != 0 {
		t.Fatal("未授权退役产生等待证据", err)
	}
	// 已接纳但离线的非投票控制节点，不持有任何数据分片。
	if err := r.s.repl.AddNonVotingMember("retired", freeAddr(t), 2); err != nil {
		t.Fatal(err)
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(before, &record); err != nil {
		t.Fatal(err)
	}
	// 注入控制节点的持久围栏/排除事实；此项不模拟数据搬迁。
	record.Version, record.FenceGeneration = 3, 1
	record.FencedNodes = map[cluster.NodeID]uint64{"retired": 1}
	record.ExcludedNodes = map[cluster.NodeID]bool{"retired": true}
	after, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeShardLayouts(after); err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(ctx, before, after); err != nil {
		t.Fatal(err)
	}
	if err := r.s.finishNodeRetirement(ctx, "retired"); !errors.Is(err, errFenceGracePending) {
		t.Fatal("未等待旧许可过期", err)
	}
	// Another un-fenced receiver is unavailable. Expiry must not let the
	// coordinator substitute its own acknowledgement for that participant.
	if err := r.s.repl.AddNonVotingMember("witness", freeAddr(t), 3); err != nil {
		t.Fatal(err)
	}
	r.s.retirementMu.Lock()
	r.s.fenceGrace["retired"] = fenceObservation{generation: 1, started: time.Now().Add(-clusterServiceLeaseTTL)}
	r.s.retirementMu.Unlock()
	attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
	err = r.s.finishNodeRetirement(attempt, "retired")
	cancel()
	if err == nil {
		t.Fatal("missing receiver confirmation allowed retirement")
	}
	membersBefore, err := r.s.repl.ReadMembers(ctx)
	if err != nil || len(membersBefore) != 3 {
		t.Fatal("failed confirmation removed member", membersBefore, err)
	}
	// Test-only removal of the unavailable witness restores a complete domain.
	if err := r.s.repl.RemoveMember("witness"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		err = r.s.finishNodeRetirement(ctx, "retired")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("offline fenced retirement failed", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	members, err := r.s.repl.ReadMembers(ctx)
	if err != nil || len(members) != 1 || members[0].ID != "a" {
		t.Fatal("fenced offline member not removed", members, err)
	}

}

func TestFenceGraceRestartAndClockRegression(t *testing.T) {
	var grace fenceGracePeriod
	start := time.Now()
	grace.elapsed("a", 1, start)
	if !grace.elapsed("a", 1, start.Add(2*clusterServiceLeaseTTL)) {
		t.Fatal("旧协调者未完成等待")
	}
	var restarted fenceGracePeriod
	if restarted.elapsed("a", 1, start.Add(2*clusterServiceLeaseTTL)) {
		t.Fatal("新进程继承旧等待")
	}
	if restarted.elapsed("a", 1, start) {
		t.Fatal("时钟倒退未拒绝")
	}
	if restarted.elapsed("a", 1, start.Add(clusterServiceLeaseTTL-time.Nanosecond)) ||
		!restarted.elapsed("a", 1, start.Add(clusterServiceLeaseTTL)) {
		t.Fatal("时钟倒退后未重新等待完整期限")
	}
	var invalid fenceGracePeriod
	if invalid.elapsed("", 1, start) || invalid.elapsed("a", 0, start) || invalid.elapsed("a", 1, time.Time{}) || len(invalid) != 0 {
		t.Fatal("无效证据被记录")
	}
}

func TestFencedRetirementRejectsUnfinishedDataLayouts(t *testing.T) {
	record := shardLayoutsRecord{
		FencedNodes:   map[cluster.NodeID]uint64{"retired": 1},
		ExcludedNodes: map[cluster.NodeID]bool{"retired": true},
		States: map[string]cluster.PlacementState{"session": {
			Current: map[uint64]map[cluster.NodeID]cluster.PlacementReplica{16: {"retired": {ID: 1}}},
		}},
	}
	if validateFencedRetirement(record, "retired") == nil {
		t.Fatal("remaining source replica allowed retirement")
	}
	state := record.States["session"]
	state.Current = map[uint64]map[cluster.NodeID]cluster.PlacementReplica{16: {"a": {ID: 2}}}
	state.Target = map[uint64]map[cluster.NodeID]cluster.PlacementReplica{}
	record.States["session"] = state
	if !errors.Is(validateFencedRetirement(record, "retired"), errPlacementBusy) {
		t.Fatal("unfinished migration allowed retirement")
	}
	state.Target = nil
	record.States["session"] = state
	if err := validateFencedRetirement(record, "retired"); err != nil {
		t.Fatal(err)
	}
	delete(record.ExcludedNodes, "retired")
	if validateFencedRetirement(record, "retired") == nil {
		t.Fatal("fence without exclusion allowed retirement")
	}
}
