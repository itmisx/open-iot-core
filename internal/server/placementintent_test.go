package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestPlacementIntentAtomicGroupsAndContention(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	s.cfg.Cluster.Replication.ShadowShards = 2
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	before, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	candidates := make([][]byte, 2)
	for i, node := range []cluster.NodeID{"d", "e"} {
		candidates[i], err = planPlacementRecord(before, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1", node: string(node) + ":1"})
		if err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, after := range candidates {
		wg.Add(1)
		go func() { defer wg.Done(); results <- s.commitPlacementIntent(context.Background(), before, after) }()
	}
	wg.Wait()
	close(results)
	successes, conflicts := 0, 0
	for err := range results {
		if err == nil {
			successes++
		} else if errors.Is(err, errPlacementBusy) {
			conflicts++
		} else {
			t.Fatal(err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("success=%d conflict=%d", successes, conflicts)
	}
	actual, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(actual, candidates[0]) && !bytes.Equal(actual, candidates[1]) {
		t.Fatal("会话与影子布局被部分覆盖")
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(actual, &record); err != nil {
		t.Fatal(err)
	}
	var selected cluster.NodeID
	for _, state := range record.States {
		if state.Generation != 2 || state.Target == nil {
			t.Fatal("未同时规划两类分片")
		}
		for shard, members := range state.Target {
			if len(members) != 4 || len(state.Current[shard]) != 3 {
				t.Fatal("改坏有效布局或目标")
			}
			for _, id := range []cluster.NodeID{"d", "e"} {
				if r, ok := members[id]; ok {
					if selected != "" && selected != id {
						t.Fatal("组间目标分叉")
					}
					selected = id
					if r.ID <= 3 {
						t.Fatal("复用旧身份")
					}
				}
			}
		}
	}
	if err := s.commitPlacementIntent(context.Background(), before, actual); err != nil {
		t.Fatal("应答丢失后的同请求重放失败", err)
	}
	if _, err := planPlacementRecord(actual, map[cluster.NodeID]string{"a": "a:1"}); !errors.Is(err, errPlacementBusy) {
		t.Fatal("允许第二个在途目标", err)
	}
	after, _ := kv.Get(shardLayoutKey)
	if !bytes.Equal(after, actual) {
		t.Fatal("冲突改变权威记录")
	}
}

func TestPlacementIntentSurvivesServerRestart(t *testing.T) {
	r := newTestRig(t, func(cfg *config.Config) { clusterConfig(t, cfg, "n1"); cfg.Cluster.Replication.ShadowShards = 2 })
	r.start()
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	members := map[cluster.NodeID]string{}
	for id, addr := range r.s.shardLayouts["session"].Peers {
		members[id] = addr
	}
	members["pending-node"] = "127.0.0.1:1"
	after, err := planPlacementRecord(before, members)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	r.stop()
	again := &testRig{t: t, cfg: r.cfg, dd: r.dd, mf: r.mf}
	again.start()
	got, err := again.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, after) {
		t.Fatal("恢复重写了在途意图")
	}
	for _, name := range []string{"session", "shadow"} {
		state, err := again.s.readPlacementState(context.Background(), name)
		if err != nil || state.Generation != 2 || state.Target == nil {
			t.Fatal("未恢复动态意图", name, state, err)
		}
	}
	if !again.s.shards.HasLocalReplica("device") {
		t.Fatal("现有本地副本恢复失败")
	}
}

func TestPlacementRequestValidatesAdmittedMembers(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) { clusterConfig(t, c, "n1") })
	r.start()
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	self := cluster.NodeID(r.s.mf.NodeID)
	for _, nodes := range [][]cluster.NodeID{nil, {"unknown"}, {self, self}} {
		if err := r.s.requestPlacement(context.Background(), nodes); err == nil {
			t.Fatal("接受非法目标", nodes)
		}
	}
	after, err := r.s.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("无效请求改变布局", err)
	}
	if err := r.s.requestPlacement(context.Background(), []cluster.NodeID{self}); err != nil {
		t.Fatal(err)
	}
	upgraded, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	record := policyRecord(t, upgraded)
	if record.Version != 6 || !hasDataAccess(record.DataAccess, record, self) {
		t.Fatal("首次相同目标未保存接入资格")
	}
	if err := r.s.requestPlacement(context.Background(), []cluster.NodeID{self}); !errors.Is(err, cluster.ErrPlacementUnchanged) {
		t.Fatal(err)
	}
	after, err = r.s.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(upgraded, after) {
		t.Fatal("幂等请求改变资格", err)
	}
}

// requestPlacementSettled 只重试明确的「在途或整记录 CAS 冲突」，其余错误
// 立即失败。后台的迁移观测写入与放置请求共用同一条布局记录，而覆盖率插桩
// 下慢下来的节点把这种竞争从偶发变成常见。重试的是一条**还没提交**的意图
// （errPlacementBusy 在 commit 之前返回），不是结果不确定的写——同
// automaticplacement_drain_test.go 的那一条标准。
//
// 每次尝试仍用原来的 10 秒预算；budget 只是这个前置条件的等待窗口，不是
// 产品期限。重试撞上 ErrPlacementUnchanged 说明目标已经就位，算成功。
func requestPlacementSettled(t *testing.T, s *Server, nodes []cluster.NodeID, budget time.Duration) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := s.requestPlacement(ctx, nodes)
		cancel()
		if err == nil {
			return
		}
		if attempt > 1 && errors.Is(err, cluster.ErrPlacementUnchanged) {
			return
		}
		if !errors.Is(err, errPlacementBusy) || time.Now().After(deadline) {
			t.Fatal("提交放置目标", attempt, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
