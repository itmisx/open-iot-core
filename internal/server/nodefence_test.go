package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestNodeFencePreservesReplicasAndConflictsWithStalePlacement(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	before, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planNodeFenceRecord(before, "a")
	if err != nil {
		t.Fatal(err)
	}
	var old, next shardLayoutsRecord
	_ = json.Unmarshal(before, &old)
	_ = json.Unmarshal(after, &next)
	if next.Version != 3 || next.FencedNodes["a"] != 1 || !reflect.DeepEqual(old.States, next.States) || len(next.ExcludedNodes) != 0 {
		t.Fatal(next)
	}
	if _, err := decodeShardLayouts(after); err != nil {
		t.Fatal(err)
	}
	if _, err := planNodeFenceRecord(after, "a"); !errors.Is(err, cluster.ErrPlacementUnchanged) {
		t.Fatal(err)
	}
	if _, err := planNodeFenceRecord(after, "unknown"); !errors.Is(err, cluster.ErrNotMember) {
		t.Fatal(err)
	}
	twice, err := planNodeFenceRecord(after, "b")
	if err != nil {
		t.Fatal(err)
	}
	_ = json.Unmarshal(twice, &next)
	if next.FencedNodes["a"] != 1 || next.FencedNodes["b"] != 2 {
		t.Fatal(next)
	}
	if _, err := planPlacementRecord(after, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1"}); err == nil {
		t.Fatal("围栏节点被重新放置")
	}
	stale, err := planPlacementRecord(before, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1", "d": "d:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, stale); !errors.Is(err, errPlacementBusy) {
		t.Fatal("旧目标覆盖围栏", err)
	}
	for _, edit := range []func(*shardLayoutsRecord){
		func(r *shardLayoutsRecord) { r.Version = 2 },
		func(r *shardLayoutsRecord) { r.FencedNodes["b"] = 1 },
		func(r *shardLayoutsRecord) { delete(r.FencedNodes, "a") },
		func(r *shardLayoutsRecord) { r.FencedNodes["b"] = 3 },
	} {
		var r shardLayoutsRecord
		_ = json.Unmarshal(twice, &r)
		edit(&r)
		raw, _ := json.Marshal(r)
		if _, err := decodeShardLayouts(raw); err == nil {
			t.Fatal("无效围栏记录被接受", string(raw))
		}
	}
}

func TestNodeFenceRevokesQuorumRenewalAndSurvivesRestart(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	if !r.s.deviceServiceAllowed() {
		t.Fatal("初始许可未取得")
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planNodeFenceRecord(before, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err = r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	_ = r.s.renewServicePermission(5 * time.Second)
	if r.s.deviceServiceAllowed() {
		t.Fatal("持久围栏仍可续约")
	}
	if err = r.s.repl.Barrier(5 * time.Second); err != nil {
		t.Fatal("误停复制通道", err)
	}
	if code, raw := r.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil); code != 200 {
		t.Fatal(code, string(raw))
	}
	r.stop()
	r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.done = make(chan error, 1)
	go func() { r.done <- r.s.Run(ctx) }()
	deadline := time.Now().Add(15 * time.Second)
	for len(r.s.MQTTAddrs()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("围栏节点未保留运行控制面", r.s.ready.NotReady())
		}
		time.Sleep(25 * time.Millisecond)
	}
	if r.s.deviceServiceAllowed() {
		t.Fatal("原盘重启复活了围栏节点")
	}
	if err = r.s.repl.Barrier(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	_ = r.s.renewServicePermission(5 * time.Second)
	if r.s.deviceServiceAllowed() {
		t.Fatal("重启后多数派确认覆盖了围栏")
	}
}

func TestNodeFenceAPIValidationAndRoles(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	const path = "/api/admin/v1/cluster/fences"
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body string
		code int
	}{
		{`{}`, 400}, {`{"nodeId":"a"}`, 400}, {`{"nodeId":"a","expectedFenceGeneration":0,"force":true}`, 400},
		{`{"nodeId":"unknown","expectedFenceGeneration":0}`, 409},
		{`{"nodeId":"a","expectedFenceGeneration":1}`, 409},
		{`{"nodeId":"a","expectedFenceGeneration":0}`, 503}, // No surviving participant.
	} {
		if code, body := r.adminReq(t, "POST", path, tc.body); code != tc.code {
			t.Fatalf("%s: %d %s", tc.body, code, body)
		}
		after, err := r.s.kv.Get(shardLayoutKey)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatal("rejected request changed fence authority", err)
		}
	}
	if code, body := r.adminReqToken(t, "POST", path, `{"nodeId":"a","expectedFenceGeneration":0}`, "bad"); code != 401 {
		t.Fatal(code, string(body))
	}
	for _, role := range []string{roleReader, roleOperator} {
		code, body := r.adminReq(t, "PUT", "/api/admin/v1/users/fence-"+role, map[string]string{"role": role})
		var credential struct {
			Token string `json:"token"`
		}
		if code != 200 || json.Unmarshal(body, &credential) != nil || credential.Token == "" {
			t.Fatal(code, string(body))
		}
		if code, body := r.adminReqToken(t, "POST", path, `{"nodeId":"a","expectedFenceGeneration":0}`, credential.Token); code != 403 {
			t.Fatal("non-admin fenced node", code, string(body))
		}
		if code, body := r.adminReqToken(t, "GET", path, nil, credential.Token); code != 200 {
			t.Fatal("read role denied status", code, string(body))
		}
	}
	if code, body := r.adminReqToken(t, "GET", path, nil, "bad"); code != 401 {
		t.Fatal(code, string(body))
	}
}

func TestNodeFenceAPIDoesNotSkipUnavailableHealthyMember(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	if err := r.s.AddClusterNonVotingMember("source", freeAddr(t), 2); err != nil {
		t.Fatal(err)
	}
	if err := r.s.AddClusterNonVotingMember("healthy", freeAddr(t), 3); err != nil {
		t.Fatal(err)
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	const path = "/api/admin/v1/cluster/fences"
	if code, body := r.adminReq(t, "POST", path, `{"nodeId":"source","expectedFenceGeneration":0}`); code != 503 {
		t.Fatal(code, string(body))
	}
	after, err := r.s.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("missing healthy response committed fence", err)
	}
	// Test-only removal of a no-data witness makes the survivor domain complete.
	if err := r.s.repl.RemoveMember("healthy"); err != nil {
		t.Fatal(err)
	}
	// Evacuated nodes may go offline before the ordinary quiesce RPC completes.
	if err := r.s.excludePlacementNode(context.Background(), "source"); err != nil {
		t.Fatal(err)
	}
	if code, body := r.adminReq(t, "POST", path, `{"nodeId":"source","expectedFenceGeneration":0}`); code != 202 {
		t.Fatal("admitted control-only source cannot be fenced", code, string(body))
	}
	if code, body := r.adminReq(t, "POST", path, `{"nodeId":"source","expectedFenceGeneration":0}`); code != 200 {
		t.Fatal("retry not idempotent", code, string(body))
	}
}

func TestNodeFenceAPIRejectsInFlightPlacement(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	addr := freeAddr(t)
	if err := r.s.AddClusterNonVotingMember("b", addr, 2); err != nil {
		t.Fatal(err)
	}
	// 本用例只验证在途围栏冲突。离线b不能通过真实全组协商，故显式
	// 构造已提交在途fixture；不把该写入当作API授权成功的证据。
	raw, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	next, err := planPlacementRecord(raw, map[cluster.NodeID]string{"a": r.cfg.Cluster.Replication.Addr, "b": addr})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), raw, next); err != nil {
		t.Fatal(err)
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := r.adminReq(t, "POST", "/api/admin/v1/cluster/fences", `{"nodeId":"b","expectedFenceGeneration":0}`); code != 409 {
		t.Fatal(code, string(body))
	}
	after, err := r.s.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("in-flight layout overwritten", err)
	}
}

func TestFenceReplacementPlansAllGroupsWithOneCAS(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	s.cfg.Cluster.Replication.ShadowShards = 2
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	initial, _ := kv.Get(shardLayoutKey)
	before, err := planPlacementRecord(initial, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1", "d": "d:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), initial, before); err != nil {
		t.Fatal(err)
	}
	var old shardLayoutsRecord
	if err := json.Unmarshal(before, &old); err != nil {
		t.Fatal(err)
	}
	generations := map[string]uint64{}
	for name, state := range old.States {
		generations[name] = state.Generation
	}
	fenced, err := planAdmittedNodeFenceRecord(before, "d")
	if err != nil {
		t.Fatal(err)
	}
	after, err := planFenceReplacementRecord(fenced, "d", "e", "e:1", generations)
	if err != nil {
		t.Fatal(err)
	}
	var next shardLayoutsRecord
	if err := json.Unmarshal(after, &next); err != nil {
		t.Fatal(err)
	}
	if next.FencedNodes["d"] != 1 || next.FenceReplacements["d"] != "e" || len(next.States) != 2 {
		t.Fatal(next)
	}
	for name, state := range next.States {
		if state.Generation != old.States[name].Generation+1 || state.Version != 3 || !reflect.DeepEqual(state.Current, old.States[name].Current) {
			t.Fatal("围栏替换未原子规划各组", name, state)
		}
		for shard, replicas := range state.Target {
			if len(replicas) != len(old.States[name].Target[shard]) || replicas["d"].ID != 0 || replicas["e"].ID <= old.States[name].HighWater[shard] || state.Abandoned[shard]["d"] != old.States[name].Target[shard]["d"] {
				t.Fatal("替换丢失身份或降低副本数", state)
			}
		}
	}
	if got, _ := kv.Get(shardLayoutKey); !bytes.Equal(got, before) {
		t.Fatal("纯规划产生了部分写入")
	}
	conflicting, err := planFenceReplacementRecord(fenced, "d", "f", "f:1", generations)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, conflicting); !errors.Is(err, errPlacementBusy) {
		t.Fatal("旧请求覆盖已提交的围栏替换", err)
	}
	for name, expected := range map[string]map[string]uint64{
		"missing": nil, "incomplete": {"session": generations["session"]},
		"stale": {"session": generations["session"] + 1, "shadow": generations["shadow"]},
		"extra": {"session": generations["session"], "shadow": generations["shadow"], "unknown": 1},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := planFenceReplacementRecord(fenced, "d", "e", "e:1", expected); !errors.Is(err, errPlacementBusy) {
				t.Fatal(err)
			}
		})
	}
	if _, err := planFenceReplacementRecord(fenced, "d", "a", "a:1", generations); !errors.Is(err, errPlacementBusy) {
		t.Fatal("替换成既有副本降低了副本数", err)
	}
	if _, err := planFenceReplacementRecord(before, "d", "e", "e:1", generations); !errors.Is(err, errPlacementBusy) {
		t.Fatal("没有围栏也替换身份", err)
	}
}

func TestFenceReplacementAPIRejectsMalformedRequests(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	before, _ := r.s.kv.Get(shardLayoutKey)
	for _, tc := range []struct {
		body string
		code int
	}{
		{`{"nodeId":"a","expectedFenceGeneration":0,"replacementNodeId":"a","expectedPlacementGenerations":{"session":1}}`, 400},
		{`{"nodeId":"a","expectedFenceGeneration":0,"replacementNodeId":"b"}`, 400},
		{`{"nodeId":"a","expectedFenceGeneration":0,"expectedPlacementGenerations":{"session":1}}`, 400},
		{`{"nodeId":"a","expectedFenceGeneration":0,"replacementNodeId":"b","expectedPlacementGenerations":{"session":1}}`, 409},
	} {
		if code, body := r.adminReq(t, "POST", "/api/admin/v1/cluster/fences", tc.body); code != tc.code {
			t.Fatal(tc.body, code, string(body))
		}
		if after, _ := r.s.kv.Get(shardLayoutKey); !bytes.Equal(before, after) {
			t.Fatal("拒绝的替换请求改变了意图")
		}
	}
}

func TestMeshSourceFenceWaitsForAdmittedHandler(t *testing.T) {
	f := &meshSourceFence{}
	called := false
	if err := f.accept("a", func() { called = true }); !errors.Is(err, errMeshNotServing) || called {
		t.Fatal("startup accepted", err)
	}
	f.install(nil, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- f.accept("a", func() { close(entered); <-release }) }()
	<-entered
	installed := make(chan struct{})
	go func() {
		f.install(map[cluster.NodeID]uint64{"a": 1}, map[cluster.NodeID]bool{"b": true})
		close(installed)
	}()
	select {
	case <-installed:
		close(release)
		t.Fatal("installation overtook accepted handler")
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	<-installed
	f.install(nil, nil)
	for _, source := range []cluster.NodeID{"", "a", "b"} {
		if err := f.accept(source, func() { t.Error("denied handler executed") }); !errors.Is(err, errMeshSourceFenced) {
			t.Fatal(source, err)
		}
	}
	if err := f.accept("c", func() { called = true }); err != nil || !called {
		t.Fatal("healthy source refused", err)
	}
}

// 每次续约都会重装一遍同样的拒绝集（TST-381）。它不得等在途处理器：一批帧逐条
// 入离线队列能跑上几秒，而写锁一排队，后来的帧与通告全部停在它后面。
func TestMeshSourceFenceReinstallDoesNotWaitForHandlers(t *testing.T) {
	f := &meshSourceFence{}
	fenced, excluded := map[cluster.NodeID]uint64{"x": 1}, map[cluster.NodeID]bool{"y": true}
	f.install(fenced, excluded)
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- f.accept("a", func() { close(entered); <-release }) }()
	<-entered
	again := make(chan struct{})
	go func() { f.install(fenced, excluded); close(again) }()
	select {
	case <-again:
	case <-time.After(5 * time.Second):
		t.Error("没有新来源的重装仍在等在途处理器")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// 计划退役的节点在离开成员表之前仍可投递，离开之后永久拒绝（CLU-314、TST-381）；
// 被围栏的来源不等成员表，立即拒绝。
func TestMeshFenceWaitsForPlannedNodeToDepart(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) { clusterConfig(t, c, "a") })
	r.start()
	s := r.s
	s.meshFence = &meshSourceFence{}
	s.installMeshFence(shardLayoutsRecord{
		ExcludedNodes: map[cluster.NodeID]bool{"a": true, "gone": true},
		FencedNodes:   map[cluster.NodeID]uint64{"dead": 1},
	})
	for source, want := range map[cluster.NodeID]bool{"a": true, "gone": false, "dead": false} {
		if err := s.meshFence.accept(source, func() {}); (err == nil) != want {
			t.Errorf("来源 %s: %v", source, err)
		}
	}
}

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
