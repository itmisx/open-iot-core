package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/metrics"
	"github.com/itmisx/open-iot-core/internal/node"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestPlacementAgreementCASAndTargetInvalidation(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	before, _ := kv.Get(shardLayoutKey)
	var record shardLayoutsRecord
	_ = json.Unmarshal(before, &record)
	state := record.States["session"]
	encoded, _ := json.Marshal(state)
	sum := sha256.Sum256(encoded)
	digest := hex.EncodeToString(sum[:])
	common := []string{"placement-identity-v2", "placement-routing-v2"}
	agreement := cluster.PlacementAgreement{Generation: state.Generation, Digest: digest, Common: common, Members: map[cluster.NodeID]cluster.PlacementCapabilityReport{}}
	for _, members := range state.Current {
		for id := range members {
			agreement.Members[id] = cluster.PlacementCapabilityReport{Node: id, Generation: state.Generation, Digest: digest, Supported: common}
		}
	}
	after, err := planPlacementAgreement(before, "session", agreement)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	// 模拟另一协调者仍持有未协商的布局；不得覆盖已复制证据。
	stale, err := planPlacementRecord(before, map[cluster.NodeID]string{"a": "a:1", "b": "b:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, stale); err == nil {
		t.Fatal("过期协调者覆盖能力记录")
	}
	next, err := planPlacementRecord(after, map[cluster.NodeID]string{"a": "a:1", "b": "b:1"})
	if err != nil {
		t.Fatal(err)
	}
	var planned shardLayoutsRecord
	_ = json.Unmarshal(next, &planned)
	if len(planned.Agreements) != 0 {
		t.Fatal("新目标继承了旧协商证据")
	}
	if _, err := planPlacementAgreement(next, "session", agreement); err == nil {
		t.Fatal("旧证据绑定到新目标")
	}
	if _, err := decodeShardLayouts(after); err != nil {
		t.Fatal(err)
	}
}

func TestPlacementAgreementPersistsAcrossServerRestart(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) {
		clusterConfig(t, c, "n1")
		c.Cluster.Replication.SessionShards = 1
	})
	r.start()
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(before, &record); err != nil {
		t.Fatal(err)
	}
	if err := r.s.authorizePlacement(context.Background(), "session", record.States["session"]); err == nil {
		t.Fatal("未协商即允许迁移")
	}
	agreement, err := r.s.shards.NegotiatePlacementCapabilities(context.Background(), record.States["session"])
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(agreement.Common, serviceLeaseCapability) || !slices.Contains(agreement.Common, serviceFenceCapability) || !slices.Contains(agreement.Common, shadowSourceFenceCapability) || !slices.Contains(agreement.Common, sessionSourceFenceCapability) {
		t.Fatal("真实服务协商未声明许可/围栏", agreement)
	}
	after, err := planPlacementAgreement(before, "session", agreement)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	if err := r.s.authorizePlacement(context.Background(), "session", record.States["session"]); err != nil {
		t.Fatal(err)
	}
	// 仅包含数据报告但没有当前控制面集合的旧证据，不能授权新服务执行迁移。
	legacy := agreement
	legacy.Participants = nil
	legacyRaw, err := planPlacementAgreement(after, "session", legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), after, legacyRaw); err != nil {
		t.Fatal(err)
	}
	if err := r.s.authorizePlacement(context.Background(), "session", record.States["session"]); err == nil {
		t.Fatal("旧证据绕过控制面参与者校验")
	}
	if err := r.s.commitPlacementIntent(context.Background(), legacyRaw, after); err != nil {
		t.Fatal(err)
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
			t.Fatal("重启超时", r.s.ready.NotReady())
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err := r.s.repl.Barrier(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	status, err := r.s.placementStatus()
	if err != nil || status["session"].Agreement == nil || !reflect.DeepEqual(*status["session"].Agreement, agreement) {
		t.Fatal(status, err)
	}
	if err := r.s.authorizePlacement(context.Background(), "session", record.States["session"]); err != nil {
		t.Fatal(err)
	}
	fresh, err := r.s.shards.NegotiatePlacementCapabilities(context.Background(), record.States["session"])
	if err != nil || !reflect.DeepEqual(fresh, agreement) {
		t.Fatal(fresh, err)
	}
}

func TestPlacementAPIValidationAndConflict(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) {
		clusterConfig(t, c, "a")
		c.Cluster.Replication.SessionShards = 1
	})
	r.start()
	const path = "/api/admin/v1/cluster/placement"
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body string
		code int
	}{
		{`{}`, 400}, {`{"nodes":[]}`, 400}, {`{"nodes":["a","a"]}`, 400},
		{`{"nodes":["unknown"]}`, 409}, {`{"nodes":["a"],"addr":"override"}`, 400},
	} {
		code, body := r.adminReq(t, "PUT", path, tc.body)
		if code != tc.code {
			t.Fatalf("%s: code=%d want=%d body=%s", tc.body, code, tc.code, body)
		}
		got, err := r.s.kv.Get(shardLayoutKey)
		if err != nil || !bytes.Equal(got, before) {
			t.Fatal("拒绝或无变化请求修改了布局", err)
		}
	}
	if code, body := r.adminReq(t, "PUT", path, `{"nodes":["a"]}`); code != 202 {
		t.Fatal("首次升级接入资格", code, string(body))
	}
	before, err = r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := r.adminReq(t, "PUT", path, `{"nodes":["a"]}`); code != 200 {
		t.Fatal("重复目标不幂等", code, string(body))
	}
	if got, err := r.s.kv.Get(shardLayoutKey); err != nil || !bytes.Equal(got, before) {
		t.Fatal("幂等请求改变记录", err)
	}
	code, body := r.adminReq(t, "PUT", "/api/admin/v1/users/placement-reader", map[string]string{"role": roleReader})
	if code != 200 {
		t.Fatalf("创建 reader: %d %s", code, body)
	}
	var reader struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &reader); err != nil || reader.Token == "" {
		t.Fatalf("reader 凭据: %s %v", body, err)
	}
	if code, body := r.adminReqToken(t, "PUT", path, `{"nodes":["a"]}`, reader.Token); code != 403 {
		t.Fatalf("reader 可提交放置: %d %s", code, body)
	}
	// 元数据接纳不等于完成全组守卫；不可达参与者须在提交资格前拒绝。
	if err := r.s.AddClusterNonVotingMember("b", "127.0.0.1:1", 2); err != nil {
		t.Fatal(err)
	}
	before, err = r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := r.adminReq(t, "PUT", path, `{"nodes":["a","b"]}`); code != 503 {
		t.Fatal("不可达参与者仍获资格", code, string(body))
	}
	if got, err := r.s.kv.Get(shardLayoutKey); err != nil || !bytes.Equal(got, before) {
		t.Fatal("失败协商改变授权或目标", err)
	}
	// 单独种入在途记录验证状态/冲突响应；不把此装置写入当成API接纳证据。
	after, err := planPlacementRecord(before, map[cluster.NodeID]string{"a": r.cfg.Cluster.Replication.Addr, "b": "127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	pending, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(pending, &record); err != nil || record.States["session"].Target == nil {
		t.Fatalf("202 未持久化在途目标: %s %v", pending, err)
	}
	code, body = r.adminReq(t, "GET", path, nil)
	var status struct {
		Groups map[string]placementGroupStatus `json:"groups"`
	}
	if code != 200 || json.Unmarshal(body, &status) != nil {
		t.Fatalf("查询在途目标失败: %d %s", code, body)
	}
	group := status.Groups["session"]
	if group.Generation != 2 || group.Phase != "copying" || group.Target[16]["b"].ID == 0 || group.Current[16]["a"].ID == 0 {
		t.Fatalf("状态没有区分当前与目标身份: %+v", group)
	}
	if code, body := r.adminReq(t, "PUT", path, `{"nodes":["a"]}`); code != 409 {
		t.Fatalf("允许覆盖在途目标: %d %s", code, body)
	}
	got, err := r.s.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(got, pending) {
		t.Fatal("冲突请求修改了在途目标", err)
	}
}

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
// automaticplacement_test.go 的那一条标准。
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

func TestPlacementObservationsPersistAndDoNotChangeAuthority(t *testing.T) {
	dir := t.TempDir()
	kv, err := store.Open(store.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	s := layoutServer(t, kv, nil)
	s.mf = node.Manifest{NodeID: "a"}
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	before, _ := kv.Get(shardLayoutKey)
	var record shardLayoutsRecord
	_ = json.Unmarshal(before, &record)
	state, err := record.States["session"].PlanMembers(2, map[cluster.NodeID]string{"a": "a:1", "b": "b:1"})
	if err != nil {
		t.Fatal(err)
	}
	failed := []cluster.ReplicaProgress{{Shard: state.Base, Step: "barrier", Error: "replica b unavailable"}}
	if err := s.persistPlacementObservation(context.Background(), "session", state, failed); err != nil {
		t.Fatal(err)
	}
	first, _ := kv.Get(observationKey("session", "a"))
	if err := s.persistPlacementObservation(context.Background(), "session", state, failed); err != nil {
		t.Fatal(err)
	}
	same, _ := kv.Get(observationKey("session", "a"))
	if string(first) != string(same) {
		t.Fatal("重复报告被改写")
	}
	authority, _ := kv.Get(shardLayoutKey)
	if s.preserveShardKey(observationKey("session", "a")) {
		t.Fatal("元数据快照错误排除诊断记录")
	}
	if string(authority) != string(before) {
		t.Fatal("诊断写入改变权威布局")
	}
	if err := s.store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
	kv, err = store.Open(store.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	s = layoutServer(t, kv, nil)
	s.mf = node.Manifest{NodeID: "a"}
	observations, err := s.placementObservations("session", state)
	if err != nil || len(observations) != 1 || observations[0].Progress[0].Error != "replica b unavailable" {
		t.Fatal(observations, err)
	}
	routing, err := state.RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	if found, err := s.placementObservations("session", routing); err != nil || len(found) != 0 {
		t.Fatal("旧阶段观测泄漏", found, err)
	}
	recovered := []cluster.ReplicaProgress{{Shard: state.Base, Step: "settled"}}
	if err := s.persistPlacementObservation(context.Background(), "session", routing, recovered); err != nil {
		t.Fatal(err)
	}
	if err := s.persistPlacementObservation(context.Background(), "session", state, failed); err != nil {
		t.Fatal(err)
	}
	observations, err = s.placementObservations("session", routing)
	if err != nil || len(observations) != 1 || observations[0].Progress[0].Error != "" {
		t.Fatal("旧报告覆盖恢复记录", observations, err)
	}
	if err := kv.Set(observationKey("session", "corrupt"), []byte("{"), true); err != nil {
		t.Fatal(err)
	}
	if _, err := s.placementObservations("session", routing); err == nil {
		t.Fatal("损坏诊断被当作无故障")
	}
	settled, err := routing.SettledRecord()
	if err != nil {
		t.Fatal(err)
	}
	if found, err := s.placementObservations("session", settled); err != nil || len(found) != 0 {
		t.Fatal(found, err)
	}
}

func TestPlacementObservationBoundsAndOrdering(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	raw, _ := kv.Get(shardLayoutKey)
	var record shardLayoutsRecord
	_ = json.Unmarshal(raw, &record)
	state, err := record.States["session"].PlanMembers(2, map[cluster.NodeID]string{"a": "a:1", "b": "b:1"})
	if err != nil {
		t.Fatal(err)
	}
	progress := []cluster.ReplicaProgress{{Shard: state.Base + 1, Step: "start", Error: strings.Repeat("长", 1000)}, {Shard: state.Base, Step: "", Error: "early rejection"}}
	report, err := makePlacementObservation(state, "a", progress, time.Unix(10, 0))
	if err != nil || report.Progress[0].Step != "unknown" || len(report.Progress[1].Error) > 2051 {
		t.Fatal(report, err)
	}
	if !reflect.DeepEqual(progress[0].Error, strings.Repeat("长", 1000)) {
		t.Fatal("修改输入")
	}
	for _, bad := range [][]cluster.ReplicaProgress{nil, {{Shard: state.Base - 1, Step: "start"}}, {{Shard: state.Base, Step: strings.Repeat("x", 65)}}} {
		if _, err := makePlacementObservation(state, "a", bad, time.Now()); err == nil {
			t.Fatal("接受非法观测", bad)
		}
	}
}

func policyFixture(t *testing.T) (*Server, []byte, []cluster.Member) {
	t.Helper()
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	s.cfg.Cluster.Replication.SessionReplicationFactor = 3
	s.cfg.Cluster.Replication.ShadowShards = 2
	s.cfg.Cluster.Replication.ShadowReplicationFactor = 3
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	raw, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	return s, raw, []cluster.Member{{ID: "a", Addr: "a:1"}, {ID: "b", Addr: "b:1"}, {ID: "c", Addr: "c:1"}, {ID: "d", Addr: "d:1", NonVoting: true}}
}

func policyRecord(t *testing.T, raw []byte) shardLayoutsRecord {
	t.Helper()
	if _, err := decodeShardLayouts(raw); err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatal(err)
	}
	return record
}

func TestPlacementPolicyAtomicVersionAndMemberPlanning(t *testing.T) {
	s, before, members := policyFixture(t)
	original := policyRecord(t, before)
	if p := placementPolicy(original); p.Generation != 0 || p.Mode != placementModeManual {
		t.Fatal(p)
	}
	if _, err := planAutomaticPlacement(before, members); !errors.Is(err, cluster.ErrPlacementUnchanged) {
		t.Fatal(err)
	}
	enabled, err := planPlacementPolicy(before, placementModeMembers, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, enabled); err != nil {
		t.Fatal(err)
	}
	plan, err := planAutomaticPlacement(enabled, members)
	if err != nil {
		t.Fatal(err)
	}
	record := policyRecord(t, plan)
	if record.Version != 4 || record.PlacementPolicy.Generation != 1 {
		t.Fatal(record)
	}
	for name, state := range record.States {
		if !reflect.DeepEqual(state.Current, original.States[name].Current) || state.Generation != 2 {
			t.Fatal("changed serving layout", name)
		}
		found := false
		for _, replicas := range state.Target {
			if len(replicas) != 3 {
				t.Fatal("RF changed")
			}
			found = found || replicas["d"].ID != 0
		}
		if !found {
			t.Fatal("non-voter did not receive data", name)
		}
	}
	if _, err := planAutomaticPlacement(plan, members); !errors.Is(err, errPlacementBusy) {
		t.Fatal("overwrote in-flight target", err)
	}
	manual, err := planPlacementPolicy(enabled, placementModeManual, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), enabled, manual); err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), enabled, plan); !errors.Is(err, errPlacementBusy) {
		t.Fatal("automatic plan overwrote policy change", err)
	}
	actual, _ := s.kv.Get(shardLayoutKey)
	if !bytes.Equal(actual, manual) {
		t.Fatal("partial CAS")
	}
	fenced, err := planNodeFenceRecord(manual, "a")
	if err != nil {
		t.Fatal(err)
	}
	if got := policyRecord(t, fenced); got.Version != 4 || got.PlacementPolicy.Mode != placementModeManual || got.PlacementPolicy.Generation != 2 {
		t.Fatal("fence lost policy or downgraded version", got)
	}
}

func TestPlacementPolicyDrainPreservesInflightAndCapacity(t *testing.T) {
	_, before, members := policyFixture(t)
	enabled, err := planPlacementPolicy(before, placementModeMembers, 0)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := planAutomaticPlacement(enabled, members)
	if err != nil {
		t.Fatal(err)
	}
	drained, err := planPlacementDrain(plan, members, "a", 1)
	if err != nil {
		t.Fatal(err)
	}
	prior, next := policyRecord(t, plan), policyRecord(t, drained)
	if !reflect.DeepEqual(prior.States, next.States) || next.PlacementPolicy.Generation != 2 || !next.PlacementPolicy.Draining["a"] {
		t.Fatal("drain changed in-flight target")
	}
	if _, err := planPlacementDrain(drained, members, "b", 2); !errors.Is(err, errAutomaticCapacity) {
		t.Fatal("drain reduced RF", err)
	}
	if _, err := planPlacementDrain(drained, members, "a", 2); !errors.Is(err, cluster.ErrPlacementUnchanged) {
		t.Fatal(err)
	}
	if _, err := planPlacementDrain(drained, members, "z", 2); !errors.Is(err, cluster.ErrNotMember) {
		t.Fatal(err)
	}
	// An unstarted target remains in flight; policy changes cannot shortcut it.
	if _, err := planAutomaticPlacement(drained, members); !errors.Is(err, errPlacementBusy) {
		t.Fatal(err)
	}
	stableDrain, err := planPlacementDrain(enabled, members, "a", 1)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := planAutomaticPlacement(stableDrain, members)
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range policyRecord(t, replacement).States {
		for _, target := range state.Target {
			if target["a"].ID != 0 || len(target) != 3 {
				t.Fatal("draining node reselected or RF reduced", target)
			}
		}
	}
	if _, err := planPlacementRecord(stableDrain, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1"}); err == nil {
		t.Fatal("manual candidate reselected draining node")
	}
	manual, err := planPlacementPolicy(drained, placementModeManual, 2)
	if err != nil {
		t.Fatal(err)
	}
	got := policyRecord(t, manual)
	if got.Version != 4 || !got.PlacementPolicy.Draining["a"] || !reflect.DeepEqual(got.States, next.States) {
		t.Fatal("mode switch erased drain/target")
	}
}

func TestPlacementPolicyRejectsInvalidAndInsufficientSnapshots(t *testing.T) {
	_, before, members := policyFixture(t)
	for _, mode := range []string{"", "automatic"} {
		if _, err := planPlacementPolicy(before, mode, 0); !errors.Is(err, errInvalidPlacement) {
			t.Fatal(mode, err)
		}
	}
	if _, err := planPlacementPolicy(before, placementModeMembers, 9); !errors.Is(err, errPlacementBusy) {
		t.Fatal(err)
	}
	enabled, err := planPlacementPolicy(before, placementModeMembers, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := planAutomaticPlacement(enabled, members[:2]); !errors.Is(err, errAutomaticCapacity) {
		t.Fatal(err)
	}
	bad := append(append([]cluster.Member{}, members...), members[0])
	if _, err := planAutomaticPlacement(enabled, bad); err == nil {
		t.Fatal("duplicate member accepted")
	}
	bad = append([]cluster.Member{}, members...)
	bad[0].Addr = ""
	if _, err := planAutomaticPlacement(enabled, bad); err == nil {
		t.Fatal("missing address accepted")
	}
	for _, mutate := range []func(*shardLayoutsRecord){
		func(r *shardLayoutsRecord) { r.Version = 2 },
		func(r *shardLayoutsRecord) { r.PlacementPolicy = nil },
		func(r *shardLayoutsRecord) { r.PlacementPolicy.Generation = 0 },
		func(r *shardLayoutsRecord) { r.PlacementPolicy.Mode = "unknown" },
		func(r *shardLayoutsRecord) { r.PlacementPolicy.Draining = map[cluster.NodeID]bool{"a": false} },
		func(r *shardLayoutsRecord) { r.PlacementPolicy.Draining = map[cluster.NodeID]bool{"": true} },
	} {
		r := policyRecord(t, enabled)
		mutate(&r)
		raw, _ := json.Marshal(r)
		if _, err := decodeShardLayouts(raw); err == nil {
			t.Fatal("corrupt policy accepted", string(raw))
		}
	}
}

func TestPlacementPolicyRequiresBoundedReplication(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	raw, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := planPlacementPolicy(raw, placementModeMembers, 0); !errors.Is(err, errInvalidPlacement) {
		t.Fatal("unbounded RF accepted for automatic policy", err)
	}
}

func TestPlacementPolicyAPIAndPermissions(t *testing.T) {
	rigs, _, leader := newAutomaticPlacementCluster(t)
	r := leader()
	path := "/api/admin/v1/cluster/placement-policy"
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{}`, `{"mode":"members"}`, `{"mode":"auto","expectedPolicyGeneration":0}`, `{"mode":"members","expectedPolicyGeneration":0,"address":"x"}`} {
		if code, raw := r.adminReq(t, "PUT", path, body); code != 400 {
			t.Fatal(code, string(raw))
		}
	}
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"members","expectedPolicyGeneration":2}`); code != 409 {
		t.Fatal(code, string(raw))
	}
	after, _ := r.s.kv.Get(shardLayoutKey)
	if !bytes.Equal(before, after) {
		t.Fatal("invalid request changed policy")
	}
	for _, role := range []string{roleReader, roleOperator} {
		code, raw := r.adminReq(t, "PUT", "/api/admin/v1/users/policy-"+role, map[string]string{"role": role})
		var user struct {
			Token string `json:"token"`
		}
		if code != 200 || json.Unmarshal(raw, &user) != nil || user.Token == "" {
			t.Fatal(code, string(raw))
		}
		if code, raw := r.adminReqToken(t, "GET", path, nil, user.Token); code != 200 {
			t.Fatal(code, string(raw))
		}
		want := 403
		if role == roleOperator {
			want = 202
		}
		if code, raw := r.adminReqToken(t, "PUT", path, `{"mode":"members","expectedPolicyGeneration":0}`, user.Token); code != want {
			t.Fatal(role, code, string(raw))
		}
		if role == roleReader {
			if code, raw := r.adminReqToken(t, "POST", "/api/admin/v1/cluster/placement-drains", `{"nodeId":"a","expectedPolicyGeneration":1}`, user.Token); code != 403 {
				t.Fatal(code, string(raw))
			}
		}
	}
	raw, _ := r.s.kv.Get(shardLayoutKey)
	record := policyRecord(t, raw)
	if record.Version != 4 || record.PlacementPolicy.Mode != placementModeMembers || record.PlacementPolicy.Generation != 1 {
		t.Fatal(record)
	}
	for name, state := range record.States {
		agreement, ok := record.Agreements[name]
		if !ok {
			t.Fatal("policy committed without persisted group agreement", name)
		}
		if err := agreement.ValidateFor(state); err != nil {
			t.Fatal(name, err)
		}
	}
	for _, id := range []string{"a", "b", "c"} {
		for _, name := range []string{"session-layout.json", "shadow-layout.json"} {
			raw, err := os.ReadFile(filepath.Join(rigs[id].s.replDir, name))
			var guard struct{ Version int }
			if err != nil || json.Unmarshal(raw, &guard) != nil || guard.Version < 2 {
				t.Fatal("policy committed before downgrade guard", id, name, err)
			}
		}
	}
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"members","expectedPolicyGeneration":1}`); code != 200 {
		t.Fatal(code, string(raw))
	}
	if code, raw := r.adminReq(t, "PUT", "/api/admin/v1/cluster/placement", `{"nodes":["a","b","c"]}`); code != 409 {
		t.Fatal("manual target accepted in automatic mode", code, string(raw))
	}
	if code, raw := r.adminReq(t, "POST", "/api/admin/v1/cluster/placement-drains", `{"nodeId":"a","expectedPolicyGeneration":1}`); code != 409 {
		t.Fatal("RF-reducing drain accepted", code, string(raw))
	}
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"manual","expectedPolicyGeneration":1}`); code != 202 {
		t.Fatal(code, string(raw))
	}
	raw, _ = r.s.kv.Get(shardLayoutKey)
	record = policyRecord(t, raw)
	if record.Version != 4 || record.PlacementPolicy.Generation != 2 || record.PlacementPolicy.Mode != placementModeManual {
		t.Fatal("policy downgraded", record)
	}
	// 首次相同目标仍需把v4升级到v6并保存接入资格。
	if code, raw := r.adminReq(t, "PUT", "/api/admin/v1/cluster/placement", `{"nodes":["a","b","c"]}`); code != 202 {
		t.Fatal(code, string(raw))
	}
	if code, raw := r.adminReq(t, "PUT", "/api/admin/v1/cluster/placement", `{"nodes":["a","b","c"]}`); code != 200 {
		t.Fatal("已授权目标不幂等", code, string(raw))
	}
	// A new admitted but unreachable healthy member cannot be omitted from the
	// policy protocol negotiation, even though it owns no data yet.
	if err := r.s.AddClusterNonVotingMember("e", "127.0.0.1:1", 5); err != nil {
		t.Fatal(err)
	}
	before, _ = r.s.kv.Get(shardLayoutKey)
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"members","expectedPolicyGeneration":2}`); code != 503 {
		t.Fatal("unavailable participant skipped", code, string(raw))
	}
	after, _ = r.s.kv.Get(shardLayoutKey)
	if !bytes.Equal(before, after) {
		t.Fatal("failed capability check committed policy")
	}
}

func TestRecoveryAgreementBindsFencesLayoutAndAllSurvivors(t *testing.T) {
	state := cluster.PlacementState{Version: 1, Generation: 1, Base: 16, Count: 1,
		Current: map[uint64]map[cluster.NodeID]cluster.PlacementReplica{16: {"a": {ID: 1, Address: "a:1"}, "b": {ID: 2, Address: "b:1"}, "c": {ID: 3, Address: "c:1"}}}, HighWater: map[uint64]uint64{16: 3}}
	next, err := state.PlanMembers(3, map[cluster.NodeID]string{"b": "b:1", "c": "c:1", "d": "d:1"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(next)
	digest := sha256.Sum256(raw)
	capabilities := []string{sessionSourceFenceCapability, "placement-identity-v2", "placement-routing-v2", cluster.SourceFencePreparationCapability, cluster.MigrationSourceFenceCapability, cluster.FencedPlacementRecoveryCapability, fencedRetirementCapability}
	slices.Sort(capabilities)
	participants := []cluster.NodeID{"a", "b", "c", "d", "observer"}
	agreement := cluster.PlacementAgreement{Participants: participants, Generation: next.Generation, Digest: hex.EncodeToString(digest[:]), Common: capabilities, Members: map[cluster.NodeID]cluster.PlacementCapabilityReport{}}
	for _, node := range participants[1:] {
		agreement.Members[node] = cluster.PlacementCapabilityReport{Node: node, Generation: next.Generation, Digest: agreement.Digest, Supported: capabilities}
	}
	record := shardLayoutsRecord{FencedNodes: map[cluster.NodeID]uint64{"a": 1}, States: map[string]cluster.PlacementState{"session": next}, RecoveryAgreements: map[string]placementRecoveryAgreement{"session": {Agreement: agreement, Fences: map[cluster.NodeID]uint64{"a": 1}}}}
	if err := validateRecoveryAgreement(record, "session", participants); err != nil {
		t.Fatal(err)
	}
	if agreement.ValidateFor(next) == nil {
		t.Fatal("recovery evidence accepted as normal agreement")
	}
	for _, mutation := range []string{"fence", "missing-peer", "participants", "capability", "layout", "missing-authority"} {
		t.Run(mutation, func(t *testing.T) {
			raw, _ := json.Marshal(record)
			var bad shardLayoutsRecord
			_ = json.Unmarshal(raw, &bad)
			evidence := bad.RecoveryAgreements["session"]
			switch mutation {
			case "fence":
				bad.FencedNodes["a"] = 2
			case "missing-peer":
				delete(evidence.Agreement.Members, "observer")
			case "participants":
				evidence.Agreement.Participants = participants[:4]
			case "capability":
				evidence.Agreement.Common = nil
			case "layout":
				bad.States["session"] = state
			case "missing-authority":
				bad.FencedNodes = nil
			}
			bad.RecoveryAgreements["session"] = evidence
			if validateRecoveryAgreement(bad, "session", participants) == nil {
				t.Fatal("invalid recovery evidence accepted")
			}
		})
	}
}

func TestPlacementStatusAndMetrics(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) { clusterConfig(t, c, "n1"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	a := &adminServer{s: r.s}
	response := httptest.NewRecorder()
	a.handlePlacementStatus(response, httptest.NewRequest("GET", "/", nil))
	if response.Code != 200 {
		t.Fatal(response.Body.String())
	}
	var body struct {
		Groups map[string]placementGroupStatus `json:"groups"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	st := body.Groups["session"]
	if st.Phase != "settled" || st.Generation != 1 || len(st.Shards) != 1 {
		t.Fatal(st)
	}
	shard := st.Shards[0]
	if shard.DesiredReplica == 0 || shard.RunningReplica != shard.DesiredReplica || shard.ServingReplica != shard.DesiredReplica {
		t.Fatal(shard)
	}
	var buf bytes.Buffer
	e := metrics.NewEncoder(&buf)
	a.collectPlacement(e, metrics.Label{Name: "node", Value: "n1"})
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`openiot_placement_shards_desired{node="n1",group="session"} 1`,
		`openiot_placement_shards_running{node="n1",group="session"} 1`,
		`openiot_placement_shard_pending{node="n1",group="session",shard="16"} 0`,
	} {
		if !strings.Contains(buf.String(), want) {
			t.Fatal("缺少指标", want, buf.String())
		}
	}
}
