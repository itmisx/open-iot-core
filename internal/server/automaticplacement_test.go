package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/session"
	"github.com/itmisx/open-iot-core/internal/shadow"
)

// No PUT /cluster/placement is used: admission and drain intents must be enough
// to drive actual learners, handoff, data preservation and metadata retirement.
// The coordinator is restarted after the target commit, so this also covers the
// undisturbed flow.
func TestAutomaticPlacementCoordinatorRestart(t *testing.T) {
	rigs, peers, leader := newAutomaticPlacementCluster(t)
	wait := func(label string, predicate func() bool) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for !predicate() {
			if time.Now().After(deadline) {
				t.Fatal(label)
			}
			time.Sleep(40 * time.Millisecond)
		}
	}
	sessions := map[uint64]string{}
	for i := 0; len(sessions) < 4; i++ {
		id := fmt.Sprintf("automatic-session-%d", i)
		sessions[cluster.ShardFor(16, 4, id)] = id
	}
	for _, id := range sessions {
		if err := leader().s.sessions.Save(context.Background(), &session.State{ClientID: id, Epoch: 1, ExpiryInterval: 3600}); err != nil {
			t.Fatal(err)
		}
	}
	things := map[uint64]string{}
	for i := 0; len(things) < 2; i++ {
		id := fmt.Sprintf("automatic-thing-%d", i)
		things[cluster.ShardFor(shadowShardBase, 2, id)] = id
	}
	for _, id := range things {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := leader().s.applyForwardedShadow(ctx, "", shadow.Command{Kind: shadow.CmdUpdate, Thing: id, NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"before": true}}})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", `{"mode":"members","expectedPolicyGeneration":0}`); code != 202 {
		t.Fatal(code, string(body))
	}
	if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/members", map[string]any{"id": "d", "addr": peers["d"], "replicaId": 4, "nonVoting": true}); code != 200 {
		t.Fatal(code, string(body))
	}
	read := func() shardLayoutsRecord {
		raw, err := leader().s.kv.Get(shardLayoutKey)
		if err != nil {
			t.Fatal(err)
		}
		var r shardLayoutsRecord
		if json.Unmarshal(raw, &r) != nil {
			t.Fatal("invalid layout")
		}
		return r
	}
	wait("automatic intent not committed before coordinator restart", func() bool {
		for _, state := range read().States {
			if state.Generation == 2 && state.Target != nil {
				return true
			}
		}
		return false
	})
	old := leader()
	old.stop()
	wait("automatic placement coordinator did not fail over", func() bool {
		for _, id := range []string{"a", "b", "c"} {
			if rigs[id] != old && rigs[id].s.repl.IsLeader() {
				return true
			}
		}
		return false
	})
	// The new coordinator must recover the persisted policy, rather than
	// defaulting to manual or minting a replacement target generation.
	recovered := read()
	if recovered.Version != 6 || placementPolicy(recovered).Mode != placementModeMembers || placementPolicy(recovered).Generation != 1 {
		t.Fatal("lost automatic policy on takeover", recovered)
	}
	for _, state := range recovered.States {
		if state.Generation != 2 {
			t.Fatal("takeover rewrote target generation", state)
		}
	}
	var err error
	old.s, err = New(Options{Config: old.cfg, DataDir: old.dd, Manifest: old.mf})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	old.cancel, old.done = cancel, make(chan error, 1)
	go func() { old.done <- old.s.Run(ctx) }()
	var expanded shardLayoutsRecord
	wait("admitted node did not receive automatic RF3 placement", func() bool {
		expanded = read()
		for _, state := range expanded.States {
			if state.Generation != 2 || state.Target != nil {
				return false
			}
			found := false
			for _, members := range state.Current {
				if len(members) != 3 {
					t.Fatal("RF changed")
				}
				found = found || members["d"].ID != 0
			}
			if !found {
				return false
			}
		}
		return rigs["d"].s.Ready()
	})
	for shard, id := range sessions {
		if expanded.States["session"].Current[shard]["d"].ID != 0 {
			state, found, err := rigs["d"].s.sessionLocal.Load(context.Background(), id)
			if err != nil || !found || state.Epoch != 1 {
				t.Fatal("session not copied", id, state, found, err)
			}
		}
	}
	for shard, id := range things {
		if expanded.States["shadow"].Current[shard]["d"].ID != 0 {
			doc, found := rigs["d"].s.shadows.Get(id, "")
			if !found || doc.Version != 1 {
				t.Fatal("shadow not copied", id, doc, found)
			}
		}
	}
	if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/placement-drains", `{"nodeId":"d","expectedPolicyGeneration":1}`); code != 202 {
		t.Fatal(code, string(body))
	}
	wait("automatic drain did not retire member", func() bool {
		record := read()
		if !record.ExcludedNodes["d"] || !placementPolicy(record).Draining["d"] {
			return false
		}
		for _, state := range record.States {
			if state.Target != nil || state.Generation != 3 {
				return false
			}
			for _, members := range state.Current {
				if len(members) != 3 || members["d"].ID != 0 {
					return false
				}
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		members, err := leader().s.repl.ReadMembers(ctx)
		cancel()
		if err != nil {
			return false
		}
		for _, member := range members {
			if member.ID == "d" {
				return false
			}
		}
		return true
	})
	if rigs["d"].s.Ready() {
		t.Fatal("drained node still ready")
	}
	for _, id := range sessions {
		state, found, err := leader().s.sessions.Load(context.Background(), id)
		if err != nil || !found || state.Epoch != 1 {
			t.Fatal("session lost on drain", id, err)
		}
	}
	if err := leader().s.sessions.Save(context.Background(), &session.State{ClientID: "automatic-after-drain", Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
}

func newAutomaticPlacementCluster(t *testing.T) (map[string]*testRig, map[string]string, func() *testRig) {
	return newAutomaticPlacementClusterWithVoterLimit(t, 3)
}

func newAutomaticPlacementClusterWithVoterLimit(t *testing.T, voterLimit uint64) (map[string]*testRig, map[string]string, func() *testRig) {
	return newPlacementCluster(t, voterLimit, false)
}

// stepped只启动真实复制与数据组，由测试逐轮调用生产协调器来控制故障边界。
// 普通集成验收仍使用完整Run及其定时循环。
func newPlacementCluster(t *testing.T, voterLimit uint64, stepped bool) (map[string]*testRig, map[string]string, func() *testRig) {
	return newPlacementClusterShape(t, voterLimit, stepped, "d", 4, 2)
}

func newPlacementClusterShape(t *testing.T, voterLimit uint64, stepped bool, newcomer string, sessions, shadows uint64) (map[string]*testRig, map[string]string, func() *testRig) {
	t.Helper()
	ids := []string{"a", "b", "c", newcomer}
	pki := mintResizePKI(t, ids)
	peers := map[string]string{}
	replicas := map[string]uint64{}
	for i, id := range ids {
		peers[id] = freeAddr(t)
		replicas[id] = uint64(i + 1)
	}
	var logs safeBuffer
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	rigs := map[string]*testRig{}
	for _, id := range ids {
		r := newAdminRig(t, func(c *config.Config) {
			c.Node.ID, c.Node.Mode = id, config.ModeBootstrap
			if id != "a" {
				c.Node.Mode, c.Node.Seeds = config.ModeJoin, []string{peers["a"]}
			}
			c.Cluster.Voters = 3
			initialPeers := map[string]string{}
			initialReplicas := map[string]uint64{}
			for _, seed := range ids[:3] {
				initialPeers[seed] = peers[seed]
				initialReplicas[seed] = replicas[seed]
			}
			if id == newcomer {
				initialPeers = map[string]string{id: peers[id]}
				initialReplicas = map[string]uint64{id: replicas[id]}
				c.Cluster.Voters = 1
			}
			c.Cluster.Replication = config.ReplicationConfig{Addr: peers[id], CertFile: pki[id][0], KeyFile: pki[id][1], CAFile: pki[id][2], Peers: initialPeers, Replicas: initialReplicas, SessionShards: sessions, ShadowShards: shadows, SessionReplicationFactor: 3, ShadowReplicationFactor: 3, MetadataNonVoting: id == newcomer, MetadataVoterLimit: voterLimit, PumpInterval: config.Duration(50 * time.Millisecond)}
		})
		r.logw = &logs
		var err error
		r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		if err != nil {
			t.Fatal(err)
		}
		if stepped {
			t.Cleanup(func() { _ = r.s.Close() })
			if err := r.s.startReplicationGroup(); err != nil {
				t.Fatal(err)
			}
		} else {
			ctx, cancel := context.WithCancel(context.Background())
			r.cancel, r.done = cancel, make(chan error, 1)
			go func() { r.done <- r.s.Run(ctx) }()
			t.Cleanup(r.stop)
		}
		rigs[id] = r
	}
	wait := func(label string, predicate func() bool) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for !predicate() {
			if time.Now().After(deadline) {
				t.Fatal(label)
			}
			time.Sleep(40 * time.Millisecond)
		}
	}
	if stepped {
		for _, id := range ids[:3] {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			err := rigs[id].s.startReplication(ctx)
			if err == nil {
				err = rigs[id].s.startDataShards(ctx)
			}
			cancel()
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	wait("initial nodes not ready", func() bool {
		for _, id := range ids[:3] {
			if stepped {
				if !rigs[id].s.shardsReady(context.Background()) {
					return false
				}
			} else if !rigs[id].s.Ready() {
				return false
			}
		}
		return true
	})
	leader := func() *testRig { t.Helper(); return waitMetadataLeader(t, rigs, ids) }
	return rigs, peers, leader
}

// waitMetadataLeader 返回当前的元数据 leader，换届期间在期限内等它选出来。
//
// 只看一眼就判失败是错的：刚重启的节点会因为头几个心跳来迟而发起一次选举，
// 旧 leader 见到更高任期先退位，到新 leader 选出之间有约一秒谁都不是 leader。
// 那是正常换届；选不出来才是失败。
func waitMetadataLeader(t *testing.T, rigs map[string]*testRig, ids []string) *testRig {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		for _, id := range ids {
			if !slices.Contains(rigs[id].s.ready.NotReady(), compMeta) && rigs[id].s.repl != nil && rigs[id].s.repl.IsLeader() {
				return rigs[id]
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("metadata leader missing")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// 恢复或刚装配完的节点 Ready 不等于它的每个数据组都已经能响应全组能力协商。
// 策略写入前只读确认当前 leader 与存活参与者；接口的 503 是“结果不确定”，
// 不能当成未提交去重放（同一条见 automaticplacement_test.go 的注释）。
func waitPlacementCapabilitiesReady(t *testing.T, leader func() *testRig, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if placementCapabilitiesReady(leader()) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("全组能力未在期限内就绪")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func placementCapabilitiesReady(rig *testRig) bool {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, record, err := rig.s.readPlacementRecord(ctx)
	if err != nil {
		return false
	}
	for name, state := range record.States {
		group := rig.s.shards
		if name == "shadow" {
			group = rig.s.shadowShards.Load()
		}
		if group == nil {
			return false
		}
		if _, err := group.NegotiatePlacementCapabilities(ctx, state); err != nil {
			return false
		}
	}
	return true
}

func TestAutomaticPlacementWaitsForUnavailableMember(t *testing.T) {
	rigs, peers, leader := newAutomaticPlacementCluster(t)
	rigs["d"].stop()
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", `{"mode":"members","expectedPolicyGeneration":0}`); code != 202 {
		t.Fatal(code, string(body))
	}
	if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/members", map[string]any{"id": "d", "addr": peers["d"], "replicaId": 4, "nonVoting": true}); code != 200 {
		t.Fatal(code, string(body))
	}
	before, err := leader().s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	wait := func(label string, predicate func() bool) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for !predicate() {
			if time.Now().After(deadline) {
				t.Fatal(label)
			}
			time.Sleep(40 * time.Millisecond)
		}
	}
	wait("unavailable participant did not block automatic submission", func() bool {
		observation := leader().s.automaticObservation.Load()
		return observation != nil && observation.Phase == "capabilities" && observation.Error != ""
	})
	after, err := leader().s.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("failed automatic capability check changed intent", err)
	}
	if err := leader().s.sessions.Save(context.Background(), &session.State{ClientID: "automatic-while-blocked", Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal("old data placement stopped serving", err)
	}
	r := rigs["d"]
	r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel, r.done = cancel, make(chan error, 1)
	go func() { r.done <- r.s.Run(ctx) }()
	// No policy or placement request is replayed after the participant returns.
	wait("automatic placement did not resume after member recovery", func() bool {
		raw, err := leader().s.kv.Get(shardLayoutKey)
		if err != nil {
			return false
		}
		var record shardLayoutsRecord
		if json.Unmarshal(raw, &record) != nil {
			return false
		}
		for _, state := range record.States {
			if state.Generation != 2 || state.Target != nil {
				return false
			}
		}
		return r.s.Ready()
	})
	state, found, err := leader().s.sessions.Load(context.Background(), "automatic-while-blocked")
	if err != nil || !found || state.Epoch != 1 {
		t.Fatal("blocked-period write lost", state, found, err)
	}
}

// External downgrade verification runs before any migration, so rejection must
// come from policy preparation rather than a later migration's incidental guard.
func TestAutomaticPlacementPolicyOriginalDiskDowngrade(t *testing.T) {
	testPolicyOriginalDiskDowngrade(t, false)
}

func TestMetadataVoterPolicyOriginalDiskDowngrade(t *testing.T) {
	testPolicyOriginalDiskDowngrade(t, true)
}

func testPolicyOriginalDiskDowngrade(t *testing.T, metadata bool) {
	if os.Getenv("OPENIOT_DOWNGRADE_BINARY") == "" {
		t.Skip("requires fixed baseline server binary")
	}
	// 逐轮装置固定在仅策略提交阶段，避免后台升级到v6抢先改写guard2。
	rigs, _, leader := newPlacementCluster(t, 3, true)
	if err := leader().s.sessions.Save(context.Background(), &session.State{ClientID: "policy-before-migration", Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
	mode, guardVersion := "members", 2
	if metadata {
		mode, guardVersion = "fill", 4
	}
	policyCtx, policyCancel := context.WithTimeout(context.Background(), 15*time.Second)
	var policyErr error
	if metadata {
		policyErr = leader().s.requestMetadataVoterPolicy(policyCtx, mode, 0)
	} else {
		policyErr = leader().s.requestPlacementPolicy(policyCtx, mode, 0)
	}
	policyCancel()
	if policyErr != nil {
		t.Fatal(policyErr)
	}
	raw, err := leader().s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	record := policyRecord(t, raw)
	for _, state := range record.States {
		if state.Generation != 1 || state.Target != nil {
			t.Fatal("test unexpectedly migrated before downgrade")
		}
	}
	r := rigs["a"]
	if err := r.s.Close(); err != nil {
		t.Fatal(err)
	}
	guards := map[string][]byte{}
	for _, name := range []string{"session-layout.json", "shadow-layout.json"} {
		path := filepath.Join(r.s.replDir, name)
		raw, err := os.ReadFile(path)
		var guard struct{ Version int }
		if err != nil || json.Unmarshal(raw, &guard) != nil || guard.Version != guardVersion {
			t.Fatal("missing policy-only guard", name, guard, err)
		}
		guards[path] = raw
	}
	assertBaselineDowngradeRejected(t, r)
	for path, before := range guards {
		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatal("baseline changed policy guard", path, err)
		}
	}
	r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel, r.done = cancel, make(chan error, 1)
	go func() { r.done <- r.s.Run(ctx) }()
	t.Cleanup(r.stop)
	deadline := time.Now().Add(60 * time.Second)
	for !r.s.Ready() {
		if time.Now().After(deadline) {
			t.Fatal("new version did not recover policy directory")
		}
		time.Sleep(40 * time.Millisecond)
	}
	restored, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	got := policyRecord(t, restored)
	if metadata {
		policy := metadataVoterPolicy(got)
		if got.Version != 5 || policy.Mode != metadataVoterFill || policy.Generation != 1 || policy.Intent != nil {
			t.Fatal("metadata policy lost on restart", got)
		}
	} else {
		if placementPolicy(got).Mode != placementModeMembers || placementPolicy(got).Generation != 1 {
			t.Fatal("policy lost on restart", got)
		}
		// 完整Run可正常执行v6接入升级，但不得改变副本或策略代数。
		if got.Version == 6 {
			want, err := initialDataAccess(record)
			if err != nil || !reflect.DeepEqual(want, got.DataAccess) {
				t.Fatal("unexpected access upgrade", got, err)
			}
		} else if got.Version != 4 {
			t.Fatal("unexpected policy version", got.Version)
		}
		if !reflect.DeepEqual(record.States, got.States) {
			t.Fatal("policy-only recovery changed placement")
		}
	}
	state, found, err := r.s.sessionLocal.Load(context.Background(), "policy-before-migration")
	if err != nil || !found || state.Epoch != 1 {
		t.Fatal("data lost after policy downgrade refusal", state, found, err)
	}
	if err := r.s.sessions.Save(context.Background(), &session.State{ClientID: "policy-after-downgrade", Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
}

func TestAutomaticPlacementDrainDuringExpansion(t *testing.T) {
	rigs, peers, leader := newAutomaticPlacementCluster(t)
	read := func() shardLayoutsRecord {
		t.Helper()
		raw, err := leader().s.kv.Get(shardLayoutKey)
		var record shardLayoutsRecord
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &record); err != nil {
			t.Fatal(err)
		}
		return record
	}
	wait := func(label string, predicate func() bool) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for !predicate() {
			if time.Now().After(deadline) {
				t.Fatal(label)
			}
			time.Sleep(40 * time.Millisecond)
		}
	}
	const client = "automatic-inflight-drain"
	if err := leader().s.sessions.Save(context.Background(), &session.State{ClientID: client, Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", `{"mode":"members","expectedPolicyGeneration":0}`); code != 202 {
		t.Fatal(code, string(body))
	}
	if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/members", map[string]any{"id": "d", "addr": peers["d"], "replicaId": 4, "nonVoting": true}); code != 200 {
		t.Fatal(code, string(body))
	}
	var expansion shardLayoutsRecord
	wait("automatic expansion target missing", func() bool {
		expansion = read()
		for _, state := range expansion.States {
			if state.Generation != 2 || state.Target == nil {
				return false
			}
		}
		return true
	})
	// 只重试明确的整记录CAS冲突；超时或503不能当成未提交来重放。
	wait("in-flight drain not accepted", func() bool {
		code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/placement-drains", `{"nodeId":"d","expectedPolicyGeneration":1}`)
		if code == 409 {
			return false
		}
		if code != 202 {
			t.Fatal(code, string(body))
		}
		return true
	})
	drained := read()
	if p := placementPolicy(drained); p.Generation != 2 || !p.Draining["d"] {
		t.Fatal("drain intent missing", p)
	}
	inflight := false
	for name, state := range drained.States {
		if state.Generation != 2 {
			t.Fatal("drain replaced in-flight generation", name, state)
		}
		if state.Target != nil {
			inflight = true
			if !reflect.DeepEqual(state.Target, expansion.States[name].Target) {
				t.Fatal("drain rewrote expansion target", name)
			}
		} else if !reflect.DeepEqual(state.Current, expansion.States[name].Target) {
			t.Fatal("expansion settled to a different target", name)
		}
	}
	if !inflight {
		t.Fatal("test missed in-flight drain window")
	}
	wait("in-flight drain did not converge and retire", func() bool {
		record := read()
		if !record.ExcludedNodes["d"] {
			return false
		}
		for _, state := range record.States {
			if state.Generation != 3 || state.Target != nil {
				return false
			}
			for _, replicas := range state.Current {
				if len(replicas) != 3 || replicas["d"].ID != 0 {
					t.Fatal("drain reduced RF or retained draining identity", replicas)
				}
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		members, err := leader().s.repl.ReadMembers(ctx)
		if err != nil {
			return false
		}
		for _, member := range members {
			if member.ID == "d" {
				return false
			}
		}
		return true
	})
	if rigs["d"].s.Ready() {
		t.Fatal("retired member still ready")
	}
	state, found, err := leader().s.sessions.Load(context.Background(), client)
	if err != nil || !found || state.Epoch != 1 {
		t.Fatal("session lost across expansion and drain", state, found, err)
	}
	if err := leader().s.sessions.Save(context.Background(), &session.State{ClientID: client + "-after", Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
}
