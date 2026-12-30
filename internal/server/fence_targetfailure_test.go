package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/session"
	"github.com/itmisx/open-iot-core/internal/shadow"
)

// 迁入目标尚未启动就永久离线，其间再叠加一个健康节点暂离与协调者重启。
func TestFenceReplacementCoordinatorRestart(t *testing.T) {
	ids := []string{"a", "b", "c", "d"}
	allIDs := append([]string(nil), ids...)
	allIDs = append(allIDs, "e")
	pki := mintResizePKI(t, allIDs)
	peers := map[string]string{}
	replicas := map[string]uint64{}
	for i, id := range allIDs {
		peers[id], replicas[id] = freeAddr(t), uint64(i+1)
	}
	var logs safeBuffer
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	rigs := map[cluster.NodeID]*testRig{}
	for _, id := range allIDs {
		r := newAdminRig(t, func(c *config.Config) {
			c.Node.ID, c.Node.Mode = id, config.ModeBootstrap
			if id != "a" {
				c.Node.Mode, c.Node.Seeds = config.ModeJoin, []string{peers["a"]}
			}
			c.Cluster.Voters = 3
			seedPeers, seedReplicas := map[string]string{}, map[string]uint64{}
			for _, seed := range ids[:3] {
				seedPeers[seed], seedReplicas[seed] = peers[seed], replicas[seed]
			}
			if id == "d" || id == "e" {
				seedPeers, seedReplicas = map[string]string{id: peers[id]}, map[string]uint64{id: replicas[id]}
				c.Cluster.Voters = 1
			}
			c.Cluster.Replication = config.ReplicationConfig{
				Addr: peers[id], CertFile: pki[id][0], KeyFile: pki[id][1], CAFile: pki[id][2],
				Peers: seedPeers, Replicas: seedReplicas, SessionShards: 1, ShadowShards: 1,
				SessionReplicationFactor: 3, ShadowReplicationFactor: 3, MetadataVoterLimit: 3, MetadataNonVoting: id == "d" || id == "e",
				PumpInterval: config.Duration(50 * time.Millisecond),
			}
		})
		var err error
		r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		r.cancel, r.done = cancel, make(chan error, 1)
		go func() { r.done <- r.s.Run(ctx) }()
		t.Cleanup(r.stop)
		rigs[cluster.NodeID(id)] = r
	}
	wait := func(label string, ready func() bool) {
		t.Helper()
		timeout := 60 * time.Second
		// 重启后重新观察完整许可期限，再完成两组的复制、交接与额外墓碑。
		// 此组合场景的验收上界独立于普通单故障场景；到期仍按失败处理。
		if label == "offline target replacement did not converge" {
			timeout = 120 * time.Second
		}
		deadline := time.Now().Add(timeout)
		for !ready() {
			if time.Now().After(deadline) {
				t.Fatal(label)
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
	wait("servers not ready", func() bool {
		for _, id := range ids[:3] {
			r := rigs[cluster.NodeID(id)]
			if !r.s.Ready() || len(r.s.MQTTAddrs()) == 0 {
				return false
			}
		}
		return true
	})
	var coordinator *testRig
	var coordinatorID cluster.NodeID
	// 换届空档里谁都不是 leader，见 waitMetadataLeader。
	wait("missing metadata leader", func() bool {
		for _, name := range ids[:3] {
			id := cluster.NodeID(name)
			if r := rigs[id]; r.s.repl.IsLeader() {
				coordinator, coordinatorID = r, id
			}
		}
		return coordinator != nil
	})
	if code, body := coordinator.adminReq(t, "POST", "/api/admin/v1/cluster/members", map[string]any{"id": "d", "addr": peers["d"], "replicaId": 4, "nonVoting": true}); code != 200 {
		t.Fatalf("admission: %d %s", code, body)
	}
	wait("新成员数据组未装配", func() bool { return rigs["d"].s.shadowShards.Load() != nil })
	var data []cluster.NodeID
	for _, id := range ids {
		if cluster.NodeID(id) != coordinatorID {
			data = append(data, cluster.NodeID(id))
		}
	}
	requestPlacementSettled(t, coordinator.s, data, 30*time.Second)
	var record shardLayoutsRecord
	wait("data placement did not leave metadata leader", func() bool {
		raw, err := coordinator.s.kv.Get(shardLayoutKey)
		if err != nil || json.Unmarshal(raw, &record) != nil {
			return false
		}
		if len(record.States) != 2 {
			return false
		}
		for name, state := range record.States {
			if state.Target != nil || state.Generation != 2 {
				return false
			}
			for _, members := range state.Current {
				if len(members) != 3 || members[coordinatorID].ID != 0 {
					return false
				}
			}
			group := coordinator.s.shards
			if name == "shadow" {
				group = coordinator.s.shadowShards.Load()
			}
			for _, local := range group.LocalPlacement(state) {
				if local.RunningReplica != 0 {
					return false
				}
			}
		}
		return true
	})
	if !coordinator.s.repl.IsLeader() {
		t.Fatal("metadata leader changed during topology setup")
	}
	wait("joined node not serving", func() bool { return rigs["d"].s.Ready() && len(rigs["d"].s.MQTTAddrs()) > 0 })

	if err := coordinator.s.AddClusterNonVotingMember("e", peers["e"], replicas["e"]); err != nil {
		t.Fatal(err)
	}
	wait("replacement target data groups not assembled", func() bool {
		return rigs["e"].s.shadowShards.Load() != nil && !slices.Contains(rigs["e"].s.ready.NotReady(), compMeta)
	})
	if err := coordinator.s.sessions.Save(context.Background(), &session.State{ClientID: "replacement-session", Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
	writeCtx, writeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	_, err := coordinator.s.applyForwardedShadow(writeCtx, "", shadow.Command{Kind: shadow.CmdUpdate, Thing: "replacement-shadow", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"before": true}}})
	writeCancel()
	if err != nil {
		t.Fatal(err)
	}
	target := []cluster.NodeID{"e"}
	for _, id := range data {
		if id != "d" {
			target = append(target, id)
		}
	}
	// 先真实准备全部参与者的能力和守卫，再停止尚无副本的目标e，
	// 最后只提交一次已准备的CAS；故障发生在准备与提交之间。
	planCtx, planCancel := context.WithTimeout(context.Background(), 10*time.Second)
	before, plannedRecord, err := coordinator.s.readPlacementRecord(planCtx)
	if err != nil {
		planCancel()
		t.Fatal(err)
	}
	desired := map[cluster.NodeID]string{}
	for _, id := range target {
		desired[id] = peers[string(id)]
	}
	if _, err = planDataAccessPlacement(before, desired); err != nil {
		planCancel()
		t.Fatal(err)
	}
	prepared, err := coordinator.s.confirmPolicyCapabilities(planCtx, before, plannedRecord, dataAccessCapability)
	planCancel()
	if err != nil {
		t.Fatal(err)
	}
	after, err := planDataAccessPlacement(prepared, desired)
	if err != nil {
		t.Fatal(err)
	}
	rigs["e"].stop()
	commitCtx, commitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = coordinator.s.commitPlacementIntent(commitCtx, prepared, after)
	commitCancel()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := coordinator.s.kv.Get(shardLayoutKey)
	if err != nil || json.Unmarshal(raw, &record) != nil {
		t.Fatal(err)
	}
	generations := map[string]uint64{}
	abandoned := map[string]uint64{}
	for name, state := range record.States {
		if state.Generation != 3 || state.Target == nil || state.Target[state.Base]["e"].ID == 0 {
			t.Fatal("missing offline target", name, state)
		}
		generations[name] = state.Generation
		abandoned[name] = state.Target[state.Base]["e"].ID
	}
	restart := func(r *testRig) {
		t.Helper()
		var err error
		r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		r.cancel, r.done = cancel, make(chan error, 1)
		go func() { r.done <- r.s.Run(ctx) }()
	}
	replacementID, replacementRig := coordinatorID, coordinator
	request := map[string]any{"nodeId": "e", "expectedFenceGeneration": 0, "replacementNodeId": coordinatorID, "expectedPlacementGenerations": generations}
	// e 是唯一可省略的围栏来源；另一健康节点暂时离线必须阻止整个提交。
	rigs["d"].stop()
	beforeDenied, err := coordinator.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := coordinator.adminReq(t, "POST", "/api/admin/v1/cluster/fences", request); code != 503 {
		t.Fatal("unavailable survivor was skipped", code, string(body))
	}
	afterDenied, err := coordinator.s.kv.Get(shardLayoutKey)
	if err != nil || string(beforeDenied) != string(afterDenied) {
		t.Fatal("rejected replacement partially committed", err)
	}
	restart(rigs["d"])
	wait("healthy survivor did not recover", func() bool {
		return !slices.Contains(rigs["d"].s.ready.NotReady(), compMeta) && rigs["d"].s.repl.Barrier(time.Second) == nil
	})
	if code, body := coordinator.adminReq(t, "POST", "/api/admin/v1/cluster/fences", request); code != 202 {
		t.Fatalf("replace: %d %s", code, body)
	}
	if code, body := coordinator.adminReq(t, "POST", "/api/admin/v1/cluster/fences", request); code != 200 {
		t.Fatalf("duplicate replace: %d %s", code, body)
	}
	request["replacementNodeId"] = "d"
	if code, body := coordinator.adminReq(t, "POST", "/api/admin/v1/cluster/fences", request); code != 409 {
		t.Fatalf("conflicting replace: %d %s", code, body)
	}
	if code, body := coordinator.adminReq(t, "GET", "/api/admin/v1/cluster/placement", nil); code != 200 {
		t.Fatal(code, string(body))
	} else {
		var result struct {
			Groups map[string]placementGroupStatus `json:"groups"`
		}
		if json.Unmarshal(body, &result) != nil {
			t.Fatal(string(body))
		}
		for name, status := range result.Groups {
			base := record.States[name].Base
			if status.Abandoned[base]["e"].ID != abandoned[name] {
				t.Fatal("missing abandoned status", name, string(body))
			}
		}
	}
	replacementRig.stop()
	wait("replacement coordinator did not take over", func() bool {
		for _, id := range ids[:3] {
			node := cluster.NodeID(id)
			if node != replacementID && rigs[node].s.repl.IsLeader() {
				coordinator, coordinatorID = rigs[node], node
				return true
			}
		}
		return false
	})
	raw, err = coordinator.s.kv.Get(shardLayoutKey)
	var pending shardLayoutsRecord
	if err != nil || json.Unmarshal(raw, &pending) != nil {
		t.Fatal(err)
	}
	for _, state := range pending.States {
		if state.Target == nil {
			t.Fatal("unavailable healthy replacement was skipped")
		}
	}
	restart(replacementRig)
	wait("offline target replacement did not converge", func() bool {
		raw, err := coordinator.s.kv.Get(shardLayoutKey)
		if err != nil || json.Unmarshal(raw, &record) != nil {
			return false
		}
		if record.FencedNodes["e"] != 1 || record.FenceReplacements["e"] != replacementID {
			return false
		}
		for name, state := range record.States {
			if state.Version != 3 || state.Generation != 4 || state.Target != nil || len(state.Abandoned) != 0 {
				return false
			}
			for _, members := range state.Current {
				if len(members) != 3 || members["e"].ID != 0 || members[replacementID].ID <= abandoned[name] {
					return false
				}
			}
		}
		return true
	})
	// 新迁入的 coordinator 不能只通过远程读取冒充已经保存历史数据。
	persisted, found, err := replacementRig.s.sessionLocal.Load(context.Background(), "replacement-session")
	if err != nil || !found || persisted.Epoch != 1 {
		t.Fatal("session not copied", persisted, found, err)
	}
	document, found := replacementRig.s.shadows.Get("replacement-shadow", "")
	if !found || document.Version != 1 {
		t.Fatal("shadow not copied", document, found)
	}
	if err := coordinator.s.sessions.Save(context.Background(), &session.State{ClientID: "replacement-after", Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
	restart(rigs["e"])
	wait("failed target original disk did not recover metadata", func() bool {
		return !slices.Contains(rigs["e"].s.ready.NotReady(), compMeta) && rigs["e"].s.repl.Barrier(time.Second) == nil
	})
	_ = rigs["e"].s.renewServicePermission(time.Second)
	if rigs["e"].s.deviceServiceAllowed() || rigs["e"].s.Ready() {
		t.Fatal("restarted failed target regained service")
	}
	// Exclusion is an idempotent control intent. Background fence evidence may
	// change the whole record between its read and CAS; retry only that conflict.
	wait("offline target exclusion did not commit", func() bool {
		err := coordinator.s.excludePlacementNode(context.Background(), "e")
		if err != nil && !errors.Is(err, errPlacementBusy) {
			t.Fatal(err)
		}
		return err == nil
	})
	wait("offline target metadata not retired", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return coordinator.s.finishNodeRetirement(ctx, "e") == nil
	})
	members, err := coordinator.s.repl.ReadMembers(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range members {
		if member.ID == "e" {
			t.Fatal("retired target remains admitted")
		}
	}
	if os.Getenv("OPENIOT_DOWNGRADE_BINARY") != "" {
		replacementRig.stop()
		// 放置提交都带接入资格，守卫因此直接落到 5，而不是重规划自身要求的 3。
		guards := map[string][]byte{}
		for _, name := range []string{"session-layout.json", "shadow-layout.json"} {
			path := filepath.Join(replacementRig.s.replDir, name)
			raw, err := os.ReadFile(path)
			var guard struct{ Version int }
			if err != nil || json.Unmarshal(raw, &guard) != nil || guard.Version != 5 {
				t.Fatal("missing v5 downgrade guard", name, guard, err)
			}
			guards[path] = raw
		}
		assertBaselineDowngradeRejected(t, replacementRig)
		for path, before := range guards {
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("baseline changed v5 guard", path, err)
			}
		}
		restart(replacementRig)
		wait("replacement did not recover after rejected downgrade", func() bool {
			return replacementRig.s.Ready() && len(replacementRig.s.MQTTAddrs()) > 0
		})
		persisted, found, err := replacementRig.s.sessionLocal.Load(context.Background(), "replacement-session")
		if err != nil || !found || persisted.Epoch != 1 {
			t.Fatal("session lost after rejected downgrade", persisted, found, err)
		}
		document, found := replacementRig.s.shadows.Get("replacement-shadow", "")
		if !found || document.Version != 1 {
			t.Fatal("shadow lost after rejected downgrade", document, found)
		}
		if err := replacementRig.s.sessions.Save(context.Background(), &session.State{ClientID: "replacement-after-downgrade", Epoch: 1, ExpiryInterval: 3600}); err != nil {
			t.Fatal(err)
		}
	}
}
