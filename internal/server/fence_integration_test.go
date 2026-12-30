package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// RF=3 over three metadata voters and one non-voter leaves the metadata leader with
// no data replicas. Only it can save capability evidence; data leaders install
// their fences independently. All four participants remain reachable.
func TestSourceFenceMetadataLeaderWithoutDataReplicas(t *testing.T) {
	testSourceFenceBounded(t, false, false, false, false)
}

func TestSourceFenceRecoveryCoordinatorRestart(t *testing.T) {
	testSourceFenceBounded(t, true, true, false, false)
}

func TestSourceFenceFreshReplacement(t *testing.T) {
	testSourceFenceBounded(t, true, false, true, false)
}

func TestSourceFenceDuringEvacuation(t *testing.T) {
	testSourceFenceBounded(t, true, false, false, true)
}

func testSourceFenceBounded(t *testing.T, offline, failover, fresh, inFlight bool) {
	ids := []string{"a", "b", "c", "d"}
	allIDs := append([]string(nil), ids...)
	if fresh {
		allIDs = append(allIDs, "e")
	}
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
		if fresh && id == "e" {
			rigs["e"] = r
			t.Cleanup(r.stop)
			continue // Start only after the source has gone offline.
		}
		ctx, cancel := context.WithCancel(context.Background())
		r.cancel, r.done = cancel, make(chan error, 1)
		go func() { r.done <- r.s.Run(ctx) }()
		t.Cleanup(r.stop)
		rigs[cluster.NodeID(id)] = r
	}
	wait := func(label string, ready func() bool) {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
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
	// 元数据接纳先于数据组装配；全组守卫准备必须等新成员能够回答。
	wait("admitted member data groups not assembled", func() bool {
		return rigs["d"].s.shadowShards.Load() != nil
	})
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
	var source cluster.NodeID
	wait("shadow leader not known before fencing", func() bool {
		if failover || fresh || inFlight {
			// Keep a metadata quorum after stopping both source and coordinator.
			for _, id := range data {
				_, _ = rigs[id].s.shadowShards.Load().BalanceLeadersExcluding(map[cluster.NodeID]uint64{"a": 1, "b": 1, "c": 1})
			}
		}
		var known bool
		source, known = rigs[data[0]].s.shadowShards.Load().LeaderNode("healthy-shadow")
		return known && slices.Contains(data, source) && (!(failover || fresh || inFlight) || source == "d")
	})
	if inFlight {
		var target []cluster.NodeID
		for _, id := range ids {
			if cluster.NodeID(id) != source {
				target = append(target, cluster.NodeID(id))
			}
		}
		requestPlacementSettled(t, coordinator.s, target, 30*time.Second)
	}
	if offline {
		rigs[source].stop()
	}
	if code, body := coordinator.adminReq(t, "POST", "/api/admin/v1/cluster/fences", map[string]any{"nodeId": source, "expectedFenceGeneration": 0}); code != 202 {
		t.Fatalf("fence intent: %d %s", code, body)
	}
	if code, body := coordinator.adminReq(t, "POST", "/api/admin/v1/cluster/fences", map[string]any{"nodeId": source, "expectedFenceGeneration": 0}); code != 200 {
		t.Fatalf("duplicate fence intent: %d %s", code, body)
	}
	if code, body := coordinator.adminReq(t, "GET", "/api/admin/v1/cluster/fences", nil); code != 200 {
		t.Fatalf("fence status: %d %s", code, body)
	} else {
		var status struct {
			Generation uint64            `json:"fenceGeneration"`
			Nodes      []nodeFenceStatus `json:"nodes"`
		}
		if json.Unmarshal(body, &status) != nil || status.Generation != 1 || len(status.Nodes) != 1 || status.Nodes[0].NodeID != source || status.Nodes[0].Phase != map[bool]string{false: "fence-recorded", true: "migrating"}[inFlight] {
			t.Fatal("invalid initial fence status", string(body))
		}
	}
	wait("fences not installed on all data replicas", func() bool {
		for _, id := range data {
			if offline && id == source {
				continue
			}
			r := rigs[id]
			sg, se := r.s.sessionLocal.SessionSourceFenceGeneration(16, string(source))
			hg, he := r.s.shadows.ShadowSourceFenceGeneration(shadowShardBase, string(source))
			if se != nil || he != nil || sg != 1 || hg != 1 {
				return false
			}
		}
		return true
	})
	raw, err := coordinator.s.kv.Get(shardLayoutKey)
	if err != nil || json.Unmarshal(raw, &record) != nil {
		t.Fatal("read final layout", err)
	}
	for _, name := range []string{"session", "shadow"} {
		agreement := record.FenceAgreements[name]
		if !slices.Equal(agreement.Participants, []cluster.NodeID{"a", "b", "c", "d"}) {
			t.Fatal("incomplete control/data evidence", name, agreement.Participants)
		}
	}
	lastLeaders := ""
	wait("fenced source retained shard leadership", func() bool {
		ready := true
		detail := fmt.Sprintf("fenced=%s coordinator=%s", source, coordinatorID)
		for _, name := range ids {
			id := cluster.NodeID(name)
			if offline && id == source {
				continue
			}
			sessionLeader, sessionOK := rigs[id].s.shards.LeaderNode("healthy-origin")
			shadowLeader, shadowOK := rigs[id].s.shadowShards.Load().LeaderNode("healthy-shadow")
			detail += fmt.Sprintf(" %s:session=%s/%t shadow=%s/%t", id, sessionLeader, sessionOK, shadowLeader, shadowOK)
			ready = ready && sessionOK && shadowOK && sessionLeader != source && shadowLeader != source
		}
		if detail != lastLeaders {
			t.Log(detail)
			lastLeaders = detail
		}
		return ready
	})

	confirmCtx, confirmCancel := context.WithTimeout(context.Background(), 10*time.Second)
	var confirmations map[string][]cluster.SourceFenceConfirmation
	if inFlight {
		confirmations = map[string][]cluster.SourceFenceConfirmation{}
		for _, name := range []string{"session", "shadow"} {
			group := coordinator.s.shards
			if name == "shadow" {
				group = coordinator.s.shadowShards.Load()
			}
			confirmations[name], err = group.ConfirmMigrationSourceFences(confirmCtx, record.States[name], source, 1)
			if err != nil {
				break
			}
		}
	} else {
		// 确认要问到分片此刻的 leader，而它可能正好在换届。确认是只读的，
		// 所以只对「不是 leader」在同一个 10 秒期限内再问，其余错误立即失败。
		for {
			confirmations, err = coordinator.s.confirmSourceFences(confirmCtx, source)
			if !errors.Is(err, cluster.ErrNotLeader) || confirmCtx.Err() != nil {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	confirmCancel()
	if err != nil || len(confirmations) != 2 {
		t.Fatal("cross-group fence confirmation", confirmations, err)
	}
	for name, confirmations := range confirmations {
		if len(confirmations) != 1 || confirmations[0].Source != source || confirmations[0].Generation != 1 || confirmations[0].Leader == source || !slices.Contains(data, confirmations[0].Leader) {
			t.Fatal("invalid current leader confirmation", name, confirmations)
		}
	}
	wrongCtx, wrongCancel := context.WithTimeout(context.Background(), 10*time.Second)
	wrong, wrongErr := coordinator.s.shards.ConfirmSourceFences(wrongCtx, record.States["session"], source, 2)
	wrongCancel()
	if wrongErr == nil || wrong != nil {
		t.Fatal("unauthorized future fence generation confirmed", wrong, wrongErr)
	}
	if report, err := coordinator.s.confirmSourceFences(context.Background(), coordinatorID); err == nil || report != nil {
		t.Fatal("unfenced source confirmed", report, err)
	}
	canceled, stop := context.WithCancel(context.Background())
	stop()
	if report, err := coordinator.s.confirmSourceFences(canceled, source); !errors.Is(err, context.Canceled) || report != nil {
		t.Fatal("canceled confirmation", report, err)
	}
	if offline {
		if err := coordinator.s.sessions.Save(context.Background(), &session.State{ClientID: "healthy-origin", Epoch: 1, ExpiryInterval: 3600}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := coordinator.s.applyForwardedShadow(ctx, "", shadow.Command{Kind: shadow.CmdUpdate, Thing: "healthy-shadow", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"value": 1}}})
		if err != nil {
			t.Fatal(err)
		}
		if fresh {
			replacement := rigs["e"]
			runCtx, runCancel := context.WithCancel(context.Background())
			replacement.cancel, replacement.done = runCancel, make(chan error, 1)
			go func() { replacement.done <- replacement.s.Run(runCtx) }()
			if err := coordinator.s.AddClusterNonVotingMember("e", peers["e"], replicas["e"]); err != nil {
				t.Fatal(err)
			}
			wait("fresh replacement cannot resolve offline source", func() bool {
				e := rigs["e"].s
				if slices.Contains(e.ready.NotReady(), compMeta) || e.shadowShards.Load() == nil {
					return false
				}
				attempt, stop := context.WithTimeout(context.Background(), time.Second)
				defer stop()
				members, err := e.repl.ReadMembers(attempt)
				if err != nil || len(members) != 5 {
					return false
				}
				for _, member := range members {
					if member.ID == source && member.MetadataReplicaID() == replicas[string(source)] {
						return true
					}
				}
				return false
			})
			cancel()
			ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
		}
		// A recovery target now replaces the offline source. Confirm the fence
		// during transition before waiting for all replicas and routing to settle.
		var desired []cluster.NodeID
		for _, id := range ids {
			if cluster.NodeID(id) != source {
				desired = append(desired, cluster.NodeID(id))
			}
		}
		if fresh {
			desired = []cluster.NodeID{"e"}
			for _, node := range data {
				if node != source {
					desired = append(desired, node)
				}
			}
		}
		if !inFlight {
			requestPlacementSettled(t, coordinator.s, desired, 30*time.Second)
		}
		raw, err := coordinator.s.kv.Get(shardLayoutKey)
		if err != nil || json.Unmarshal(raw, &record) != nil {
			t.Fatal("read recovery target", err)
		}
		for _, name := range []string{"session", "shadow"} {
			group := coordinator.s.shards
			if name == "shadow" {
				group = coordinator.s.shadowShards.Load()
			}
			state := record.States[name]
			if state.Target == nil {
				t.Fatal("missing migration target")
			}
			if _, err := group.ConfirmSourceFences(ctx, state, source, 1); err == nil {
				t.Fatal("stable confirmation accepted migration")
			}
			// The data leader may change while the migration advances. This is a
			// read-only observation, so retry it as the recovery worker does;
			// never retry the placement write above on an uncertain result.
			deadline := time.Now().Add(30 * time.Second)
			for {
				confirmCtx, confirmCancel := context.WithTimeout(context.Background(), 2*time.Second)
				confirmations, err := group.ConfirmMigrationSourceFences(confirmCtx, state, source, 1)
				confirmCancel()
				if err == nil {
					if len(confirmations) != 1 || confirmations[0].Leader == source {
						t.Fatal("invalid migration fence confirmation", name, confirmations)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("migration fence confirmation", name, confirmations, err)
				}
				time.Sleep(30 * time.Millisecond)
			}
		}
		if failover {
			oldCoordinator, oldID := coordinator, coordinatorID
			oldCoordinator.stop()
			wait("replacement metadata leader not elected", func() bool {
				for _, id := range ids[:3] {
					node := cluster.NodeID(id)
					if node != oldID && rigs[node].s.repl.IsLeader() {
						coordinator, coordinatorID = rigs[node], node
						return true
					}
				}
				return false
			})
			raw, err := coordinator.s.kv.Get(shardLayoutKey)
			if err != nil || json.Unmarshal(raw, &record) != nil {
				t.Fatal("read takeover intent", err)
			}
			for _, state := range record.States {
				if state.Target == nil {
					t.Fatal("recovery skipped unavailable healthy target")
				}
			}
			restart(oldCoordinator)
		}
		wait("offline recovery did not settle", func() bool {
			raw, err := coordinator.s.kv.Get(shardLayoutKey)
			if err != nil || json.Unmarshal(raw, &record) != nil {
				return false
			}
			for _, state := range record.States {
				if state.Generation != 3 || state.Target != nil {
					return false
				}
				for _, members := range state.Current {
					if len(members) != 3 || members[source].ID != 0 {
						return false
					}
				}
			}
			return true
		})
		dataReader := coordinator
		if fresh {
			dataReader = rigs["e"]
		}
		persisted, found, err := dataReader.s.sessionLocal.Load(context.Background(), "healthy-origin")
		if err != nil || !found || persisted.Epoch != 1 {
			t.Fatal("migrated session missing", persisted, found, err)
		}
		document, found := dataReader.s.shadows.Get("healthy-shadow", "")
		if !found || document.Version != 1 {
			t.Fatal("migrated shadow missing", document, found)
		}
		if err := coordinator.s.sessions.Save(context.Background(), &session.State{ClientID: "recovered-origin", Epoch: 1, ExpiryInterval: 3600}); err != nil {
			t.Fatal(err)
		}
		recoveredCtx, recoveredCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer recoveredCancel()
		if _, err := coordinator.s.applyForwardedShadow(recoveredCtx, "", shadow.Command{Kind: shadow.CmdUpdate, Thing: "recovered-shadow", NowSec: 2, Patch: shadow.Object{"reported": shadow.Object{"value": 2}}}); err != nil {
			t.Fatal(err)
		}
		if failover {
			// The source missed the fence commit and all migration stages. Its original
			// disk must learn the permanent fence before any new service permission.
			oldSource := rigs[source]
			restart(oldSource)
			wait("old source metadata did not recover", func() bool {
				if slices.Contains(oldSource.s.ready.NotReady(), compMeta) {
					return false
				}
				return oldSource.s.repl.Barrier(time.Second) == nil
			})
			_ = oldSource.s.renewServicePermission(time.Second)
			if oldSource.s.deviceServiceAllowed() || oldSource.s.Ready() {
				t.Fatal("original-disk source regained service")
			}
			raw, err := oldSource.s.kv.Get(shardLayoutKey)
			var restored shardLayoutsRecord
			if err != nil || json.Unmarshal(raw, &restored) != nil || restored.FencedNodes[source] != 1 {
				t.Fatal("restarted source missed permanent fence", err)
			}
		}
		// 原协调者恢复后可能再次换主。只读确认当前leader后再提交一次
		// 排除请求，不能把恢复早期的leader引用当成永久写入授权。
		wait("retirement coordinator not ready", func() bool {
			for _, name := range ids[:3] {
				candidate := rigs[cluster.NodeID(name)]
				if candidate.s.repl.IsLeader() && candidate.s.repl.Barrier(time.Second) == nil {
					coordinator, coordinatorID = candidate, cluster.NodeID(name)
					return true
				}
			}
			return false
		})
		// 后台补记围栏能力与排除写的是同一条布局记录，读与比较写入之间撞上就
		// 返回「忙」且什么都没提交。只重试这一种，其余错误立即失败。
		wait("offline source exclusion did not commit", func() bool {
			err := coordinator.s.excludePlacementNode(context.Background(), source)
			if err != nil && !errors.Is(err, errPlacementBusy) {
				t.Fatal(err)
			}
			return err == nil
		})
		wait("offline metadata retirement did not finish", func() bool {
			attempt, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			return coordinator.s.finishNodeRetirement(attempt, source) == nil
		})
		members, err := coordinator.s.repl.ReadMembers(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, member := range members {
			if member.ID == source {
				t.Fatal("offline source remains metadata member")
			}
		}
		if code, body := coordinator.adminReq(t, "GET", "/api/admin/v1/cluster/fences", nil); code != 200 {
			t.Fatalf("removed fence status: %d %s", code, body)
		} else {
			var status struct {
				Nodes []nodeFenceStatus `json:"nodes"`
			}
			if json.Unmarshal(body, &status) != nil || len(status.Nodes) != 1 || status.Nodes[0].NodeID != source || status.Nodes[0].Phase != "removed" {
				t.Fatal("retirement status not confirmed", string(body))
			}
		}
		return
	}
	// Exercise the actual authenticated mesh path, including non-log writes.
	// The preceding cross-node confirmation must itself install and drain the
	// ingress fence, without relying on a subsequent renewal timer.
	payload := cluster.MeshPayload{
		Filters: []string{"fenced-mesh/#"}, Things: []string{"fenced-mesh-thing"},
		Shares:   []cluster.ShareCount{{Share: "fenced-workers", Filter: "fenced-mesh/#", Online: 1}},
		Retained: []cluster.RetainedUpdate{{Topic: "fenced-mesh/value", Payload: []byte("late"), Counter: 1, Node: string(source)}},
	}
	if err := rigs[source].s.repl.SendMesh(coordinatorID, payload); err == nil {
		t.Fatal("fenced mesh accepted")
	}
	_, remote := coordinator.s.rt.Route([]byte("fenced-mesh/value"))
	if len(remote) != 0 {
		t.Fatal("fenced interests installed", remote)
	}
	if _, found := coordinator.s.remoteThings.Locate([]byte("fenced-mesh-thing")); found {
		t.Fatal("fenced thing installed")
	}
	if _, found := coordinator.s.rt.Retained().Get([]byte("fenced-mesh/value")); found {
		t.Fatal("fenced retained installed")
	}
	if groups := coordinator.s.rt.RouteShared([]byte("fenced-mesh/value")); len(groups) != 0 {
		t.Fatal("fenced shared group installed", groups)
	}
	var healthyPeer cluster.NodeID
	for _, id := range data {
		if id != source {
			healthyPeer = id
			break
		}
	}
	if err := rigs[healthyPeer].s.repl.SendMesh(coordinatorID, cluster.MeshPayload{Things: []string{"healthy-mesh-thing"}}); err != nil {
		t.Fatal(err)
	}
	if owner, found := coordinator.s.remoteThings.Locate([]byte("healthy-mesh-thing")); !found || owner != healthyPeer {
		t.Fatal("healthy mesh refused", owner, found)
	}
	// The access-only metadata leader can still write through data leaders.
	if err := coordinator.s.sessions.Save(context.Background(), &session.State{ClientID: "healthy-origin", Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
	if err := rigs[source].s.sessions.Save(context.Background(), &session.State{ClientID: "denied-origin", Epoch: 1, ExpiryInterval: 3600}); !errors.Is(err, cluster.ErrStaleEpoch) {
		t.Fatal("fenced session write accepted", err)
	}
	if _, err := rigs[source].s.owners.Claim(context.Background(), "denied-owner", source); err == nil {
		t.Fatal("fenced Claim accepted")
	}
	cmd := shadow.Command{Kind: shadow.CmdUpdate, Thing: "healthy-shadow", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"value": 1}}}
	writeCtx, writeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer writeCancel()
	// Access nodes route via the service adapter; shadowRepl waits for local
	// apply and is only used after routing to a node carrying this shard.
	if _, err := coordinator.s.applyForwardedShadow(writeCtx, "", cmd); err != nil {
		t.Fatal(err)
	}
	cmd.Thing = "denied-shadow"
	_, err = rigs[source].s.shadowRepl.Apply(writeCtx, cmd)
	var domain *shadow.Error
	if !errors.As(err, &domain) || domain.Code != 503 {
		t.Fatal("fenced shadow write accepted", err)
	}
	if !coordinator.s.repl.IsLeader() {
		t.Fatal("metadata-only coordinator lost leadership")
	}
}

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
