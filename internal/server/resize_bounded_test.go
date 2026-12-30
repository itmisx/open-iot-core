package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/shadow"
)

// 三个初始 voter 与 RF=3，第四个仅作为元数据 non-voter 加入。
// 端到端验证数据 owner 扩到四台，而每个分片仍只有三个副本。
//
// 扩到 d 与缩回三台走手动放置，最后扩到 e 走自动策略：后者同时验证退役受阻的
// d 不妨碍另一个节点自动迁入（TST-362）。
func TestServerBoundedReplicaResize(t *testing.T) {
	ids := []string{"a", "b", "c", "d", "e"}
	pki := mintResizePKI(t, ids)
	addrs := map[string]string{}
	for _, id := range ids {
		addrs[id] = freeAddr(t)
	}
	rigs := map[string]*testRig{}
	var logs safeBuffer
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	for index, id := range ids {
		rigs[id] = newAdminRig(t, func(c *config.Config) {
			c.Node.ID, c.Node.Mode = id, config.ModeBootstrap
			if id != "a" {
				c.Node.Mode, c.Node.Seeds = config.ModeJoin, []string{addrs["a"]}
			}
			c.Cluster.Voters = 3
			peers := map[string]string{}
			replicas := map[string]uint64{}
			for i, node := range ids[:3] {
				peers[node], replicas[node] = addrs[node], uint64(i+1)
			}
			if index >= 3 {
				c.Node.Mode, c.Node.Seeds = config.ModeJoin, []string{addrs["a"]}
				peers, replicas = map[string]string{id: addrs[id]}, map[string]uint64{id: uint64(index + 1)}
				c.Cluster.Voters = 1 // join 的地址簿只含自己，数据副本集来自复制布局。
			}
			c.Cluster.Replication = config.ReplicationConfig{
				Addr: addrs[id], CertFile: pki[id][0], KeyFile: pki[id][1], CAFile: pki[id][2],
				Peers: peers, Replicas: replicas, SessionShards: 4, ShadowShards: 4,
				SessionReplicationFactor: 3, ShadowReplicationFactor: 3,
				MetadataNonVoting: index >= 3, MetadataVoterLimit: 3, PumpInterval: config.Duration(50 * time.Millisecond),
			}
		})
	}
	a, d := rigs["a"], rigs["d"]
	for _, r := range rigs {
		if err := os.WriteFile(filepath.Join(NewRegistry(r.dd.Root()).PoliciesDir(), "device.json"), []byte(policyFullAccess), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cert := a.issue("bounded-device")
	pubCert := a.issue("bounded-publisher")
	mqttDevices := provisionResizeMQTTDevices(t, a)
	movingPubCert := a.issue("moving-mqtt-publisher")
	for _, id := range ids[1:] {
		rigs[id].cfg.Listeners.MQTTTLS.ClientCAFile = resolvePKIPaths(a.dd, &a.cfg).caCert
	}
	start := func(r *testRig) {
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
	waitReady := func(r *testRig) {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
		for !r.s.Ready() || len(r.s.MQTTAddrs()) == 0 {
			select {
			case err := <-r.done:
				t.Fatalf("节点 %s 提前退出: %v", r.mf.NodeID, err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("节点 %s 未就绪: %v", r.mf.NodeID, r.s.ready.NotReady())
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	for _, id := range ids[:3] {
		r := rigs[id]
		start(r)
		t.Cleanup(r.stop)
	}
	for _, id := range ids[:3] {
		waitReady(rigs[id])
	}
	leader := func() *testRig {
		t.Helper()
		return waitMetadataLeader(t, rigs, ids[:3])
	}
	connect := func(r *testRig, present bool) *mqttClient {
		t.Helper()
		c, err := r.dial(&cert)
		if err != nil {
			t.Fatal(err)
		}
		var props packet.Properties
		props.SessionExpiry = 3600
		props.Set(packet.PropSessionExpiry)
		c.send(&packet.Connect{Version: packet.V5, ClientID: []byte("bounded-device"), Props: props})
		ack := c.expect(packet.CONNACK).(*packet.Connack)
		if ack.Code != reason.Success || ack.SessionPresent != present {
			t.Fatal(ack.Code)
		}
		return c
	}
	client := connect(a, false)
	if rc := client.subscribe("things/bounded-device/messages"); rc.IsError() {
		t.Fatal(rc)
	}
	client.send(&packet.Disconnect{})
	client.expectClosed(5 * time.Second)
	pub, err := a.dial(&pubCert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := pub.connect("bounded-publisher"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	if rc := pub.publish("things/bounded-device/messages", "queued-before-resize", packet.QoS1); rc.IsError() {
		t.Fatal(rc)
	}
	queueDeadline := time.Now().Add(5 * time.Second)
	for {
		st, ok, err := a.s.Sessions().Load(context.Background(), "bounded-device")
		if err == nil && ok && len(st.Queued) == 1 {
			break
		}
		if time.Now().After(queueDeadline) {
			t.Fatalf("离线消息未入队: %+v %v", st, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err = a.s.applyForwardedShadow(ctx, "", shadow.Command{Kind: shadow.CmdUpdate, Thing: "bounded-device", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"value": "retained"}}})
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	start(d)
	t.Cleanup(d.stop)
	if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/members", map[string]any{"id": "d", "addr": addrs["d"], "replicaId": 4, "nonVoting": true}); code != 200 {
		t.Fatalf("RF=3 接纳: %d %s", code, body)
	}
	mqttCheckpoint, finishMQTT := startResizeMQTTTraffic(t, a, rigs["b"], mqttDevices, &movingPubCert)
	defer finishMQTT()
	// 提交动作由调用方给出：同一套收敛与流量核对既验手动放置，也验自动策略。
	resize := func(nodes []string, generation uint64, submit func()) shardLayoutsRecord {
		t.Helper()
		verifyMQTT := mqttCheckpoint()
		defer verifyMQTT()
		verifyWrites := startResizeShadowWrites(t, []*testRig{rigs["a"], rigs["b"], rigs["c"]}, generation)
		defer verifyWrites()
		submit()
		deadline := time.Now().Add(90 * time.Second)
		for {
			raw, err := leader().s.kv.Get(shardLayoutKey)
			var record shardLayoutsRecord
			if err == nil {
				err = json.Unmarshal(raw, &record)
			}
			settled := err == nil && len(record.States) == 2
			for _, state := range record.States {
				settled = settled && state.Generation == generation && state.Target == nil
			}
			if settled {
				for name, state := range record.States {
					owners := map[cluster.NodeID]bool{}
					for _, replicas := range state.Current {
						if len(replicas) != 3 {
							t.Fatalf("%s 副本数不再有界: %+v", name, replicas)
						}
						for id := range replicas {
							owners[id] = true
						}
					}
					if len(owners) != len(nodes) {
						t.Fatalf("%s 数据未覆盖目标 owner: %+v", name, owners)
					}
				}
				if record.MetadataVoterLimit != 3 {
					t.Fatal("控制面投票上限变化")
				}
				for _, id := range nodes {
					for _, file := range []string{"session-layout.json", "shadow-layout.json"} {
						raw, err := os.ReadFile(filepath.Join(rigs[id].s.replDir, file))
						if err != nil {
							t.Fatal(err)
						}
						var guard struct {
							Version int `json:"version"`
						}
						if err := json.Unmarshal(raw, &guard); err != nil || guard.Version != 5 {
							t.Fatalf("节点 %s 迁移完成但缺少降级守卫: %s %v", id, raw, err)
						}
					}
				}
				return record
			}
			if time.Now().After(deadline) {
				stacks := make([]byte, 8<<20)
				n := runtime.Stack(stacks, true)
				for _, stack := range strings.Split(string(stacks[:n]), "\n\n") {
					if strings.Contains(stack, "runPlacementReconcile") || strings.Contains(stack, "replicaControlResponse") || strings.Contains(stack, "runAutomaticPlacement") || strings.Contains(stack, "runRetirementReconcile") {
						t.Log(stack)
					}
				}
				for _, node := range nodes {
					rig := rigs[node]
					t.Logf("migration node=%s notReady=%v automatic=%+v", node, rig.s.ready.NotReady(), rig.s.automaticObservation.Load())
				}
				t.Fatalf("RF=3 迁移未收敛: %+v %v", record, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	placeManually := func(nodes []string) func() {
		return func() {
			t.Helper()
			deadline := time.Now().Add(10 * time.Second)
			for _, id := range nodes {
				for rigs[id].s.shadowShards.Load() == nil {
					if time.Now().After(deadline) {
						t.Fatal("放置参与者数据组尚未装配")
					}
					time.Sleep(20 * time.Millisecond)
				}
			}
			if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement", map[string]any{"nodes": nodes}); code != 202 {
				t.Fatalf("放置提交: %d %s", code, body)
			}
		}
	}
	resize(ids[:4], 2, placeManually(ids[:4]))
	waitReady(d)
	membershipCtx, membershipCancel := context.WithTimeout(context.Background(), 5*time.Second)
	members, err := leader().s.repl.ReadMembers(membershipCtx)
	membershipCancel()
	voters := 0
	for _, m := range members {
		if !m.NonVoting {
			voters++
		}
	}
	if err != nil || len(members) != 4 || voters != 3 {
		t.Fatalf("数据扩入改变控制面票数: %+v %v", members, err)
	}
	queued, version := true, int64(1)
	verify := func(r *testRig) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		doc, ok, err := r.s.localShadowGet(ctx, "bounded-device", "")
		if err != nil || !ok || doc.Version != version || doc.Reported["value"] != "retained" {
			for _, id := range ids[:4] {
				sg := rigs[id].s.shadowShards.Load()
				node, ready := sg.LeaderNode("bounded-device")
				t.Logf("shadow node=%s local=%v leader=%s ready=%v replicas=%v members=%v", id, sg.HasLocalReplica("bounded-device"), node, ready, sg.ReplicaNodes("bounded-device"), rigs[id].s.repl.Members())
			}
			t.Fatalf("影子数据丢失: %+v %v", doc, err)
		}
		updated, err := r.s.applyForwardedShadow(ctx, "", shadow.Command{Kind: shadow.CmdUpdate, Thing: "bounded-device", NowSec: version + 1, ExpectVersion: version, Patch: shadow.Object{"reported": shadow.Object{"value": "retained"}}})
		if err != nil || updated == nil || updated.Version != version+1 {
			t.Fatalf("迁移后影子不可写: %+v %v", updated, err)
		}
		version++
		c := connect(r, true)
		if queued {
			msg := c.expect(packet.PUBLISH).(*packet.Publish)
			if string(msg.Payload) != "queued-before-resize" {
				t.Fatalf("离线数据丢失: %+v", msg)
			}
			c.send(&packet.Ack{Kind: packet.PUBACK, PacketID: msg.PacketID})
			queued = false
		}
		c.publish("things/bounded-device/messages", "after-resize", packet.QoS0)
		msg := c.expect(packet.PUBLISH).(*packet.Publish)
		if string(msg.Payload) != "after-resize" {
			t.Fatal("持久订阅未恢复")
		}
		c.send(&packet.Disconnect{})
		c.expectClosed(5 * time.Second)
	}
	verify(d)
	d.stop()
	start(d)
	waitReady(d)
	verify(d)
	resize(ids[:3], 3, placeManually(ids[:3]))
	verify(a)

	// 先让 d 的排空失败并留下持久退役意图，再阻塞所有可能协调者的
	// 退役串行出口。旧实现共享循环时，此锁也会阻塞下一轮数据扩容。
	d.s.repl.SetNodeQuiesceHandler(func(context.Context) error { return fmt.Errorf("test: retirement temporarily blocked") })
	if code, body := leader().adminReq(t, "DELETE", "/api/admin/v1/cluster/members/d", nil); code == 200 {
		t.Fatalf("排空故障却宣告退役完成: %d %s", code, body)
	}
	assertRetirementStatus(t, a, "d", "pending")
	// 策略在退役已经受阻之后才启用。只重试明确的整记录 CAS 冲突（退役协调也在
	// 写同一条记录），超时与 503 的结果不确定，不能当成未提交来重放。
	policyDeadline := time.Now().Add(15 * time.Second)
	for {
		// 手动放置也会推进策略代数，每次按当前记录取。
		raw, err := leader().s.kv.Get(shardLayoutKey)
		if err != nil {
			t.Fatal(err)
		}
		generation := placementPolicy(policyRecord(t, raw)).Generation
		code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", map[string]any{"mode": "members", "expectedPolicyGeneration": generation})
		if code == 202 {
			break
		}
		if code != 409 || time.Now().After(policyDeadline) {
			t.Fatalf("启用自动策略: %d %s", code, body)
		}
		time.Sleep(50 * time.Millisecond)
	}
	func() {
		for _, id := range ids[:3] {
			rigs[id].s.retirementMu.Lock()
		}
		defer func() {
			for _, id := range ids[:3] {
				rigs[id].s.retirementMu.Unlock()
			}
		}()
		e := rigs["e"]
		start(e)
		t.Cleanup(e.stop)
		// 只接纳成员，不提交放置：迁移必须由后台策略自己发起。
		resize([]string{"a", "b", "c", "e"}, 4, func() {
			if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/members", map[string]any{"id": "e", "addr": addrs["e"], "replicaId": 5, "nonVoting": true}); code != 200 {
				t.Fatalf("接纳替代数据节点: %d %s", code, body)
			}
		})
		waitReady(e)
		verify(e)
		assertRetirementStatus(t, a, "d", "pending")
	}()
	d.s.repl.SetNodeQuiesceHandler(d.s.quiesceExcludedNode)
	deadline := time.Now().Add(20 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		status, err := a.s.retirementStatus(ctx)
		cancel()
		if err == nil && len(status) == 1 && status[0].NodeID == "d" && status[0].Phase == "removed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("独立退役未完成: %+v %v", status, err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	if d.s.Ready() || len(d.s.MQTTAddrs()) != 0 {
		t.Fatal("退役节点仍服务设备")
	}
	if os.Getenv("OPENIOT_DOWNGRADE_BINARY") != "" {
		finishMQTT()
		a.stop()
		assertBaselineDowngradeRejected(t, a)
		start(a)
		waitReady(a)
		verify(a)
	}
}
