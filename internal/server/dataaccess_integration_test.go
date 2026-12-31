package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/shadow"
)

// 用实际HRW规划选取两个组都没有副本的新身份，不依赖碰巧迁空的旧成员。
func zeroReplicaCandidate(t *testing.T) string {
	t.Helper()
	for n := 0; n < 1000; n++ {
		node := cluster.NodeID(fmt.Sprintf("access-%d", n))
		empty := true
		for _, base := range []uint64{16, shadowShardBase} {
			layout := cluster.ShardLayout{Version: 1, Generation: 1, Base: base, Count: 1, RF: 3, Replicas: map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}, Peers: map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1"}}
			state, err := cluster.InitialPlacementState(layout)
			if err != nil {
				t.Fatal(err)
			}
			_, err = state.PlanMembers(3, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1", node: "new:1"})
			if !errors.Is(err, cluster.ErrPlacementUnchanged) {
				empty = false
				break
			}
		}
		if empty {
			return string(node)
		}
	}
	t.Fatal("没有找到两个组都零副本的候选")
	return ""
}

func TestDataAccessOriginalDiskDowngrade(t *testing.T) {
	if os.Getenv("OPENIOT_DOWNGRADE_BINARY") == "" {
		t.Skip("requires fixed baseline server binary")
	}
	testDataAccessZeroReplicaMQTT(t, false, true, "")
}

func TestDataAccessZeroReplicaCoordinatorFailover(t *testing.T) {
	testDataAccessZeroReplicaMQTT(t, true, false, "leader")
}
func TestDataAccessZeroReplicaQuorumRecovery(t *testing.T) {
	testDataAccessZeroReplicaMQTT(t, false, false, "quorum")
}

func TestDataAccessZeroReplicaPermanentFence(t *testing.T) {
	testDataAccessZeroReplicaMQTT(t, false, false, "fence")
}

func testDataAccessZeroReplicaMQTT(t *testing.T, automatic, downgrade bool, fault string) {
	newcomer := zeroReplicaCandidate(t)
	rigs, peers, leader := newPlacementClusterShape(t, 3, false, newcomer, 1, 1)
	remote := rigs[newcomer]
	wait := func(label string, timeout time.Duration, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatal(label, remote.s.ready.NotReady())
			}
			time.Sleep(40 * time.Millisecond)
		}
	}
	if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/members", map[string]any{"id": newcomer, "addr": peers[newcomer], "replicaId": 4, "nonVoting": true}); code != 200 {
		t.Fatal(code, string(body))
	}
	wait("元数据接纳未恢复数据组", 90*time.Second, func() bool { return remote.s.shadowShards.Load() != nil })
	if remote.s.Ready() || remote.s.dataAccessAllowed.Load() {
		t.Fatal("仅元数据接纳授予设备服务")
	}
	if automatic {
		if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", map[string]any{"mode": "members", "expectedPolicyGeneration": 0}); code != 202 {
			t.Fatal(code, string(body))
		}
	} else {
		if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement", map[string]any{"nodes": []string{"a", "b", "c", newcomer}}); code != 202 {
			t.Fatal(code, string(body))
		}
	}
	wait("零副本节点未获得接入资格", 90*time.Second, func() bool { return remote.s.Ready() && len(remote.s.MQTTAddrs()) > 0 })
	raw, err := leader().s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	record := policyRecord(t, raw)
	if !hasDataAccess(record.DataAccess, record, cluster.NodeID(newcomer)) {
		t.Fatal("未复制接入授权")
	}
	for _, state := range record.States {
		if state.Generation != 1 || state.Target != nil {
			t.Fatal("零副本候选导致虚假迁移", state)
		}
		for _, members := range state.Current {
			if members[cluster.NodeID(newcomer)].ID != 0 {
				t.Fatal("测试节点实际有副本")
			}
		}
	}
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/policies/zero-access-test", policyFullAccess); code != 204 {
		t.Fatal(code, string(body))
	}
	issue := func(thing string) tls.Certificate {
		t.Helper()
		if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/things/"+thing, map[string]any{"policyName": "zero-access-test"}); code != 200 && code != 201 && code != 204 {
			t.Fatal(code, string(body))
		}
		if err := remote.s.repl.Barrier(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		// 装置各节点设备CA独立；由实际接入节点签发，注册仍经复制控制面。
		code, body := remote.adminReq(t, "POST", "/api/admin/v1/certificates/issue", map[string]any{"thing": thing, "policyName": "zero-access-test"})
		if code != 201 {
			t.Fatal(code, string(body))
		}
		out := issueResp(t, body)
		return tlsPairFromPEM(t, out.CertificatePem, out.PrivateKeyPem, out.ChainPem)
	}
	cert := issue("zero-access-device")
	pubCert := issue("zero-access-publisher")
	connect := func(present bool) *mqttClient {
		t.Helper()
		// CONNACK 只有原因码，几种拒绝都是 Server unavailable；失败时把
		// 服务端记下的原因一并打出来，否则偶发失败无从归因。
		rejected, stop := remote.s.bus.Subscribe(events.Filter{
			Kinds: events.KindConn.Mask(), ClientID: "zero-access-device"}, 8)
		defer stop()
		c, err := remote.dial(&cert)
		if err != nil {
			t.Fatal(err)
		}
		var props packet.Properties
		props.SessionExpiry = 3600
		props.Set(packet.PropSessionExpiry)
		c.send(&packet.Connect{Version: packet.V5, ClientID: []byte("zero-access-device"), Props: props})
		ack := c.expect(packet.CONNACK).(*packet.Connack)
		if ack.Code != reason.Success || ack.SessionPresent != present {
			why := "没有收到连接事件"
			select {
			case ev := <-rejected:
				why = ev.Conn.ReasonText
			case <-time.After(time.Second):
			}
			t.Fatal("远端持久会话连接失败", ack, why)
		}
		return c
	}
	client := connect(false)
	topic := "things/zero-access-device/messages"
	if code := client.subscribe(topic); code.IsError() {
		t.Fatal(code)
	}
	client.send(&packet.Disconnect{})
	client.expectClosed(5 * time.Second)
	pub, err := remote.dial(&pubCert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := pub.connect("zero-access-publisher"); ack.Code != reason.Success {
		t.Fatal(ack)
	}
	if code := pub.publish(topic, "queued-on-zero-replica", packet.QoS1); code.IsError() {
		t.Fatal(code)
	}
	wait("远端离线队列未提交", 5*time.Second, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		state, found, err := remote.s.sessions.Load(ctx, "zero-access-device")
		return err == nil && found && len(state.Queued) == 1
	})
	// 遵守同clientId每秒一次连接限额，业务报文仍保持5秒期限。
	time.Sleep(1100 * time.Millisecond)
	client = connect(true)
	message := client.expect(packet.PUBLISH).(*packet.Publish)
	if string(message.Payload) != "queued-on-zero-replica" {
		t.Fatal("离线消息内容错误", message)
	}
	client.send(&packet.Ack{Kind: packet.PUBACK, PacketID: message.PacketID})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err = remote.s.applyForwardedShadow(ctx, "", shadow.Command{Kind: shadow.CmdUpdate, Thing: "zero-access-device", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"remote": true}}})
	cancel()
	if err != nil {
		t.Fatal("零副本影子写入失败", err)
	}
	readShadow := func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		doc, found, err := remote.s.localShadowGet(ctx, "zero-access-device", "")
		if err != nil || !found || doc.Version != 1 || doc.Reported["remote"] != true {
			t.Fatal("零副本影子读取失败", doc, found, err)
		}
	}
	readShadow()
	client.send(&packet.Disconnect{})
	client.expectClosed(5 * time.Second)
	pub.send(&packet.Disconnect{})
	pub.expectClosed(5 * time.Second)
	if fault != "" {
		switch fault {
		case "fence":
			if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/fences", map[string]any{"nodeId": newcomer, "expectedFenceGeneration": 0}); code != 202 {
				t.Fatal(code, string(body))
			}
			wait("永久围栏未撤销零副本服务", 5*time.Second, func() bool { return !remote.s.deviceServiceAllowed() })
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _, err := remote.s.localShadowGet(ctx, "zero-access-device", "")
			cancel()
			if !errors.Is(err, errShadowServiceUnavailable) {
				t.Fatal("围栏后仍提供影子读取", err)
			}
			remote.stop()
			remote.s, err = New(Options{Config: remote.cfg, DataDir: remote.dd, Manifest: remote.mf})
			if err != nil {
				t.Fatal(err)
			}
			runCtx, runCancel := context.WithCancel(context.Background())
			remote.cancel, remote.done = runCancel, make(chan error, 1)
			go func() { remote.done <- remote.s.Run(runCtx) }()
			wait("围栏节点未恢复控制通道", 15*time.Second, func() bool { return remote.s.shadowShards.Load() != nil && remote.s.repl.Barrier(time.Second) == nil })
			if err := remote.s.renewServicePermission(time.Second); err != nil {
				t.Fatal(err)
			}
			if remote.s.Ready() || remote.s.deviceServiceAllowed() || remote.s.dataAccessAllowed.Load() {
				t.Fatal("历史授权在原盘重启后复活")
			}
			current, err := remote.s.kv.Get(shardLayoutKey)
			if err != nil {
				t.Fatal(err)
			}
			fenced := policyRecord(t, current)
			if fenced.FencedNodes[cluster.NodeID(newcomer)] != 1 || hasDataAccess(fenced.DataAccess, fenced, cluster.NodeID(newcomer)) || !reflect.DeepEqual(fenced.DataAccess, record.DataAccess) {
				t.Fatal("永久围栏或历史授权恢复错误")
			}
			if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement", map[string]any{"nodes": []string{"a", "b", "c", newcomer}}); code != 400 {
				t.Fatal("围栏身份重新获得资格", code, string(body))
			}
			return
		case "leader":
			old := leader()
			old.stop()
			wait("零副本接入协调者未换主", 15*time.Second, func() bool {
				for _, id := range []string{"a", "b", "c"} {
					r := rigs[id]
					if r != old && r.s.repl.IsLeader() && r.s.repl.Barrier(time.Second) == nil {
						return true
					}
				}
				return false
			})
			wait("换主后远端数据不可用", 15*time.Second, func() bool { return remote.s.deviceServiceAllowed() && remote.s.shardsReady(context.Background()) })
			readShadow()
			old.start()
		case "quorum":
			rigs["a"].stop()
			rigs["b"].stop()
			if err := remote.s.renewServicePermission(time.Second); err == nil {
				t.Fatal("零副本节点无多数派仍续约")
			}
			wait("零副本节点失去多数派仍有许可", clusterServiceLeaseTTL+5*time.Second, func() bool { return !remote.s.deviceServiceAllowed() })
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _, err := remote.s.localShadowGet(ctx, "zero-access-device", "")
			cancel()
			if !errors.Is(err, errShadowServiceUnavailable) {
				t.Fatal("许可失效后影子仍可读", err)
			}
			if denied, err := remote.dial(&cert); err == nil {
				wire, err := packet.Encode(&packet.Connect{Version: packet.V5, ClientID: []byte("zero-access-device")}, packet.V5)
				if err != nil {
					t.Fatal(err)
				}
				_ = denied.nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if _, err := denied.nc.Write(wire); err == nil {
					if reply, err := denied.recv(); err == nil {
						ack, ok := reply.(*packet.Connack)
						if !ok || ack.Code == reason.Success {
							t.Fatal("无多数派设备接入未拒绝", reply)
						}
					}
				}
				_ = denied.nc.Close()
			}
			rigs["b"].start()
			wait("零副本多数派恢复后未续约", 15*time.Second, func() bool { return remote.s.deviceServiceAllowed() && remote.s.shardsReady(context.Background()) })
			readShadow()
			rigs["a"].start()
		}
		current, err := leader().s.kv.Get(shardLayoutKey)
		if err != nil {
			t.Fatal(err)
		}
		recovered := policyRecord(t, current)
		if !reflect.DeepEqual(recovered.DataAccess, record.DataAccess) || !reflect.DeepEqual(recovered.States, record.States) {
			t.Fatal("故障恢复重复授权或改写副本布局")
		}
		c := connect(true)
		c.send(&packet.Disconnect{})
		c.expectClosed(5 * time.Second)
		// 之后的原盘重启与排空退役由换主那条走同样的步骤验收（TST-395）。
		if fault == "quorum" {
			// 没有多数派时也必须很快退出：就绪探测要读成员表，而那次读
			// 等不到结果；它不理会关闭信号时这里要 15 秒以上（CLU-322）。
			rigs["a"].stop()
			rigs["b"].stop()
			time.Sleep(time.Second) // 让探测先卡进那次成员读里
			started := time.Now()
			remote.stop()
			elapsed := time.Since(started)
			t.Logf("失去多数派时零副本节点关闭耗时 %s", elapsed)
			if elapsed > 5*time.Second {
				t.Fatalf("失去多数派时零副本节点关闭用了 %s", elapsed)
			}
			return
		}
	}
	if automatic {
		waitPlacementCapabilitiesReady(t, leader, 15*time.Second)
		if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", map[string]any{"mode": "manual", "expectedPolicyGeneration": 1}); code != 202 {
			t.Fatal(code, string(body))
		}
	}
	remote.stop()
	if downgrade {
		// 旧版无法解析新增non-voter的单身份RF3配置。使用配置兼容的
		// 初始成员原盘验证guard5，不能把更早的配置拒绝当成守卫证据。
		seed := rigs["a"]
		seed.stop()
		guards := map[string][]byte{}
		for _, r := range []*testRig{seed, remote} {
			for _, name := range []string{"session-layout.json", "shadow-layout.json"} {
				path := filepath.Join(r.s.replDir, name)
				data, err := os.ReadFile(path)
				var guard struct{ Version int }
				if err != nil || json.Unmarshal(data, &guard) != nil || guard.Version != 5 {
					t.Fatal("缺少接入guard5", r.mf.NodeID, name, guard, err)
				}
				guards[path] = data
			}
		}
		assertBaselineDowngradeRejected(t, seed)
		for path, before := range guards {
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("旧二进制改写guard5", path, err)
			}
		}
		seed.s, err = New(Options{Config: seed.cfg, DataDir: seed.dd, Manifest: seed.mf})
		if err != nil {
			t.Fatal(err)
		}
		seedCtx, seedCancel := context.WithCancel(context.Background())
		seed.cancel, seed.done = seedCancel, make(chan error, 1)
		go func() { seed.done <- seed.s.Run(seedCtx) }()
		wait("初始成员guard5原盘恢复失败", 90*time.Second, func() bool { return seed.s.Ready() })
	}
	remote.s, err = New(Options{Config: remote.cfg, DataDir: remote.dd, Manifest: remote.mf})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, runCancel := context.WithCancel(context.Background())
	remote.cancel, remote.done = runCancel, make(chan error, 1)
	go func() { remote.done <- remote.s.Run(runCtx) }()
	wait("零副本资格原盘恢复失败", 90*time.Second, func() bool { return remote.s.Ready() && len(remote.s.MQTTAddrs()) > 0 })
	restored, err := remote.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after := policyRecord(t, restored)
	if !reflect.DeepEqual(after.DataAccess, record.DataAccess) || !reflect.DeepEqual(after.States, record.States) {
		t.Fatal("重启或切manual改变资格/副本布局")
	}
	resumed := connect(true)
	resumed.send(&packet.Disconnect{})
	resumed.expectClosed(5 * time.Second)
	readShadow()
	// 同一条标准：原盘重启后的节点 Ready 也不等于全组能力已能协商。
	waitPlacementCapabilitiesReady(t, leader, 15*time.Second)
	generation := placementPolicy(after).Generation
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", map[string]any{"mode": "members", "expectedPolicyGeneration": generation}); code != 202 {
		t.Fatal(code, string(body))
	}
	if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/placement-drains", map[string]any{"nodeId": newcomer, "expectedPolicyGeneration": generation + 1}); code != 202 {
		t.Fatal(code, string(body))
	}
	wait("零副本接入节点未完成排空退役", 90*time.Second, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		members, err := leader().s.repl.ReadMembers(ctx)
		if err != nil {
			return false
		}
		for _, member := range members {
			if string(member.ID) == newcomer {
				return false
			}
		}
		return !remote.s.Ready() && !remote.s.deviceServiceAllowed()
	})
	retiredRaw, err := leader().s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	retired := policyRecord(t, retiredRaw)
	if !retired.ExcludedNodes[cluster.NodeID(newcomer)] || hasDataAccess(retired.DataAccess, retired, cluster.NodeID(newcomer)) || !reflect.DeepEqual(retired.DataAccess, record.DataAccess) {
		t.Fatal("永久排除未覆盖历史接入授权", retired)
	}
}
