package server

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/shadow"
)

func mintResizePKI(t *testing.T, nodes []string) map[string][3]string {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "replication-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	result := make(map[string][3]string)
	for _, nodeID := range nodes {
		var certFile, keyFile, caFile string

		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(2),
			Subject:      pkix.Name{CommonName: nodeID},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{
				x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth,
			},
			DNSNames:    []string{"localhost"},
			IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}

		certFile = filepath.Join(dir, nodeID+".pem")
		keyFile = filepath.Join(dir, nodeID+".key")
		caFile = filepath.Join(dir, "ca.pem")
		write := func(path, blockType string, der []byte) {
			if err := os.WriteFile(path,
				pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		write(certFile, "CERTIFICATE", der)
		write(keyFile, "EC PRIVATE KEY", keyDER)
		write(caFile, "CERTIFICATE", caDER)
		result[nodeID] = [3]string{certFile, keyFile, caFile}
	}
	return result
}

func TestServerBackgroundResizeConverges(t *testing.T) {
	for _, nonVoting := range []bool{false, true} {
		t.Run(fmt.Sprintf("metadata_non_voting=%t", nonVoting), func(t *testing.T) { testServerBackgroundResize(t, nonVoting) })
	}
}

func testServerBackgroundResize(t *testing.T, nonVoting bool) {
	seed := freeAddr(t)
	pki := mintResizePKI(t, []string{"a", "b"})
	makeRig := func(id string, replica uint64) *testRig {
		return newAdminRig(t, func(c *config.Config) {
			c.Node.ID = id
			c.Node.Mode = config.ModeBootstrap
			if id == "b" {
				c.Node.Mode = config.ModeJoin
				c.Node.Seeds = []string{seed}
			}
			c.Cluster.Voters = 1
			c.Cluster.Replication = config.ReplicationConfig{Addr: freeAddr(t), CertFile: pki[id][0], KeyFile: pki[id][1], CAFile: pki[id][2], SessionShards: 2, PumpInterval: config.Duration(50 * time.Millisecond)}
			c.Cluster.Replication.ShadowShards = 2

			c.Cluster.Replication.MetadataNonVoting = id == "b" && nonVoting
			if id == "a" && nonVoting {
				c.Cluster.Replication.MetadataVoterLimit = 1
			}
			if id == "a" {
				c.Cluster.Replication.Addr = seed
			}
			c.Cluster.Replication.Peers = map[string]string{id: c.Cluster.Replication.Addr}
			c.Cluster.Replication.Replicas = map[string]uint64{id: replica}
		})
	}
	a, b := makeRig("a", 1), makeRig("b", 2)
	var logs safeBuffer
	a.logTo(&logs)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	if err := os.WriteFile(filepath.Join(NewRegistry(a.dd.Root()).PoliciesDir(), "device.json"), []byte(policyFullAccess), 0o600); err != nil {
		t.Fatal(err)
	}
	cert := a.issue("resize-device")
	pubCert := a.issue("resize-publisher")
	b.cfg.Listeners.MQTTTLS.ClientCAFile = resolvePKIPaths(a.dd, &a.cfg).caCert
	a.start()
	updateShadow := func(s *Server, version int64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		result, err := s.applyForwardedShadow(ctx, "", shadow.Command{Kind: shadow.CmdUpdate, Thing: "resize-device", NowSec: version,
			ExpectVersion: version - 1, Patch: shadow.Object{"reported": shadow.Object{"value": json.Number(fmt.Sprint(version))}}})
		if err != nil || result == nil || result.Version != version {
			t.Fatalf("影子第 %d 次写入失败: %+v %v", version, result, err)
		}
	}
	checkShadow := func(s *Server, version int64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		doc, ok, err := s.localShadowGet(ctx, "resize-device", "")
		if err != nil || !ok || doc.Version != version || fmt.Sprint(doc.Reported["value"]) != fmt.Sprint(version) {
			t.Fatalf("影子版本 %d 未保留: %+v %v", version, doc, err)
		}
	}
	updateShadow(a.s, 1)
	connectPersistent := func(c *mqttClient) *packet.Connack {
		t.Helper()
		var props packet.Properties
		props.SessionExpiry = 3600
		props.Set(packet.PropSessionExpiry)
		c.send(&packet.Connect{Version: packet.V5, ClientID: []byte("resize-device"), Props: props})
		ack := c.expect(packet.CONNACK).(*packet.Connack)
		if ack.Code != reason.Success {
			t.Fatalf("持久连接失败: %v", ack.Code)
		}
		return ack
	}
	subscriber, err := a.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	connectPersistent(subscriber)
	if rc := subscriber.subscribe("resize/messages"); rc.IsError() {
		t.Fatal(rc)
	}
	subscriber.send(&packet.Disconnect{})
	subscriber.expectClosed(5 * time.Second)
	publisher, err := a.dial(&pubCert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := publisher.connect("resize-publisher"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	if rc := publisher.publish("resize/messages", "before-resize", packet.QoS1); rc.IsError() {
		t.Fatal(rc)
	}
	queueDeadline := time.Now().Add(5 * time.Second)
	for {
		st, ok, err := a.s.Sessions().Load(context.Background(), "resize-device")
		if err == nil && ok && len(st.Queued) == 1 {
			break
		}
		if time.Now().After(queueDeadline) {
			t.Fatalf("离线消息未入队: %+v %v", st, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	startJoin := func() context.Context {
		t.Helper()
		var err error
		b.s, err = New(Options{Config: b.cfg, DataDir: b.dd, Manifest: b.mf,
			Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		b.cancel = cancel
		b.done = make(chan error, 1)
		go func() { b.done <- b.s.Run(ctx) }()
		return ctx
	}
	ctx := startJoin()
	t.Cleanup(b.stop)
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		stacks := make([]byte, 4<<20)
		n := runtime.Stack(stacks, true)
		for _, stack := range strings.Split(string(stacks[:n]), "\n\n") {
			if strings.Contains(stack, "/internal/broker/connect.go:") || strings.Contains(stack, "/internal/cluster/shardownership.go:") {
				t.Log(stack)
			}
		}
	})
	deadline := time.Now().Add(45 * time.Second)
	for {
		err = a.s.addClusterMember("b", b.cfg.Cluster.Replication.Addr, 2, nonVoting)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	// 等新元数据副本可服务，再提交数据面目标。
	for {
		if b.s.shadowShards.Load() != nil {
			if err := b.s.repl.Barrier(time.Second); err == nil {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("元数据未恢复", b.s.ready.NotReady())
		}
	}
	// 请求只提交目标；测试不直接调用分片控制步骤。
	voters := 0
	for _, member := range a.s.ClusterMembers() {
		if !member.NonVoting {
			voters++
		}
		if member.ID == "b" && member.NonVoting != nonVoting {
			t.Fatal("新增节点元数据角色错误")
		}
	}
	wantVoters := 2
	if nonVoting {
		wantVoters = 1
	}
	if voters != wantVoters {
		t.Fatalf("投票成员数=%d，期望 %d", voters, wantVoters)
	}
	requestPlacementHTTP := func(nodes []cluster.NodeID) {
		t.Helper()
		leaderRig := a
		if a.s.repl.LeaderID() == "b" {
			leaderRig = b
		}
		code, body := leaderRig.adminReq(t, "PUT", "/api/admin/v1/cluster/placement", map[string]any{"nodes": nodes})
		if code != 202 {
			t.Fatalf("HTTP 放置意图未接纳: %d %s", code, body)
		}
		var response struct {
			Status    string `json:"status"`
			StatusURL string `json:"statusUrl"`
		}
		if err := json.Unmarshal(body, &response); err != nil || response.Status != "accepted" || response.StatusURL != "/api/admin/v1/cluster/placement" {
			t.Fatalf("放置意图响应不正确: %s %v", body, err)
		}
	}
	requestPlacementHTTP([]cluster.NodeID{"a", "b"})
	for {
		raw, err := a.s.kv.Get(shardLayoutKey)
		var record shardLayoutsRecord
		if err == nil {
			err = json.Unmarshal(raw, &record)
		}
		state := record.States["session"]
		shadowState := record.States["shadow"]
		if err == nil && state.Generation == 2 && state.Target == nil && shadowState.Generation == 2 && shadowState.Target == nil && b.s.Ready() && len(b.s.MQTTAddrs()) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("后台未收敛: session=%+v shadow=%+v err=%v b=%v", state, shadowState, err, b.s.ready.NotReady())
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !b.s.shards.HasLocalReplica("device") {
		t.Fatal("新增节点没有数据副本")
	}

	leader := a.s
	if b.s.repl.IsLeader() {
		leader = b.s
	}
	beforeRemoval, err := leader.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := leader.RemoveClusterMember("b"); err == nil {
		t.Fatal("仍承载数据副本的节点被提前删除")
	}
	afterRemoval, err := leader.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(beforeRemoval, afterRemoval) {
		t.Fatal("被拒的删除修改了复制布局", err)
	}
	checkShadow(b.s, 1)
	updateShadow(b.s, 2)
	resumed, err := b.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := connectPersistent(resumed); !ack.SessionPresent {
		t.Fatal("扩容后未恢复持久会话")
	}
	msg := resumed.expect(packet.PUBLISH).(*packet.Publish)
	if string(msg.Topic) != "resize/messages" || string(msg.Payload) != "before-resize" || msg.QoS != packet.QoS1 {
		t.Fatalf("离线补发错误: %+v", msg)
	}
	resumed.send(&packet.Ack{Kind: packet.PUBACK, PacketID: msg.PacketID})
	// 不重新订阅，验证恢复的订阅仍能接收迁移完成后的写入。
	if rc := resumed.publish("resize/messages", "after-resize", packet.QoS0); rc.IsError() {
		t.Fatal(rc)
	}
	msg = resumed.expect(packet.PUBLISH).(*packet.Publish)
	if string(msg.Payload) != "after-resize" {
		t.Fatalf("恢复订阅未收到新消息: %+v", msg)
	}
	resumed.send(&packet.Disconnect{})
	resumed.expectClosed(5 * time.Second)
	// 只提交一次目标，依靠后台控制器完成缩容和同主机新身份重入。
	resize := func(nodes []cluster.NodeID, generation uint64) cluster.PlacementState {
		t.Helper()
		leader := a.s
		if b.s.repl.IsLeader() {
			leader = b.s
		}
		requestPlacementHTTP(nodes)
		until := time.Now().Add(45 * time.Second)
		for {
			raw, err := leader.kv.Get(shardLayoutKey)
			var record shardLayoutsRecord
			if err == nil {
				err = json.Unmarshal(raw, &record)
			}
			state := record.States["session"]
			shadowState := record.States["shadow"]
			if err == nil && state.Generation == generation && state.Target == nil && shadowState.Generation == generation && shadowState.Target == nil {
				if nonVoting && record.MetadataVoterLimit != 1 {
					t.Fatal("迁移丢失了复制的投票上限")
				}
				return state
			}
			if time.Now().After(until) {
				t.Fatalf("第 %d 代未收敛: session=%+v shadow=%+v err=%v", generation, state, shadowState, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	shrunk := resize([]cluster.NodeID{"a"}, 3)
	if b.s.shadowShards.Load().HasLocalReplica("resize-device") {
		t.Fatal("缩容后影子仍使用旧本地副本")
	}
	checkShadow(b.s, 2)
	updateShadow(b.s, 3)
	if b.s.shards.HasLocalReplica("resize-device") {
		t.Fatal("缩容后旧节点仍使用本地副本")
	}
	// 订阅归属仍在 b；b 已无数据副本，入队必须通过剩余节点完成。
	writer, err := b.dial(&pubCert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := writer.connect("resize-publisher-b"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	if rc := writer.publish("resize/messages", "while-shrunk", packet.QoS1); rc.IsError() {
		t.Fatal(rc)
	}
	until := time.Now().Add(5 * time.Second)
	for {
		st, ok, err := a.s.Sessions().Load(ctx, "resize-device")
		if err == nil && ok && len(st.Queued) == 1 && string(st.Queued[0].Payload) == "while-shrunk" {
			break
		}
		if time.Now().After(until) {
			t.Fatalf("缩容后离线消息未入队: %+v %v", st, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	rejoined := resize([]cluster.NodeID{"a", "b"}, 4)
	checkShadow(b.s, 3)
	updateShadow(b.s, 4)
	for shard, replicas := range rejoined.Current {
		if _, present := replicas["b"]; !present {
			continue
		}
		if replicas["b"].ID <= shrunk.HighWater[shard] {
			t.Fatalf("分片 %d 重新扩入复用了已退役副本身份", shard)
		}
	}
	again, err := b.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := connectPersistent(again); !ack.SessionPresent {
		t.Fatal("重新扩入丢失持久会话")
	}
	msg = again.expect(packet.PUBLISH).(*packet.Publish)
	if string(msg.Topic) != "resize/messages" || string(msg.Payload) != "while-shrunk" {
		t.Fatalf("重新扩入离线补发错误: %+v", msg)
	}
	again.send(&packet.Ack{Kind: packet.PUBACK, PacketID: msg.PacketID})
	again.send(&packet.Disconnect{})
	again.expectClosed(5 * time.Second)
	// 配置仍只有原始自身身份；重启必须从复制布局恢复新生命期身份。
	b.stop()
	startJoin()
	// 覆盖率构建下多组磁盘重放会超过单节点助手的十秒窗口。
	// 仍须在固定期限内实际就绪，提前退出不能被等待掩盖。
	restartDeadline := time.Now().Add(45 * time.Second)
	for !b.s.Ready() || len(b.s.MQTTAddrs()) == 0 {
		select {
		case err := <-b.done:
			t.Fatalf("重启提前退出: %v", err)
		default:
		}
		if time.Now().After(restartDeadline) {
			t.Fatalf("重启未就绪: %v", b.s.ready.NotReady())
		}
		time.Sleep(50 * time.Millisecond)
	}
	checkShadow(b.s, 4)
	updateShadow(b.s, 5)
	checkShadow(a.s, 5)
	restarted, err := b.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := connectPersistent(restarted); !ack.SessionPresent {
		t.Fatal("新身份重启后会话丢失")
	}
	if rc := restarted.publish("resize/messages", "after-restart", packet.QoS0); rc.IsError() {
		t.Fatal(rc)
	}
	msg = restarted.expect(packet.PUBLISH).(*packet.Publish)
	if string(msg.Payload) != "after-restart" {
		t.Fatalf("新身份重启后订阅不可用: %+v", msg)
	}
	// 活连接保留在待退役节点；先迁走数据，再通过真实节点控制 RPC 排空。
	resize([]cluster.NodeID{"a"}, 5)
	oldAddr := b.s.MQTTAddrs()[0]
	leader = a.s
	if b.s.repl.IsLeader() {
		leader = b.s
	}
	if nonVoting {
		var attempts atomic.Int32
		b.s.repl.SetNodeQuiesceHandler(func(context.Context) error {
			attempts.Add(1)
			return fmt.Errorf("test: temporary quiesce failure")
		})
		if err := leader.RemoveClusterMember("b"); err == nil {
			t.Fatal("排空失败却报告删除成功")
		}
		deadline := time.Now().Add(15 * time.Second)
		for attempts.Load() < 2 {
			if time.Now().After(deadline) {
				t.Fatal("排空失败后后台未自动重试")
			}
			time.Sleep(50 * time.Millisecond)
		}
		found := false
		for _, member := range a.s.repl.Members() {
			found = found || member.ID == "b"
		}
		if !found || len(b.s.MQTTAddrs()) == 0 {
			t.Fatalf("排空失败期间提前删除成员或停止设备: found=%t readiness=%v", found, b.s.ready.NotReady())
		}
		assertRetirementStatus(t, a, "b", "pending")
		// 排除意图已提交，排空确认仍失败；从原盘重启，不能因已排除而
		// 退出，也不能重新开放设备端口。暂时占住协调者的退役锁，确保
		// 观察到启动加载排除记录，而不是提前收到新一次排空 RPC。
		func() {
			a.s.retirementMu.Lock()
			defer a.s.retirementMu.Unlock()
			b.stop()
			startJoin()
			deadline = time.Now().Add(30 * time.Second)
			for !b.s.deviceServingStopped() {
				select {
				case err := <-b.done:
					t.Fatalf("已排除节点恢复提前退出: %v", err)
				default:
				}
				if len(b.s.MQTTAddrs()) != 0 || time.Now().After(deadline) {
					t.Fatal("已排除身份重启未保持设备停服")
				}
				time.Sleep(50 * time.Millisecond)
			}
			if b.s.Ready() || len(b.s.MQTTAddrs()) != 0 {
				t.Fatal("退役恢复节点错误报告设备就绪")
			}
		}()
		// 故障解除，不重发删除请求。必须观察真实非空成员表只剩 a。
		deadline = time.Now().Add(20 * time.Second)
		for {
			members := a.s.repl.Members()
			if len(members) == 1 && members[0].ID == "a" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("故障解除后退役未自动完成: %+v", members)
			}
			time.Sleep(50 * time.Millisecond)
		}
		if err := a.s.finishNodeRetirement(context.Background(), "b"); err != nil {
			t.Fatalf("已完成退役重试不幂等: %v", err)
		}
	} else {
		if err := leader.RemoveClusterMember("b"); err != nil {
			t.Fatal(err)
		}
		// 协调者可能就是 b 自己：移除之后它不再是 leader，而前台与后台并行推进
		// 同一次退役，后到的那个必须仍得到成功（CLU-320）。
		t.Logf("退役协调者是被移除的节点=%t", leader == b.s)
		if err := leader.finishNodeRetirement(context.Background(), "b"); err != nil {
			t.Fatalf("已完成的退役再次询问得到失败: %v", err)
		}
	}
	assertRetirementStatus(t, a, "b", "removed")
	restarted.expectClosed(5 * time.Second)
	if b.s.Ready() || len(b.s.MQTTAddrs()) != 0 {
		t.Fatal("已确认排空节点仍报告设备服务可用")
	}
	if conn, err := net.DialTimeout("tcp", oldAddr, time.Second); err == nil {
		_ = conn.Close()
		t.Fatal("退役节点仍接受新的设备连接")
	}
	remaining, err := a.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := connectPersistent(remaining); !ack.SessionPresent {
		t.Fatal("退役排空丢失持久会话")
	}
	if rc := remaining.publish("resize/messages", "after-retirement", packet.QoS0); rc.IsError() {
		t.Fatal(rc)
	}
	msg = remaining.expect(packet.PUBLISH).(*packet.Publish)
	if string(msg.Payload) != "after-retirement" {
		t.Fatal("退役后订阅不可用")
	}
}
