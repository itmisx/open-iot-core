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
	"sync"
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
	tryPersistent := func(c *mqttClient) *packet.Connack {
		t.Helper()
		var props packet.Properties
		props.SessionExpiry = 3600
		props.Set(packet.PropSessionExpiry)
		c.send(&packet.Connect{Version: packet.V5, ClientID: []byte("resize-device"), Props: props})
		return c.expect(packet.CONNACK).(*packet.Connack)
	}
	connectPersistent := func(c *mqttClient) *packet.Connack {
		t.Helper()
		ack := tryPersistent(c)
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
	ack := tryPersistent(remaining)
	if ack.Code == reason.ServerUnavailable {
		// 幸存节点此刻可能正在接管这条离线会话的订阅，接管会改写会话记录；
		// 重连恰好夹在中间时按设计拒绝一次，由设备退避重连。接管只有一次，
		// 所以只重试一次，再被拒就是缺陷。
		time.Sleep(1100 * time.Millisecond)
		if remaining, err = a.dial(&cert); err != nil {
			t.Fatal(err)
		}
		ack = tryPersistent(remaining)
	}
	if ack.Code != reason.Success {
		t.Fatalf("退役后持久连接失败: %v", ack.Code)
	}
	if !ack.SessionPresent {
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

// 每个分片选一个独立文档，写入累积字段而非反复覆盖一个值；迁移后逐项
// 核对所有已确认写入，避免只验证最后一次写而漏掉中间数据丢失。
func startResizeShadowWrites(t *testing.T, rigs []*testRig, generation uint64) func() {
	t.Helper()
	keys := make([]string, 4)
	for n := 0; ; n++ {
		key := fmt.Sprintf("moving-%d-%d", generation, n)
		slot := cluster.ShardFor(shadowShardBase, 4, key) - shadowShardBase
		keys[slot] = key
		full := true
		for _, key := range keys {
			full = full && key != ""
		}
		if full {
			break
		}
	}
	type outcome struct {
		versions [4]int64
		err      error
	}
	stop := make(chan struct{})
	done := make(chan outcome, 1)
	go func() {
		result := outcome{}
		defer func() { done <- result }()
		for round := 0; ; round++ {
			for i, key := range keys {
				next := result.versions[i] + 1
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				updated, err := rigs[round%len(rigs)].s.applyForwardedShadow(ctx, "", shadow.Command{
					Kind: shadow.CmdUpdate, Thing: key, NowSec: next, ExpectVersion: result.versions[i],
					Patch: shadow.Object{"reported": shadow.Object{fmt.Sprint(next): fmt.Sprint(next)}},
				})
				cancel()
				if err != nil || updated == nil || updated.Version != next {
					result.err = fmt.Errorf("迁移中写入 %s 版本 %d: %+v %v", key, next, updated, err)
					return
				}
				result.versions[i] = next
			}
			select {
			case <-stop:
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}()
	var once sync.Once
	var result outcome
	finish := func() { once.Do(func() { close(stop); result = <-done }) }
	t.Cleanup(finish)
	return func() {
		t.Helper()
		finish()
		if result.err != nil {
			t.Fatal(result.err)
		}
		for i, key := range keys {
			if result.versions[i] < 2 {
				t.Fatalf("分片 %d 未覆盖持续写入", i)
			}
			for _, rig := range rigs {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				doc, ok, err := rig.s.localShadowGet(ctx, key, "")
				cancel()
				if err != nil || !ok || doc.Version != result.versions[i] {
					t.Fatalf("迁移后 %s 读取 %s: %+v %v", rig.mf.NodeID, key, doc, err)
				}
				for version := int64(1); version <= result.versions[i]; version++ {
					if doc.Reported[fmt.Sprint(version)] != fmt.Sprint(version) {
						t.Fatalf("%s 缺少已确认的 %s 写入 %d", rig.mf.NodeID, key, version)
					}
				}
			}
		}
	}
}
