package server

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/session"
)

func TestDeviceQuiesceRequiresAuthorityAndCannotReopen(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) { clusterConfig(t, c, "a") })
	cert := r.issue("drain-device")
	r.start()
	client, err := r.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := client.connect("drain-device"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	if err := r.s.repl.QuiesceNode(context.Background(), "a"); err == nil {
		t.Fatal("没有退役授权也允许排空")
	}
	if !r.s.Ready() || len(r.s.MQTTAddrs()) == 0 {
		t.Fatal("被拒请求停止了设备接入")
	}
	if err := r.s.stopDeviceServing(); err != nil {
		t.Fatal(err)
	}
	client.expectClosed(5 * time.Second)
	if r.s.Ready() || len(r.s.MQTTAddrs()) != 0 {
		t.Fatal("排空后仍报告就绪或监听地址")
	}
	if err := r.s.stopDeviceServing(); err != nil {
		t.Fatal(err)
	}
	if err := r.s.startMQTTListeners(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(r.s.MQTTAddrs()) != 0 || r.s.Ready() {
		t.Fatal("排空后重新挂载设备监听")
	}
}

func assertRetirementStatus(t *testing.T, rig *testRig, id cluster.NodeID, phase string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	code, raw := rig.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil)
	// 被删节点可能正是元数据 leader。换届期间 503 是接口明确的
	// “未知”，只允许重新查询，不能把它解释为完成或使用旧成员回退。
	for code == 503 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
		code, raw = rig.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil)
	}
	if code != 200 {
		t.Fatalf("查询退役状态: %d %s", code, raw)
	}
	var body struct {
		Nodes []nodeRetirementStatus `json:"nodes"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	for _, node := range body.Nodes {
		if node.NodeID == id && node.Phase == phase {
			return
		}
	}
	t.Fatalf("缺少 %s 的 %s 状态: %s", id, phase, raw)
}

func TestRetirementStatusRequiresAvailableAuthority(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	if code, raw := r.adminReqToken(t, "GET", "/api/admin/v1/cluster/retirements", nil, ""); code != 401 {
		t.Fatal(code, string(raw))
	}
	code, raw := r.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil)
	if code != 200 {
		t.Fatal(code, string(raw))
	}
	var body struct {
		Nodes []nodeRetirementStatus `json:"nodes"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || body.Nodes == nil || len(body.Nodes) != 0 {
		t.Fatal(string(raw), err)
	}
	code, raw = r.adminReq(t, "PUT", "/api/admin/v1/users/retirement-reader", map[string]string{"role": roleReader})
	var reader struct {
		Token string `json:"token"`
	}
	if code != 200 || json.Unmarshal(raw, &reader) != nil || reader.Token == "" {
		t.Fatal("无法创建只读凭据", code, string(raw))
	}
	if code, raw := r.adminReqToken(t, "GET", "/api/admin/v1/cluster/retirements", nil, reader.Token); code != 200 {
		t.Fatal("只读角色无法查询退役", code, string(raw))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if nodes, err := r.s.retirementStatus(ctx); !errors.Is(err, context.Canceled) || nodes != nil {
		t.Fatal(nodes, err)
	}
}

func TestRetirementStatusSingleNodeUnavailable(t *testing.T) {
	r := newAdminRig(t, nil)
	r.start()
	if code, raw := r.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil); code != 503 {
		t.Fatal("单机查询伪造了集群状态", code, string(raw))
	}
}

// awaitServerClose 读到连接真正断开为止，返回 DISCONNECT 的原因码（没有则为 0）。
//
// 不用 expectClosed：它把一次读超时也当成"已断开"，而排空要等退役流程走到
// 那一步，超时在这里是常态。
func awaitServerClose(t *testing.T, c *mqttClient, budget time.Duration) reason.Code {
	t.Helper()
	code := reason.Success
	for deadline := time.Now().Add(budget); time.Now().Before(deadline); {
		p, err := c.recv()
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			continue
		}
		if err != nil {
			return code
		}
		if d, ok := p.(*packet.Disconnect); ok {
			code = d.Code
		}
	}
	t.Fatal("连接未被服务端关闭")
	return code
}

// 缩掉一个节点，不得让最后连在它上面的离线设备从此收不到消息（TST-378）。
//
// 扩缩容的其余用例把离线设备全放在 a 上，而 a 从不离开，于是数据副本迁得再
// 完整也照样全绿——这里的设备必须**就在被缩掉的那个节点上**，发布必须贯穿整个
// 退役过程，而不是只在退役前后各发一条。
func TestNodeDrainHandsOffOfflineSubscriptions(t *testing.T) {
	// 默认每会话 100 条，会被持续发布打满；满了丢新的是另一条规则
	// （MQTT-127），混进来就分不清丢在移交还是丢在配额。
	rigs, peers, leader := newFleetPlacementCluster(t, func(c *config.Config) {
		c.Quota = map[string]int{"queued_messages_per_session": 5000}
	})
	wait := func(label string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(90 * time.Second); !ok(); time.Sleep(40 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal(label)
			}
		}
	}
	read := func() shardLayoutsRecord {
		t.Helper()
		record, err := leader().s.readPlacementStatusRecord()
		if err != nil {
			t.Fatal(err)
		}
		return record
	}
	settled := func() bool {
		members := map[cluster.NodeID]string{}
		for _, id := range []string{"a", "b", "c", "d"} {
			members[cluster.NodeID(id)] = peers[id]
		}
		record := read()
		for _, state := range record.States {
			if state.Target != nil || len(state.Abandoned) != 0 {
				return false
			}
			if _, err := state.PlanMembers(3, members); err != cluster.ErrPlacementUnchanged {
				return false
			}
		}
		return rigs["d"].s.Ready() && hasDataAccess(record.DataAccess, record, "d")
	}
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", map[string]any{"mode": "members", "expectedPolicyGeneration": 0}); code != 202 {
		t.Fatal(code, string(body))
	}
	if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/members", map[string]any{"id": "d", "addr": peers["d"], "replicaId": 4, "nonVoting": true}); code != 200 {
		t.Fatal(code, string(body))
	}
	wait("d 未承载数据", settled)
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/policies/handoff", policyFullAccess); code != 204 {
		t.Fatal(code, string(body))
	}
	issue := func(id string) tls.Certificate {
		t.Helper()
		if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/things/"+id, map[string]any{"policyName": "handoff"}); code >= 300 {
			t.Fatal(code, string(body))
		}
		if err := rigs["a"].s.repl.Barrier(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		code, body := rigs["a"].adminReq(t, "POST", "/api/admin/v1/certificates/issue", map[string]any{"thing": id, "policyName": "handoff"})
		if code != 201 {
			t.Fatal(code, string(body))
		}
		cert := issueResp(t, body)
		for _, r := range []string{"b", "c", "d"} {
			if err := rigs[r].s.repl.Barrier(5 * time.Second); err != nil {
				t.Fatal(err)
			}
		}
		return tlsPairFromPEM(t, cert.CertificatePem, cert.PrivateKeyPem, cert.ChainPem)
	}
	connect := func(node, id string, cert tls.Certificate, present bool, will *packet.Will) *mqttClient {
		t.Helper()
		c, err := rigs[node].dial(&cert)
		if err != nil {
			t.Fatal(err)
		}
		props := packet.Properties{SessionExpiry: 3600}
		props.Set(packet.PropSessionExpiry)
		c.send(&packet.Connect{Version: packet.V5, ClientID: []byte(id), Props: props, Will: will})
		if ack := c.expect(packet.CONNACK).(*packet.Connack); ack.Code != reason.Success || ack.SessionPresent != present {
			t.Fatal(id, ack)
		}
		return c
	}

	// 离线设备多取几台，让它们落到不同会话分片，也就落到不同的接管节点。
	type device struct {
		id   string
		cert tls.Certificate
	}
	var offline []device
	for i := range 4 {
		d := device{id: fmt.Sprintf("handoff-off-%d", i)}
		d.cert = issue(d.id)
		c := connect("d", d.id, d.cert, false, nil)
		if code := c.subscribe("handoff/" + d.id + "/#"); code.IsError() {
			t.Fatal(code)
		}
		c.send(&packet.Disconnect{})
		c.expectClosed(5 * time.Second)
		offline = append(offline, d)
	}
	watcher := connect("b", "handoff-watcher", issue("handoff-watcher"), false, nil)
	if code := watcher.subscribe("handoff-will/#"); code.IsError() {
		t.Fatal(code)
	}
	interested := func(on, topic, node string) func() bool {
		return func() bool {
			return slices.Contains(rigs[on].s.rt.Interest().MatchInto(nil, []byte(topic)), cluster.NodeID(node))
		}
	}
	for _, d := range offline {
		wait("离线订阅兴趣未到达 b", interested("b", "handoff/"+d.id+"/m", "d"))
	}
	wait("遗嘱订阅兴趣未到达 d", interested("d", "handoff-will/x", "b"))
	online := connect("d", "handoff-online", issue("handoff-online"), false,
		&packet.Will{Topic: []byte("handoff-will/online"), Payload: []byte("gone"), QoS: packet.QoS1})

	pub := connect("b", "handoff-publisher", issue("handoff-publisher"), false, nil)
	sent := 0
	var sentAt []string // 失败时把缺的那几条对到退役日志的时刻上
	publish := func() {
		t.Helper()
		sent++
		sentAt = append(sentAt, time.Now().Format("05.000"))
		for _, d := range offline {
			if rc := pub.publish("handoff/"+d.id+"/m", fmt.Sprint(sent), packet.QoS1); rc.IsError() {
				t.Fatal(rc)
			}
		}
	}

	// 帧还在去旧接入节点的路上，设备已在另一个节点重连（CLU-327、TST-402）。平时
	// 这个窗口只有几毫秒，所以把帧拦在 c 的收帧入口，等设备在 a 上线再放行。第二轮
	// 让 a 上先有别的订阅者：a 收到过这一帧，但那时设备还没连上来。
	for i, other := range []bool{false, true} {
		id := fmt.Sprintf("handoff-moving-%d", i)
		topicName, cert := "handoff/"+id+"/m", issue(id)
		c := connect("c", id, cert, false, nil)
		if code := c.subscribe("handoff/" + id + "/#"); code.IsError() {
			t.Fatal(code)
		}
		c.send(&packet.Disconnect{})
		c.expectClosed(5 * time.Second)
		wait("设备的离线订阅兴趣未到达 b", interested("b", topicName, "c"))
		if other {
			w := connect("a", "handoff-other", issue("handoff-other"), false, nil)
			if code := w.subscribe("handoff/" + id + "/+"); code.IsError() {
				t.Fatal(code)
			}
			wait("另一个订阅者的兴趣未到达 b", interested("b", topicName, "a"))
			defer w.nc.Close()
		}
		arrived, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		rigs["c"].s.mesh.OnReceive(func(from cluster.NodeID, batch []cluster.Frame) (int, error) {
			once.Do(func() { close(arrived); <-release })
			return rigs["c"].s.brk.DeliverRemote(from, batch)
		})
		if rc := pub.publish(topicName, "in-flight", packet.QoS1); rc.IsError() {
			t.Fatal(rc)
		}
		<-arrived
		c = connect("a", id, cert, true, nil)
		close(release)
		m, err := c.recv()
		if p, ok := m.(*packet.Publish); err != nil || !ok || string(p.Payload) != "in-flight" {
			t.Fatalf("a 上另有订阅者=%v：在途消息丢失: %+v %v", other, m, err)
		} else {
			c.send(&packet.Ack{Kind: packet.PUBACK, PacketID: p.PacketID})
		}
		c.send(&packet.Disconnect{})
		awaitServerClose(t, c, 15*time.Second)
		rigs["c"].s.mesh.OnReceive(rigs["c"].s.brk.DeliverRemote)
	}
	publish()
	shutdownCert := issue("handoff-shutdown") // d 停掉之后 issue 等不到它追平

	if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/placement-drains", map[string]any{
		"nodeId": "d", "expectedPolicyGeneration": placementPolicy(read()).Generation,
	}); code != 202 {
		t.Fatal(code, string(body))
	}
	closed := make(chan reason.Code, 1)
	go func() { closed <- awaitServerClose(t, online, 90*time.Second) }()
	wait("d 未完成退役", func() bool {
		publish()
		time.Sleep(100 * time.Millisecond) // 别把每会话的离线队列上限打满
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		members, err := leader().s.repl.ReadMembers(ctx)
		return err == nil && !slices.ContainsFunc(members, func(m cluster.Member) bool { return m.ID == "d" })
	})
	if rc := <-closed; rc != reason.ServerShuttingDown {
		t.Errorf("退役节点断开设备时的原因码 = 0x%02x，期望 0x8B", byte(rc))
	}
	rigs["d"].stop()
	afterRetirement := sent + 1
	for range 3 {
		publish()
	}
	t.Logf("第 %d 轮起是节点移除之后发布的", afterRetirement)

	if m, err := watcher.recv(); err != nil {
		t.Errorf("退役节点上设备的遗嘱没有到达别的节点: %v", err)
	} else if p, ok := m.(*packet.Publish); !ok || string(p.Topic) != "handoff-will/online" {
		t.Errorf("收到 %+v，期望遗嘱", m)
	}

	for i, d := range offline {
		// 换着节点重连：接管节点不必是设备重连的那一个。
		c := connect([]string{"a", "b", "c"}[i%3], d.id, d.cert, true, nil)
		got := map[string]bool{}
		for len(got) < sent {
			m, err := c.recv()
			if err != nil {
				var missing []string
				for n := 1; n <= sent; n++ {
					if !got[fmt.Sprint(n)] {
						missing = append(missing, fmt.Sprintf("%d@%s", n, sentAt[n-1]))
					}
				}
				t.Errorf("%s 共发 %d 条，读取以 %v 结束，缺 %s", d.id, sent, err, strings.Join(missing, ","))
				break
			}
			// 重叠期内两边各入队一份是允许的（QoS 1），所以按内容去重。
			if p, ok := m.(*packet.Publish); ok {
				got[string(p.Payload)] = true
				c.send(&packet.Ack{Kind: packet.PUBACK, PacketID: p.PacketID})
			} else if p, ok := m.(*packet.Disconnect); ok {
				t.Errorf("%s 在 %s 被服务端断开，原因码 0x%02x", d.id, time.Now().Format("05.000"), byte(p.Code))
			}
		}
		// 趁多数派还在就断开并等检查点落盘（落盘先于关套接字）。留着连接的话，
		// 装置收尾时最后停的节点已没有多数派，要等检查点写入逐次超时。
		c.send(&packet.Disconnect{})
		awaitServerClose(t, c, 15*time.Second)
	}
	t.Logf("退役期间共发布 %d 轮", sent)

	last := connect("c", "handoff-shutdown", shutdownCert, false, nil)
	stopped := make(chan struct{})
	go func() { defer close(stopped); rigs["c"].stop() }()
	if rc := awaitServerClose(t, last, 30*time.Second); rc != reason.ServerShuttingDown {
		t.Errorf("优雅关闭断开设备时的原因码 = 0x%02x，期望 0x8B", byte(rc))
	}
	// 必须等它停完再返回：装置的收尾还会再调一次 stop，两边抢同一个退出信号，
	// 后到的那个会白等满期限，把一次正常的关闭报成没退出。
	<-stopped
}

// 断电后被强制移除的节点没有机会移交：它上面的会话还写着"在线"（TST-380）。
// 它已离开成员表，所以由幸存节点接管订阅，并补上断开时刻——不补的话会话过期
// 永远不开始计时，设备不回来就一直占着。
func TestDepartedNodeSessionsAreAdopted(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) {
		clusterConfig(t, c, "a")
		c.Cluster.Replication.SessionShards = 1
	})
	r.start()
	ctx := context.Background()
	if err := r.s.sessions.Save(ctx, &session.State{
		ClientID: "orphan", Epoch: 5, Owner: "ghost", ExpiryInterval: 3600,
		Subscriptions: []session.Subscription{{Filter: "orphan/#", QoS: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.s.sessions.Save(ctx, &session.State{
		ClientID: "healthy", Epoch: 5, Owner: "b", ExpiryInterval: 3600,
		Subscriptions: []session.Subscription{{Filter: "healthy/#", QoS: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	raw, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatal(err)
	}
	record.ExcludedNodes = map[cluster.NodeID]bool{"ghost": true}
	next, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.store.Apply(ctx, meta.Command{
		ID: "test-exclude-ghost", Kind: meta.CmdCompareRecord,
		Condition: &meta.RecordCondition{Exists: true, Value: raw},
		Records:   []meta.RecordOp{{Key: shardLayoutKey, Value: next}},
	}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		st, ok, err := r.s.sessions.Load(ctx, "orphan")
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		if st.Owner == "a" {
			if st.DisconnectUnixMs == 0 || st.Epoch != 5 || !r.s.rt.Has("orphan", "orphan/#") {
				t.Fatalf("接管不完整: %+v", st)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("已离开节点上的会话没有被接管")
		}
	}
	if st, _, _ := r.s.sessions.Load(ctx, "healthy"); st.Owner != "b" || r.s.rt.Has("healthy", "healthy/#") {
		t.Fatalf("动了没有退役的节点上的会话: %+v", st)
	}
}
