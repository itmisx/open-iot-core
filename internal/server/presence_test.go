package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/awsapi"
	"github.com/itmisx/open-iot-core/internal/broker"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/mqtt/topic"
	"github.com/itmisx/open-iot-core/internal/sigv4"
)

// TestPresenceEventsReachSubscriber 是 OBS-010 的验收：设备上下线经
// $aws/events/presence/{connected|disconnected}/{clientId} 投给订阅方。
//
// 走真实 TCP 与 mTLS，而不是直接调 publishPresence：这条链路要成立，
// 「事件总线 → 消费者 → PublishInternal → 路由 → 订阅方的 iot:Receive
// 复查」每一环都得对，而其中任何一环断掉的表现都一样——订阅得上、
// 收不到东西、不报错。这正是这个功能此前的状态（主题分类认它、路由表
// 容得下它、没有一行代码往上面发过东西）。
func TestPresenceEventsReachSubscriber(t *testing.T) {
	r := newTestRig(t, nil)
	// 默认的设备策略只放行 things/<设备名>/*，订阅不了保留主题。
	// 与 AWS 一样：后端应用要收 presence，策略里得有对应的
	// iot:Subscribe 与 iot:Receive。
	if err := os.WriteFile(filepath.Join(NewRegistry(r.dd.Root()).PoliciesDir(), "device.json"),
		[]byte(policyFullAccess), 0o600); err != nil {
		t.Fatal(err)
	}
	watcherCert := r.issue("watcher")
	devCert := r.issue("dev-1")
	r.start()

	watcher, err := r.dial(&watcherCert)
	if err != nil {
		t.Fatalf("订阅方连接失败: %v", err)
	}
	if ack := watcher.connect("watcher"); ack.Code != reason.Success {
		t.Fatalf("订阅方 CONNACK = %v", ack.Code)
	}
	// 通配符订阅：AWS 的用法就是这一个（单个 clientId 的精确订阅在集群下
	// 还不跨节点，见 ARCH-017 与 docs/prd 里 OBS-166 那条边界）。
	if code := watcher.subscribe("$aws/events/presence/+/+"); code.IsError() {
		t.Fatalf("订阅 presence 主题被拒: %v", code)
	}

	dev, err := r.dial(&devCert)
	if err != nil {
		t.Fatalf("设备连接失败: %v", err)
	}
	if ack := dev.connect("dev-1"); ack.Code != reason.Success {
		t.Fatalf("设备 CONNACK = %v", ack.Code)
	}

	up := watcher.expectPresence(t, "$aws/events/presence/connected/dev-1")
	if up.EventType != "connected" || up.ClientID != "dev-1" {
		t.Errorf("上线负载 = %+v", up)
	}
	if up.Timestamp == 0 {
		t.Errorf("timestamp 应非零: %+v", up)
	}
	if up.SessionIdentifier == "" {
		t.Error("sessionIdentifier 为空：订阅方没法把上下线两条配成一对")
	}
	if up.PrincipalIdentifier == "" {
		t.Error("mTLS 接入的 principalIdentifier 应是证书指纹")
	}
	if !strings.HasPrefix(up.IPAddress, "127.0.0.1") {
		t.Errorf("ipAddress = %q，期望回环地址且不带端口", up.IPAddress)
	}

	// 客户端主动走：disconnectReason 必须是 CLIENT_INITIATED_DISCONNECT。
	dev.send(&packet.Disconnect{Code: reason.NormalDisconnection})
	down := watcher.expectPresence(t, "$aws/events/presence/disconnected/dev-1")
	if down.EventType != "disconnected" || down.ClientID != "dev-1" {
		t.Errorf("下线负载 = %+v", down)
	}
	if !down.ClientInitiatedDisconnect ||
		down.DisconnectReason != "CLIENT_INITIATED_DISCONNECT" {
		t.Errorf("主动断开应报 CLIENT_INITIATED_DISCONNECT 且 clientInitiatedDisconnect 为真: %+v",
			down)
	}
	if down.SessionIdentifier != up.SessionIdentifier {
		t.Errorf("同一次会话的 sessionIdentifier 不同：上线 %q 下线 %q",
			up.SessionIdentifier, down.SessionIdentifier)
	}
	// AWS 文档：**同一次连接的上线与下线带同一个 versionNumber**（它是按
	// 连接递增的，不是按事件）。第一版拿事件总线的 Seq 填，于是两条不同，
	// 按 AWS 样例写的订阅方会把一次连接读成两次。
	if down.VersionNumber != up.VersionNumber {
		t.Errorf("同一次连接的 versionNumber 应相同：上线 %d 下线 %d",
			up.VersionNumber, down.VersionNumber)
	}
	if up.VersionNumber == 0 {
		t.Error("versionNumber 为 0：epoch 没取到")
	}
	// thingName 是本实现刻意的超集（AWS 只在 exclusive thing 下带它）：
	// 没有它，订阅方拿到的只有 clientId 与证书指纹。
	if up.ThingName != "dev-1" || down.ThingName != "dev-1" {
		t.Errorf("thingName = %q / %q，期望 dev-1", up.ThingName, down.ThingName)
	}

	if got := r.s.presence.connected.Load(); got < 2 {
		// 订阅方自己上线也算一条，所以至少两条。
		t.Errorf("presence_published_total{connected} = %d，期望至少 2", got)
	}
	if got := r.s.presence.disconnected.Load(); got != 1 {
		t.Errorf("presence_published_total{disconnected} = %d，期望 1", got)
	}
	if got := r.s.presence.skippedTopic.Load(); got != 0 {
		t.Errorf("不该有跳过的 presence 消息，得到 %d", got)
	}
}

// presenceMessage 是测试侧对两种负载的合并视图。
//
// 刻意不复用实现里的 presenceConnected / presenceDisconnected：那两个
// 结构体正是被测对象，用它们反序列化就等于拿错的那一套验错的那一套
// （§6.13 那个形状）。这里按 AWS 文档里的字段名独立写一遍。
type presenceMessage struct {
	ClientID                  string `json:"clientId"`
	ThingName                 string `json:"thingName"`
	Timestamp                 int64  `json:"timestamp"`
	EventType                 string `json:"eventType"`
	SessionIdentifier         string `json:"sessionIdentifier"`
	PrincipalIdentifier       string `json:"principalIdentifier"`
	IPAddress                 string `json:"ipAddress"`
	ClientInitiatedDisconnect bool   `json:"clientInitiatedDisconnect"`
	DisconnectReason          string `json:"disconnectReason"`
	VersionNumber             uint64 `json:"versionNumber"`
}

// expectPresence 读到指定主题上的一条 presence 消息并解析它。
//
// 别的主题上的消息（订阅方自己的上下线）跳过而不是报错：通配符订阅
// 必然会收到它们，而它们出现的时机取决于调度。
func (c *mqttClient) expectPresence(t *testing.T, name string) presenceMessage {
	t.Helper()
	for {
		pub := c.expect(packet.PUBLISH).(*packet.Publish)
		if pub.QoS == packet.QoS1 {
			// 必须回 PUBACK：不回的话重传定时器到期会再投一遍，
			// 而后面那次 expect 就会读到一条重复的消息。
			c.send(&packet.Ack{Kind: packet.PUBACK, PacketID: pub.PacketID})
		}
		if string(pub.Topic) != name {
			continue
		}
		var msg presenceMessage
		if err := json.Unmarshal(pub.Payload, &msg); err != nil {
			t.Fatalf("解析 %s 的负载失败: %v（负载 %q）", name, err, pub.Payload)
		}
		return msg
	}
}

// TestPresenceSkipsConnectionThatNeverWentOnline 钉住 WasOnline 这个判定
// （OBS-163）。
//
// CONNECT 走到创建会话运行时之后才被拒的连接（配额超限、会话写不进去）
// 也会产出一条 ConnClosed 事件，而它从未在线。发出去就是一条没有对应
// connected 的 disconnected，而订阅方正是靠这两条配对维护「谁在线」。
//
// 装置里的 brk 为 nil，这就是断言本身：真发出去会是一次 nil 解引用。
func TestPresenceSkipsConnectionThatNeverWentOnline(t *testing.T) {
	s := &Server{limits: topic.DefaultLimits()}
	s.publishPresence(&events.Event{
		Kind: events.KindConn, ClientID: "dev-rejected",
		Conn: events.ConnFields{
			Result:     events.ConnClosed,
			ReasonCode: reason.QuotaExceeded,
			WasOnline:  false,
		},
	})
	if got := s.presence.disconnected.Load(); got != 0 {
		t.Errorf("从未在线的连接不该产出 disconnected，计数 = %d", got)
	}
}

// TestPresenceSkipsClientIDThatBreaksTopicName 钉住「clientId 拼不出合法
// 主题名就放弃并计数」（OBS-165）。
//
// MQTT 的 clientId 允许任意 UTF-8，含 + 与 #；而主题名里不许有通配符
// （MQTT-4.7.0-1）。不校验的后果是往路由表里塞一个非法主题名，而发布侧
// 完全不报错。同样靠 nil 的 brk 断言「确实没发」。
func TestPresenceSkipsClientIDThatBreaksTopicName(t *testing.T) {
	for _, clientID := range []string{"dev#1", "dev+1", strings.Repeat("d", 300)} {
		s := &Server{limits: topic.DefaultLimits()}
		s.publishPresence(&events.Event{
			Kind: events.KindConn, ClientID: clientID,
			Conn: events.ConnFields{Result: events.ConnAccepted},
		})
		if got := s.presence.skippedTopic.Load(); got != 1 {
			t.Errorf("clientId %q：skipped = %d，期望 1", clientID, got)
		}
		if got := s.presence.connected.Load(); got != 0 {
			t.Errorf("clientId %q：不该发出 connected，计数 = %d", clientID, got)
		}
	}
}

// TestPresenceIgnoresOtherEvents 确认非连接事件与无 clientId 的事件被跳过。
func TestPresenceIgnoresOtherEvents(t *testing.T) {
	s := &Server{limits: topic.DefaultLimits()}
	s.publishPresence(&events.Event{Kind: events.KindAudit, ClientID: "x"})
	s.publishPresence(&events.Event{Kind: events.KindConn})
	s.publishPresence(&events.Event{
		Kind: events.KindConn, ClientID: "x",
		Conn: events.ConnFields{Result: events.ConnAuthFailed},
	})
	if c, d := s.presence.connected.Load(), s.presence.disconnected.Load(); c != 0 || d != 0 {
		t.Errorf("计数应全为 0，得到 connected=%d disconnected=%d", c, d)
	}
}

// TestAWSDisconnectReason 钉住原因码到 AWS disconnectReason 的映射。
//
// 最要紧的是头两行：主动断开与掉线的**原因码是同一个**，区别只在
// ClientDisconnect 那个标记位上（OBS-164）。
func TestAWSDisconnectReason(t *testing.T) {
	cases := []struct {
		rc              reason.Code
		clientInitiated bool
		want            string
	}{
		{reason.NormalDisconnection, true, "CLIENT_INITIATED_DISCONNECT"},
		{reason.NormalDisconnection, false, "CONNECTION_LOST"},
		{reason.KeepAliveTimeout, false, "MQTT_KEEP_ALIVE_TIMEOUT"},
		{reason.SessionTakenOver, false, "DUPLICATE_CLIENTID"},
		{reason.NotAuthorized, false, "FORBIDDEN_ACCESS"},
		{reason.Banned, false, "FORBIDDEN_ACCESS"},
		{reason.BadUserNameOrPassword, false, "AUTH_ERROR"},
		{reason.QuotaExceeded, false, "THROTTLED"},
		{reason.ConnectionRateExceeded, false, "THROTTLED"},
		{reason.MalformedPacket, false, "CLIENT_ERROR"},
		{reason.ProtocolError, false, "CLIENT_ERROR"},
		{reason.PacketTooLarge, false, "CLIENT_ERROR"},
		{reason.ServerShuttingDown, false, "SERVER_INITIATED_DISCONNECT"},
		// 管理面踢出走 AdministrativeAction，而 AWS 给「用 API 断开连接」
		// 留了单独一个值（2026-11-30 按文档核对）。
		{reason.AdministrativeAction, false, "API_INITIATED_DISCONNECT"},
		{reason.UseAnotherServer, false, "SERVER_INITIATED_DISCONNECT"},
		{reason.ServerUnavailable, false, "SERVER_ERROR"},
		{reason.ServerBusy, false, "SERVER_ERROR"},
		{reason.NoMatchingSubscribers, false, "UNKNOWN"},
	}
	for _, tc := range cases {
		if got := awsDisconnectReason(tc.rc, tc.clientInitiated); got != tc.want {
			t.Errorf("awsDisconnectReason(%v, %v) = %q，期望 %q",
				tc.rc, tc.clientInitiated, got, tc.want)
		}
	}
}

// TestPresenceSessionIdentifierCarriesNode 确认 sessionIdentifier 带节点 ID。
//
// epoch 跨节点不可比（CLU-131）：不带节点 ID 的话，两个节点可能发出同一个
// sessionIdentifier，而订阅方正拿它配对。
func TestPresenceSessionIdentifierCarriesNode(t *testing.T) {
	a := presenceSession(&events.Event{Node: "node-a", Conn: events.ConnFields{Epoch: 7}})
	b := presenceSession(&events.Event{Node: "node-b", Conn: events.ConnFields{Epoch: 7}})
	if a == b {
		t.Errorf("两个节点的同号 epoch 得到同一个 sessionIdentifier: %q", a)
	}
	if !strings.Contains(a, "node-a") {
		t.Errorf("sessionIdentifier %q 里没有节点 ID", a)
	}
}

func TestPresenceRejectsSignedDataPublish(t *testing.T) {
	var buf safeBuffer
	r := newTestRig(t, func(c *config.Config) {
		c.AWSAPI.Enabled = true
		c.AWSAPI.Region = "us-east-1"
		c.AWSAPI.EndpointAddress = "127.0.0.1:8883"
	})
	r.logTo(&buf)
	r.start()
	cred := r.newAWSKey("admin")
	name := "$aws/events/presence/disconnected/victim"
	body := []byte(`{"clientId":"victim","eventType":"disconnected"}`)
	req, err := http.NewRequest(http.MethodPost, "http://"+r.s.AdminAddr()+awsapi.Prefix+"/topics/"+name+"?qos=1&retain=true", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	signAWS(t, req, body, sigv4.ServiceIoTData, cred)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(raw), "AccessDeniedException") {
		t.Fatalf("伪造通知 = %d %s，期望 403 AccessDeniedException", resp.StatusCode, raw)
	}
	if _, ok := r.s.brk.RetainedStore().Get([]byte(name)); ok {
		t.Fatal("被拒的通知进入 retained")
	}
	// 留痕（OBS-176）：拿到 403 的只有调用方自己，运维要能在日志里看见
	// 「谁在试」。审计不记它——审计里的动作应当是已经生效的。
	out := buf.String()
	if !strings.Contains(out, "伪造平台通知被拒") || !strings.Contains(out, "ak:"+cred.id) {
		t.Errorf("日志里没有这次尝试，或没有主体:\n%s", out)
	}
	if !strings.Contains(out, name) {
		t.Errorf("日志没有写出主题:\n%s", out)
	}
	// 计数按入口分，/metrics 上是这条路唯一的观测面。
	if n := platformDenyCount(t, r, "data"); n != 1 {
		t.Errorf("platform_topic_denied_total{via=\"data\"} = %d，期望 1", n)
	}
}

// platformDenyCount 从 broker 的运行指标里取一条入口的计数。
func platformDenyCount(t *testing.T, r *testRig, via string) uint64 {
	t.Helper()
	for _, d := range r.s.brk.Stats().PlatformDenied {
		if d.Via == via {
			return d.Count
		}
	}
	t.Fatalf("指标里没有 via=%s 这一栏", via)
	return 0
}

// 守卫与生产方不能是两份真相（OBS-175）：presence 消费者自己用的那两个前缀
// 必须被同一道判定拒掉。
func TestPresenceProducerPrefixesAreGuarded(t *testing.T) {
	r := newTestRig(t, nil)
	r.start()
	for _, prefix := range []string{presenceConnectedPrefix, presenceDisconnectedPrefix} {
		name := prefix + "victim"
		err := r.s.brk.PublishData(context.Background(), name, []byte("forged"), 1, false)
		if !errors.Is(err, broker.ErrPlatformTopic) {
			t.Errorf("%s 未被来源约束拦下: %v", name, err)
		}
	}
}

// 被拒日志不能把来源约束说成「命中了某条策略语句」。
//
// 由来见 broker 的 denyPolicyMarker：被拒日志与策略调试器是排查授权问题的
// 同一组工具，而这条拒绝根本不出自策略。日志里打一个 -1 的语句号等于让人
// 去策略里找一个不存在的东西，同时调试器对同一个请求会答 Allow——AUTH-035
// 要消掉的恰好就是这种自相矛盾。
func TestPresenceRejectionLogNamesNoStatement(t *testing.T) {
	var buf safeBuffer
	r := newTestRig(t, nil)
	// 放行一切的策略：来源约束优先于策略，这一条才是它要证明的。
	if err := os.WriteFile(filepath.Join(NewRegistry(r.dd.Root()).PoliciesDir(), "device.json"),
		[]byte(policyFullAccess), 0o600); err != nil {
		t.Fatal(err)
	}
	cert := r.issue("attacker")
	r.logTo(&buf)
	r.start()

	c, err := r.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := c.connect("attacker"); ack.Code != reason.Success {
		t.Fatalf("CONNACK = %s", ack.Code)
	}
	name := "$aws/events/presence/disconnected/victim"
	if code := c.publish(name, `{"clientId":"victim"}`, packet.QoS1); code != reason.NotAuthorized {
		t.Fatalf("伪造通知的 PUBACK = %s", code)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(buf.String(), "授权被拒") {
		time.Sleep(20 * time.Millisecond)
	}
	out := buf.String()
	if !strings.Contains(out, "授权被拒") {
		t.Fatalf("被拒的发布未写入日志:\n%s", out)
	}
	if !strings.Contains(out, "来源约束") {
		t.Errorf("日志未说明拒绝来源:\n%s", out)
	}
	if strings.Contains(out, "命中语句") {
		t.Errorf("日志声称有命中语句，而这条拒绝不出自策略:\n%s", out)
	}
	if !strings.Contains(out, "策略调试器会答 Allow") {
		t.Errorf("日志仍把运维指向策略调试器:\n%s", out)
	}
}

// 控制台这条路同样要拦、要留痕、要计数（OBS-173、OBS-176）。
//
// 操作者过了管理面令牌也不行：伪造一条上下线通知不是运维动作，而订阅方
// 分不出它与平台自己发的那一条。
func TestPresenceRejectsConsolePublish(t *testing.T) {
	var buf safeBuffer
	r := newAdminRig(t, nil)
	r.logTo(&buf)
	r.start()

	ws := dialConsoleMQTT(t, r.s.AdminAddr(), testAdminToken)
	defer ws.Close()
	if ready := ws.readJSON(t); ready["op"] != "ready" {
		t.Fatalf("首帧 = %v", ready)
	}
	name := "$aws/events/presence/connected/victim"
	ws.sendJSON(t, map[string]any{"op": "publish", "topic": name, "qos": 1, "retain": true,
		"payload": base64.StdEncoding.EncodeToString([]byte("forged"))})
	if resp := ws.readJSON(t); resp["op"] != "error" {
		t.Fatalf("应答 = %v，期望 error", resp)
	}
	if _, ok := r.s.brk.RetainedStore().Get([]byte(name)); ok {
		t.Fatal("被拒的通知进入 retained")
	}
	out := buf.String()
	if !strings.Contains(out, "伪造平台通知被拒") || !strings.Contains(out, name) {
		t.Errorf("日志里没有这次尝试:\n%s", out)
	}
	if n := platformDenyCount(t, r, "console"); n != 1 {
		t.Errorf("platform_topic_denied_total{via=\"console\"} = %d，期望 1", n)
	}
}
