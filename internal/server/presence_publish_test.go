package server

import (
	"context"
	"encoding/base64"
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
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/sigv4"
)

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
