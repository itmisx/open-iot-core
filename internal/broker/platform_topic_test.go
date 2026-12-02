package broker

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/session"
)

// 完全放行策略也不能伪造平台通知；拒绝必须早于 retained 和路由。
func TestPresenceRejectsClientPublish(t *testing.T) {
	for _, event := range []string{"connected", "disconnected"} {
		for _, qos := range []packet.QoS{packet.QoS0, packet.QoS1, packet.QoS2} {
			for _, retain := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/qos%d/retain%t", event, qos, retain), func(t *testing.T) {
					r := newPolicyRig(t, policyFull, nil)
					name := "$aws/events/presence/" + event + "/victim"
					tap, err := r.b.OpenTap()
					if err != nil {
						t.Fatal(err)
					}
					defer tap.Close()
					if err := tap.Subscribe(name, 1); err != nil {
						t.Fatal(err)
					}
					c := r.dial(ConnInfo{})
					c.connect("attacker", true)
					c.send(&packet.Publish{Topic: []byte(name), Payload: []byte("forged"), QoS: qos, Retain: retain, PacketID: 1})
					if qos > 0 {
						kind := packet.PUBACK
						if qos == packet.QoS2 {
							kind = packet.PUBREC
						}
						if ack := c.expect(kind).(*packet.Ack); ack.Code != reason.NotAuthorized {
							t.Fatalf("拒绝原因 = %s", ack.Code)
						}
					}
					// PINGRESP 是读循环已处理前一条 QoS 0 的同步屏障。
					c.send(&packet.Pingreq{})
					c.expect(packet.PINGRESP)
					assertNoForgedPresence(t, r, tap, name)
				})
			}
		}
	}
}

func assertNoForgedPresence(t *testing.T, r *rig, tap *Tap, name string) {
	t.Helper()
	if _, ok := r.b.RetainedStore().Get([]byte(name)); ok {
		t.Fatal("伪造消息进入 retained")
	}
	select {
	case m := <-tap.Messages():
		t.Fatalf("收到伪造通知: %+v", m)
	default:
	}
	// 同一订阅继续允许平台内部发送通知。
	r.b.PublishInternal(name, []byte("real"), true)
	select {
	case m := <-tap.Messages():
		if string(m.Payload) != "real" {
			t.Fatalf("负载 = %q", m.Payload)
		}
	default:
		t.Fatal("平台通知被误拦截")
	}
}

func TestPresenceRejectsWillAndExternalAPIs(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	name := "$aws/events/presence/disconnected/victim"
	tap, err := r.b.OpenTap()
	if err != nil {
		t.Fatal(err)
	}
	defer tap.Close()
	if err := tap.Subscribe(name, 1); err != nil {
		t.Fatal(err)
	}
	for _, retain := range []bool{false, true} {
		if err := r.b.PublishData(context.Background(), name, []byte("forged"), 1, retain); !errors.Is(err, ErrPlatformTopic) {
			t.Fatalf("PublishData = %v", err)
		}
		if err := r.b.PublishConsole(context.Background(), ConsolePublish{Topic: name, Payload: []byte("forged"), QoS: 1, Retain: retain}); !errors.Is(err, ErrPlatformTopic) {
			t.Fatalf("PublishConsole = %v", err)
		}
		c := r.dial(ConnInfo{})
		id := fmt.Sprintf("attacker-%t", retain)
		c.send(&packet.Connect{Version: packet.V5, ClientID: []byte(id), CleanStart: true,
			Will: &packet.Will{Topic: []byte(name), Payload: []byte("forged"), QoS: packet.QoS1, Retain: retain}})
		if ack := c.expect(packet.CONNACK).(*packet.Connack); ack.Code != reason.Success {
			t.Fatal(ack.Code)
		}
		_ = c.nc.Close()
		r.waitClientGone(id)
	}
	assertNoForgedPresence(t, r, tap, name)
}

// 「复用报文标识却换了主题」是 finishPublish 那道判定唯一到得了的路径。
//
// 入口判定查的是 pp.Topic，而 QoS 2 重发续上的是 pending.Topic：两者不同时，
// 只有 finishPublish 里那一道还拦得住。
func TestPresenceRejectsQoS2Replay(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	name := "$aws/events/presence/disconnected/victim"
	tap, err := r.b.OpenTap()
	if err != nil {
		t.Fatal(err)
	}
	defer tap.Close()
	if err := tap.Subscribe(name, 1); err != nil {
		t.Fatal(err)
	}
	c := r.dial(ConnInfo{})
	c.connect("attacker", true)
	cn := r.b.lookup("attacker")
	if cn == nil {
		t.Fatal("连接未登记")
	}
	// 伪装成一条待处理的入站 QoS 2：标识已登记，而负载是 presence 通知。
	if _, err := cn.rt.AddPendingInbound(cn.epoch, 1, session.QueuedMsg{
		Topic: name, Payload: []byte("forged"), QoS: 2, Retain: true}); err != nil {
		t.Fatal(err)
	}
	c.send(&packet.Publish{Topic: []byte("benign/x"), Payload: []byte("x"),
		QoS: packet.QoS2, PacketID: 1})
	if ack := c.expect(packet.PUBREC).(*packet.Ack); ack.Code != reason.NotAuthorized {
		t.Fatalf("拒绝原因 = %s", ack.Code)
	}
	assertNoForgedPresence(t, r, tap, name)
}

// 来源约束盖的是 $aws/events 整个命名空间，不是 presence 一族（OBS-175）。
//
// 按 presence 前缀收口的话，OBS-169 的订阅事件与 OBS-171 的 connect_failed
// 实现时只要不碰这里就立刻可伪造，而 presence 那几条用例照样全绿。
func TestPlatformTopicCoversEventsNamespace(t *testing.T) {
	for _, name := range []string{
		"$aws/events",
		"$aws/events/",
		"$aws/events/presence/connected/victim",
		"$aws/events/presence/disconnected/victim",
		"$aws/events/presence/connect_failed/victim",
		"$aws/events/subscriptions/subscribed/victim",
		"$aws/events/subscriptions/unsubscribed/victim",
	} {
		if !platformTopic(name) {
			t.Errorf("%q 不在来源约束内", name)
		}
	}
	// 设备真正要发的保留主题在另一个命名空间里，拦了它等于拦掉影子。
	for _, name := range []string{
		"$aws/things/dev-1/shadow/update",
		"$aws/things/dev-1/jobs/get",
		"$aws/eventsfoo/x",
		"$aws/event/x",
		"aws/events/presence/connected/victim",
		"sensors/temp",
	} {
		if platformTopic(name) {
			t.Errorf("%q 被误拦", name)
		}
	}
}

// 三条入口都要留下按入口分的计数（OBS-176）。
//
// broker 没有 logger，兼容面与控制台那两条路上也没有设备主体可以放进授权
// 事件，于是 /metrics 是这道控制在那两条路上唯一的观测面：少一栏，「有人在
// 试」就只能靠对方自己说。
func TestPlatformDenyCountsByVia(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	name := "$aws/events/presence/disconnected/victim"

	c := r.dial(ConnInfo{})
	c.connect("attacker", true)
	c.send(&packet.Publish{Topic: []byte(name), Payload: []byte("forged"), QoS: packet.QoS1, PacketID: 1})
	if ack := c.expect(packet.PUBACK).(*packet.Ack); ack.Code != reason.NotAuthorized {
		t.Fatalf("拒绝原因 = %s", ack.Code)
	}
	if err := r.b.PublishData(context.Background(), name, []byte("forged"), 1, false); !errors.Is(err, ErrPlatformTopic) {
		t.Fatalf("PublishData = %v", err)
	}
	if err := r.b.PublishConsole(context.Background(), ConsolePublish{Topic: name,
		Payload: []byte("forged"), QoS: 1}); !errors.Is(err, ErrPlatformTopic) {
		t.Fatalf("PublishConsole = %v", err)
	}

	want := map[string]uint64{"mqtt": 1, "data": 1, "console": 1}
	got := map[string]uint64{}
	for _, d := range r.b.Stats().PlatformDenied {
		got[d.Via] = d.Count
	}
	for via, n := range want {
		if got[via] != n {
			t.Errorf("via=%s 计数 = %d，期望 %d（全部：%v）", via, got[via], n, got)
		}
	}
}
