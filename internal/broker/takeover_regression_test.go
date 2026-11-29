package broker

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/quota"
)

// parkOnRelease 在某一次 Release 上停住，用来把 persist 的非持久分支
// 撑开成一个确定的窗口。
type parkOnRelease struct {
	quota.Limiter
	id      quota.ID
	subject string
	entered chan struct{}
	release chan struct{}
	// 只停**第一次**。同一个 Release(OutboundInflight, clientID, n) 也会被
	// 新连接的 adoptLive 调到（clean start 要还掉被丢弃那份的额度），一律
	// 停就把新连接的 CONNECT 一起锁住了。
	parked   atomic.Bool
	released sync.Once
}

func (l *parkOnRelease) Release(id quota.ID, subject string, n int) {
	if id == l.id && subject == l.subject && n > 0 && l.parked.CompareAndSwap(false, true) {
		close(l.entered)
		// 带上超时：用例失败时主协程直接退出，而停在这里的协程还占着连接，
		// 装置收尾会等它——那样失败会表现成整个包超时而不是一条断言。
		select {
		case <-l.release:
		case <-time.After(10 * time.Second):
		}
	}
	l.Limiter.Release(id, subject, n)
}

func (l *parkOnRelease) resume() { l.released.Do(func() { close(l.release) }) }

// 接管窗口上的三条回归（MQTT-148 至 MQTT-150、TST-248）。
//
// 旧连接清理会不会删掉新会话的订阅（MQTT-148）
//
// 判据要对「谁先阻塞」不敏感，因为修好前后恰好是反过来的：修好之前那次
// 清理在索引锁外，新连接照常接管、订阅，然后被清理删掉；修好之后清理在
// 索引读锁内，于是新连接的 register 要等它。所以新连接的 CONNECT 放在
// 协程里，主协程只限时等它「订阅完了」这个信号——等到（旧实现）或等不到
// （新实现）都继续往下走，而最终那句断言两边都必须成立。
func TestTakeoverKeepsNewSubscription(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	lim := &parkOnRelease{Limiter: r.b.opt.Limiter, id: quota.OutboundInflight,
		subject: "race", entered: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(lim.resume)
	r.b.opt.Limiter = lim

	old := r.dial(ConnInfo{})
	old.connect("race", true) // 非持久：断开时走 RemoveClient 那一支
	old.subscribe("race/x", packet.QoS1)
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	pub.send(&packet.Publish{Topic: []byte("race/x"), Payload: []byte("x"),
		QoS: packet.QoS1, PacketID: 1})
	old.expect(packet.PUBLISH) // 刻意不确认：留下一条在途，使 persist 走到 Release
	pub.expect(packet.PUBACK)

	_ = old.nc.Close()
	<-lim.entered // persist 已过身份判定，清理尚未执行

	r.clk.advance(2 * time.Second)
	next := r.dial(ConnInfo{})
	subscribed := make(chan struct{})
	go func() {
		defer close(subscribed)
		next.connect("race", true)
		next.subscribe("race/x", packet.QoS1)
	}()
	select {
	case <-subscribed:
		// 旧实现走这一支：接管与订阅都在清理之前完成了。
	case <-time.After(200 * time.Millisecond):
		// 新实现走这一支：register 正等着那把索引写锁。
	}

	lim.resume()
	<-subscribed
	// 等旧连接彻底清理完（pub 与 next 两条还在）。
	r.waitConns(2)
	if !r.rt.Has("race", "race/x") {
		t.Fatal("旧连接的清理把新会话的订阅删掉了")
	}
	if n := r.rt.Stats().Subscriptions; n != 1 {
		t.Fatalf("路由订阅数 = %d，期望 1", n)
	}
}

// 离线持久会话被 clean start 清掉之后，入站额度有没有归还（MQTT-149）
func TestCleanStartReleasesOfflineInboundQuota(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.InboundInflight: 1})
	c := r.dial(ConnInfo{})
	c.connect("q2", false) // 持久
	c.send(&packet.Publish{Topic: []byte("q2/x"), Payload: []byte("x"),
		QoS: packet.QoS2, PacketID: 1})
	c.expect(packet.PUBREC) // 不发 PUBREL：记录与额度都留着
	_ = c.nc.Close()
	r.waitClientGone("q2")
	if n := r.lim.Current(quota.InboundInflight, "q2"); n != 1 {
		t.Fatalf("持久会话断开后额度 = %d，期望 1", n)
	}

	r.clk.advance(2 * time.Second)
	again := r.dial(ConnInfo{})
	if ack := again.connect("q2", true); ack.SessionPresent {
		t.Fatal("clean start 不应恢复会话")
	}
	if n := r.lim.Current(quota.InboundInflight, "q2"); n != 0 {
		t.Errorf("clean start 清了记录却没还额度，当前 = %d", n)
	}
	again.send(&packet.Publish{Topic: []byte("q2/x"), Payload: []byte("y"),
		QoS: packet.QoS2, PacketID: 1})
	if rc := again.expect(packet.PUBREC).(*packet.Ack).Code; rc == reason.QuotaExceeded {
		t.Fatal("新会话第一条 QoS 2 就被旧会话遗留的额度挡住")
	}
}

// 被入站额度拒绝的 QoS 2 发布会不会已经改了 retained（MQTT-150）
func TestRejectedPublishDoesNotSetRetained(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.InboundInflight: 1})
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	// 第一条占满额度（不发 PUBREL），不带 retain。
	pub.send(&packet.Publish{Topic: []byte("q2/r"), Payload: []byte("first"),
		QoS: packet.QoS2, PacketID: 1})
	pub.expect(packet.PUBREC)
	// 第二条带 retain，必被额度拒绝。
	pub.send(&packet.Publish{Topic: []byte("q2/r"), Payload: []byte("rejected"),
		QoS: packet.QoS2, PacketID: 2, Retain: true})
	if rc := pub.expect(packet.PUBREC).(*packet.Ack).Code; rc != reason.QuotaExceeded {
		t.Fatalf("第二条应被额度拒绝，得到 %v", rc)
	}
	if m, ok := r.b.opt.Router.Retained().Get([]byte("q2/r")); ok {
		t.Errorf("被拒绝的发布写进了 retained: %q", m.Payload)
	}
	sub := r.dial(ConnInfo{})
	sub.connect("sub", true)
	sub.subscribe("q2/r", packet.QoS0)
	sub.expectNothing(150 * time.Millisecond)
}

// 同类对照：出站在途额度在同一条路径上。它一直是好的（restoreSession
// 里早就有那一行），留着这条用例是为了把「两份额度同一处归还」钉住——
// 哪天有人只改一侧，这里会和上面那条一起说话。
func TestCleanStartReleasesOfflineOutboundQuota(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.OutboundInflight: 1})
	sub := r.dial(ConnInfo{})
	sub.connect("q1", false) // 持久
	sub.subscribe("q1/x", packet.QoS1)
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	pub.send(&packet.Publish{Topic: []byte("q1/x"), Payload: []byte("x"),
		QoS: packet.QoS1, PacketID: 1})
	pub.expect(packet.PUBACK)
	sub.expect(packet.PUBLISH) // 不确认：在途记录与额度都留着
	_ = sub.nc.Close()
	r.waitClientGone("q1")
	if n := r.lim.Current(quota.OutboundInflight, "q1"); n != 1 {
		t.Fatalf("持久会话断开后出站额度 = %d，期望 1", n)
	}

	r.clk.advance(2 * time.Second)
	again := r.dial(ConnInfo{})
	if ack := again.connect("q1", true); ack.SessionPresent {
		t.Fatal("clean start 不应恢复会话")
	}
	if n := r.lim.Current(quota.OutboundInflight, "q1"); n != 0 {
		t.Errorf("clean start 清了记录却没还出站额度，当前 = %d", n)
	}
}
