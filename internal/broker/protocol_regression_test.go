package broker

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/session"
)

func TestInboundQoS2DuplicateIsNotDelivered(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	sub.connect("sub", true)
	sub.subscribe("review/x", packet.QoS0)
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	p := &packet.Publish{Topic: []byte("review/x"), Payload: []byte("x"), QoS: packet.QoS2, PacketID: 7}
	pub.send(p)
	pub.expect(packet.PUBREC)
	sub.expectPublish()
	p.Dup = true
	pub.send(p)
	pub.expect(packet.PUBREC)
	sub.expectNothing(100 * time.Millisecond)
}

func TestReceiveMaximumLimitsUnackedMessages(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	cp := &packet.Connect{Version: sub.ver, ClientID: []byte("sub"), CleanStart: true}
	cp.Props.ReceiveMaximum = 1
	cp.Props.Set(packet.PropReceiveMaximum)
	sub.send(cp)
	sub.expect(packet.CONNACK)
	sub.subscribe("review/x", packet.QoS1)
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	pub.publish("review/x", "1", packet.QoS1, false)
	sub.expect(packet.PUBLISH)
	pub.publish("review/x", "2", packet.QoS1, false)
	sub.expectNothing(100 * time.Millisecond)
}

func TestRetainHandlingOneSkipsExistingSubscription(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	pub.publish("review/x", "x", packet.QoS1, true)
	sub := r.dial(ConnInfo{})
	sub.connect("sub", true)
	sub.subscribe("review/x", packet.QoS0)
	sub.expectPublish()
	sub.send(&packet.Subscribe{PacketID: 9, Filters: []packet.Subscription{{Filter: []byte("review/x"), QoS: packet.QoS0, RetainHandling: 1}}})
	sub.expect(packet.SUBACK)
	sub.expectNothing(100 * time.Millisecond)
}

func TestDuplicateFiltersInOneSubscribeDoNotLeakQuota(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	sub.connect("sub", true)
	sub.send(&packet.Subscribe{PacketID: 9, Filters: []packet.Subscription{{Filter: []byte("review/x")}, {Filter: []byte("review/x")}}})
	sub.expect(packet.SUBACK)
	if n := r.lim.Current(quota.Subscriptions, ""); n != 1 {
		t.Fatalf("one route consumes %d global subscription slots", n)
	}
}

// 断开后恢复仍需去重，PUBREL 完成后才允许复用标识。
func TestInboundQoS2ResumesAndReleasesID(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	sub.connect("sub", true)
	sub.subscribe("q2/x", packet.QoS0)
	pub := r.dial(ConnInfo{})
	pub.connect("pub", false)
	p := &packet.Publish{Topic: []byte("q2/x"), Payload: []byte("once"), QoS: packet.QoS2, PacketID: 7}
	pub.send(p)
	pub.expect(packet.PUBREC)
	sub.expectPublish()
	saved, ok, err := r.sess.Load(context.Background(), "pub")
	if err != nil || !ok || len(saved.InboundUnacked) != 1 {
		t.Fatalf("去重状态未持久化: %+v %v", saved, err)
	}
	_ = pub.nc.Close()
	r.waitClientGone("pub")
	r.clk.advance(2 * time.Second)
	pub = r.dial(ConnInfo{})
	if !pub.connect("pub", false).SessionPresent {
		t.Fatal("未恢复会话")
	}
	p.Dup = true
	pub.send(p)
	pub.expect(packet.PUBREC)
	sub.expectNothing(100 * time.Millisecond)
	pub.send(&packet.Ack{Kind: packet.PUBREL, PacketID: 7})
	pub.expect(packet.PUBCOMP)
	saved, _, _ = r.sess.Load(context.Background(), "pub")
	if len(saved.InboundUnacked) != 0 {
		t.Fatal("PUBCOMP 前未清除持久去重状态")
	}
	p.Dup = false
	pub.send(p)
	pub.expect(packet.PUBREC)
	sub.expectPublish()
}

func TestReceiveMaximumReleasesWindow(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	cp := &packet.Connect{Version: sub.ver, ClientID: []byte("sub"), CleanStart: true}
	cp.Props.ReceiveMaximum = 1
	cp.Props.Set(packet.PropReceiveMaximum)
	sub.send(cp)
	sub.expect(packet.CONNACK)
	sub.subscribe("window/x", packet.QoS1)
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	pub.publish("window/x", "1", packet.QoS1, false)
	first := recvPublish(sub)
	pub.publish("window/x", "2", packet.QoS1, false)
	sub.expectNothing(100 * time.Millisecond)
	sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: first.PacketID})
	if p := sub.expectPublish(); string(p.Payload) != "2" {
		t.Fatalf("队列未推进: %q", p.Payload)
	}
}

func TestReceiveMaximumShrinksOnResume(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	sub.connect("sub", false)
	sub.subscribe("window/x", packet.QoS1)
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	pub.publish("window/x", "1", packet.QoS1, false)
	recvPublish(sub)
	pub.publish("window/x", "2", packet.QoS1, false)
	recvPublish(sub)
	_ = sub.nc.Close()
	r.waitClientGone("sub")
	r.clk.advance(2 * time.Second)
	sub = r.dial(ConnInfo{})
	cp := &packet.Connect{Version: sub.ver, ClientID: []byte("sub")}
	cp.Props.SessionExpiry = 3600
	cp.Props.Set(packet.PropSessionExpiry)
	cp.Props.ReceiveMaximum = 1
	cp.Props.Set(packet.PropReceiveMaximum)
	sub.send(cp)
	if !sub.expect(packet.CONNACK).(*packet.Connack).SessionPresent {
		t.Fatal("未恢复会话")
	}
	first := recvPublish(sub)
	if !first.Dup {
		t.Fatal("重投缺少 DUP")
	}
	sub.expectNothing(100 * time.Millisecond)
	sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: first.PacketID})
	second := sub.expectPublish()
	if string(second.Payload) != "2" || !second.Dup {
		t.Fatalf("未保留窗口之外的在途消息: %+v", second)
	}
}

func TestMaximumPacketSizeDropsOversizedPublish(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	cp := &packet.Connect{Version: sub.ver, ClientID: []byte("sub"), CleanStart: true}
	cp.Props.MaximumPacketSize = 128
	cp.Props.Set(packet.PropMaximumPacketSize)
	sub.send(cp)
	sub.expect(packet.CONNACK)
	sub.subscribe("size/x", packet.QoS1)
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	pub.publish("size/x", strings.Repeat("x", 256), packet.QoS1, false)
	sub.expectNothing(100 * time.Millisecond)
	assertInflight(t, r, "sub", 0)
	pub.publish("size/x", "small", packet.QoS1, false)
	if p := sub.expectPublish(); string(p.Payload) != "small" {
		t.Fatalf("错误消息: %q", p.Payload)
	}
}

// 使用与 mesh 相同的 gob 编码往返，检查过期信息确实跨过传输边界。
type expiryTestTransport struct {
	cluster.Transport
	target *Broker
	delay  func()
}

func (m *expiryTestTransport) Forward(_ context.Context, _ []cluster.NodeID, batch []cluster.Frame) error {
	var wire bytes.Buffer
	if err := gob.NewEncoder(&wire).Encode(batch); err != nil {
		return err
	}
	var received []cluster.Frame
	if err := gob.NewDecoder(&wire).Decode(&received); err != nil {
		return err
	}
	if m.delay != nil {
		m.delay()
	}
	m.target.DeliverRemote("source", received)
	return nil
}

func TestMeshExpirySurvivesOfflineQueue(t *testing.T) {
	source := newPolicyRig(t, policyFull, nil)
	target := newPolicyRig(t, policyFull, nil)
	source.b.opt.Mesh = &expiryTestTransport{target: target.b}
	source.rt.Interest().Advertise("remote", []string{"expiry/#"})
	sub := target.dial(ConnInfo{})
	sub.connect("sub", false)
	sub.subscribe("expiry/x", packet.QoS1)
	_ = sub.nc.Close()
	target.waitClientGone("sub")
	pub := source.dial(ConnInfo{})
	pub.connect("pub", true)
	p := &packet.Publish{Topic: []byte("expiry/x"), Payload: []byte("stale"), QoS: packet.QoS1, PacketID: 1}
	p.Props.MessageExpiry = 1
	p.Props.Set(packet.PropMessageExpiry)
	pub.send(p)
	pub.expect(packet.PUBACK)
	st, _, err := target.sess.Load(context.Background(), "sub")
	if err != nil || len(st.Queued) != 1 || st.Queued[0].ExpiryUnixMs != source.clk.now()+1000 {
		t.Fatalf("mesh 过期信息丢失: %+v %v", st, err)
	}
	target.clk.advance(2 * time.Second)
	sub = target.dial(ConnInfo{})
	sub.connect("sub", false)
	sub.expectNothing(100 * time.Millisecond)
}

func TestMeshDropsExpiredBeforeOnlineDelivery(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprint(shared), func(t *testing.T) {
			source := newPolicyRig(t, policyFull, nil)
			target := newPolicyRig(t, policyFull, nil)
			source.b.opt.Mesh = &expiryTestTransport{target: target.b, delay: func() { target.clk.advance(2 * time.Second) }}
			sub := target.dial(ConnInfo{})
			sub.connect("sub", true)
			filter := "expiry/#"
			if shared {
				filter = "$share/g/expiry/#"
				source.rt.AdvertiseSharedRemote("remote", []cluster.ShareCount{{Share: "g", Filter: "expiry/#", Online: 1}})
			} else {
				source.rt.Interest().Advertise("remote", []string{filter})
			}
			sub.subscribe(filter, packet.QoS1)
			pub := source.dial(ConnInfo{})
			pub.connect("pub", true)
			p := &packet.Publish{Topic: []byte("expiry/x"), Payload: []byte("stale"), QoS: packet.QoS1, PacketID: 1}
			p.Props.MessageExpiry = 1
			p.Props.Set(packet.PropMessageExpiry)
			pub.send(p)
			pub.expect(packet.PUBACK)
			sub.expectNothing(100 * time.Millisecond)
		})
	}
}

func TestMaximumPacketSizeDoesNotStallQueuedMessages(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	cp := &packet.Connect{Version: sub.ver, ClientID: []byte("sub"), CleanStart: true}
	cp.Props.ReceiveMaximum = 1
	cp.Props.Set(packet.PropReceiveMaximum)
	cp.Props.MaximumPacketSize = 128
	cp.Props.Set(packet.PropMaximumPacketSize)
	sub.send(cp)
	sub.expect(packet.CONNACK)
	sub.subscribe("size/x", packet.QoS1)
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	pub.publish("size/x", "first", packet.QoS1, false)
	first := recvPublish(sub)
	pub.publish("size/x", strings.Repeat("x", 256), packet.QoS1, false)
	pub.publish("size/x", "last", packet.QoS1, false)
	sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: first.PacketID})
	if p := sub.expectPublish(); string(p.Payload) != "last" {
		t.Fatalf("队列未越过大报文: %q", p.Payload)
	}
}

func TestInboundQoS2PersistenceFailureDoesNotAcknowledge(t *testing.T) {
	for _, pubrel := range []bool{false, true} {
		t.Run(fmt.Sprint(pubrel), func(t *testing.T) {
			r := newPolicyRig(t, policyFull, nil)
			sub := r.dial(ConnInfo{})
			sub.connect("sub", true)
			sub.subscribe("q2/x", packet.QoS0)
			pub := r.dial(ConnInfo{})
			pub.connect("pub", false)
			p := &packet.Publish{Topic: []byte("q2/x"), Payload: []byte("x"), QoS: packet.QoS2, PacketID: 7}
			if pubrel {
				pub.send(p)
				pub.expect(packet.PUBREC)
				sub.expectPublish()
			}
			r.sessFault.armWriteFailure(true)
			if pubrel {
				pub.send(&packet.Ack{Kind: packet.PUBREL, PacketID: 7})
			} else {
				pub.send(p)
			}
			if rc := pub.expectClosed(time.Second); rc != reason.ServerUnavailable {
				t.Fatalf("保存失败未拒绝确认: %v", rc)
			}
			r.waitClientGone("pub")
			r.sessFault.armWriteFailure(false)
			st, _, _ := r.sess.Load(context.Background(), "pub")
			want := 0
			if pubrel {
				want = 1
			}
			if len(st.InboundUnacked) != want {
				t.Fatalf("持久握手状态错误: %+v", st.InboundUnacked)
			}
			sub.expectNothing(100 * time.Millisecond)
		})
	}
}

// 把旧连接断开落盘停在真正写入前，使 clean start 的删除与它交错。
// Delete 返回前等待那次落盘，保证旧实现确定性留下被复活的旧会话。
type closingSaveSessions struct {
	session.Store
	entered, release, saved, deleted chan struct{}
}

func (s *closingSaveSessions) Save(ctx context.Context, st *session.State) error {
	if st.ClientID != "replace" || st.DisconnectUnixMs == 0 {
		return s.Store.Save(ctx, st)
	}
	close(s.entered)
	<-s.release
	err := s.Store.Save(ctx, st)
	close(s.saved)
	return err
}
func (s *closingSaveSessions) Delete(ctx context.Context, id string, e cluster.Epoch) error {
	err := s.Store.Delete(ctx, id, e)
	if id == "replace" {
		close(s.deleted)
		<-s.saved
	}
	return err
}
func TestCleanStartCannotResurrectClosingSession(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	s := &closingSaveSessions{Store: r.b.opt.Sessions, entered: make(chan struct{}), release: make(chan struct{}), saved: make(chan struct{}), deleted: make(chan struct{})}
	r.b.opt.Sessions = s
	old := r.dial(ConnInfo{})
	old.connect("replace", false)
	old.subscribe("replace/x", packet.QoS1)
	_ = old.nc.Close()
	<-s.entered
	r.clk.advance(2 * time.Second)
	next := r.dial(ConnInfo{})
	next.send(&packet.Connect{Version: next.ver, ClientID: []byte("replace"), CleanStart: true})
	// 修复后接管等待旧写入完成，Delete 尚不会进入。旧实现则先删记录。
	select {
	case <-s.deleted:
	case <-time.After(100 * time.Millisecond):
	}
	close(s.release)
	next.expect(packet.CONNACK)
	r.waitConns(1)
	if st, ok, err := r.sess.Load(context.Background(), "replace"); err != nil || ok {
		t.Fatalf("clean start 后旧持久会话复活: %+v %v", st, err)
	}
	assertSubAccounting(t, r, 0)
}

// parkedSaveSessions 把某个 clientId 的**断开落盘**停在真正写入之前。
// 集群下那一次写是一轮共识，这里用它把那段窗口撑成确定的。
type parkedSaveSessions struct {
	session.Store
	target   string
	entered  chan struct{}
	release  chan struct{}
	announce sync.Once
	released sync.Once
}

func (s *parkedSaveSessions) Save(ctx context.Context, st *session.State) error {
	if st.ClientID == s.target && st.DisconnectUnixMs != 0 {
		s.announce.Do(func() { close(s.entered) })
		<-s.release
	}
	return s.Store.Save(ctx, st)
}

// resume 必须幂等并挂在 t.Cleanup 上：用例失败时主协程直接退出，而停在
// 这里的那个协程还占着连接，装置的收尾会等它——于是失败表现成整个包
// 超时而不是一条可读的失败消息。退回旧实现时第一次就踩到了。
func (s *parkedSaveSessions) resume() { s.released.Do(func() { close(s.release) }) }

func TestSessionWriteDoesNotHoldClientIndexLock(t *testing.T) {
	// 会话落盘不得压在客户端索引的读锁上（MQTT-142 的实现约束）。
	//
	// 判据分两半，缺一半都证明不了：前一半直接量「落盘停着的时候那把
	// 分片锁是不是空闲的」——register 要的是它的写锁，而 RWMutex 一旦
	// 有写者排队就会挡住后续读者，于是一轮共识的等待会变成 deliverTo 里
	// b.lookup 的等待，也就是这个分片上所有设备的投递一起停摆；后一半
	// 量它的直接后果：同 clientId 的**持久**重连不需要等这次落盘（它不
	// 删旧记录），CONNACK 必须在落盘仍停着时就到。
	//
	// 反过来「非持久重连必须等」由 TestCleanStartCannotResurrectClosingSession
	// 钉住——两条合起来才说清这个门什么时候等、什么时候不等。
	r := newPolicyRig(t, policyFull, nil)
	const parked = "parked"
	s := &parkedSaveSessions{Store: r.b.opt.Sessions, target: parked,
		entered: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(s.resume)
	r.b.opt.Sessions = s

	old := r.dial(ConnInfo{})
	old.connect(parked, false)
	_ = old.nc.Close()
	<-s.entered

	locked := make(chan struct{})
	go func() {
		sh := r.b.clientShard(parked)
		sh.mu.Lock()
		// 锁到手即是判据；顺手读一下被它保护的字段，别留一段空临界区。
		_ = len(sh.items)
		sh.mu.Unlock()
		close(locked)
	}()
	select {
	case <-locked:
	case <-time.After(2 * time.Second):
		t.Fatal("会话落盘持着客户端索引锁；排队的写者会连带挡住投递路径的 b.lookup")
	}

	r.clk.advance(2 * time.Second)
	again := r.dial(ConnInfo{})
	again.connect(parked, false)
	s.resume()
}

func TestDuplicateQoS2PublishIsRateLimited(t *testing.T) {
	// 去重判定必须排在限速之后。publish_rate_per_conn 取 2：首发用掉
	// 一份、第一次重发用掉第二份，第二次重发必须被拦下。
	//
	// 排在限速之前的旧实现里重发完全不计费——客户端反复重发同一个
	// QoS 2 报文就能绕开 publish_rate_per_conn、throughput_per_conn 与
	// 全局的 inbound_publish_rate 三处，每次只付一次表扫描和一个 PUBREC。
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.PublishRatePerConn: 2})
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	p := &packet.Publish{Topic: []byte("q2/x"), Payload: []byte("x"), QoS: packet.QoS2, PacketID: 9}
	for i := 0; i < 2; i++ {
		pub.send(p)
		if rc := pub.expect(packet.PUBREC).(*packet.Ack).Code; rc.IsError() {
			t.Fatalf("第 %d 次发送被拒: %v", i+1, rc)
		}
	}
	pub.send(p)
	if rc := pub.expect(packet.PUBREC).(*packet.Ack).Code; rc != reason.QuotaExceeded {
		t.Fatalf("重发未计入每连接发布速率: %v", rc)
	}
	// 带错误码的 PUBREC 让客户端丢弃消息并**释放报文标识**
	// （MQTT-4.3.3），去重记录因此必须跟着撤掉：留着会把客户端复用这个
	// 标识的下一条消息误判成重发，而它占的那份入站额度再没人归还。
	c := r.b.lookup("pub")
	if c == nil || c.rt.HasInbound(9) {
		t.Fatal("被限速拒绝之后去重记录仍在")
	}
	if n := r.lim.Current(quota.InboundInflight, "pub"); n != 0 {
		t.Fatalf("被拒之后入站额度残留 %d", n)
	}
}

func TestInboundInflightCapsUnackedQoS2(t *testing.T) {
	// 入站未确认表必须有上限（QTA-020）。此前 inbound_inflight 这一项
	// 在全仓库没有读取方，于是一个只发 PUBLISH 不发 PUBREL 的客户端能
	// 把这张表撑到无限大——而 HasInbound 是会话锁内的线性扫描，持久会话
	// 还要把整份状态连同这张表一次次提进复制日志。
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.InboundInflight: 2})
	pub := r.dial(ConnInfo{})
	pub.connect("pub", true)
	send := func(id uint16) reason.Code {
		pub.send(&packet.Publish{Topic: []byte("q2/x"), Payload: []byte("x"),
			QoS: packet.QoS2, PacketID: id})
		return pub.expect(packet.PUBREC).(*packet.Ack).Code
	}
	for _, id := range []uint16{1, 2} {
		if rc := send(id); rc.IsError() {
			t.Fatalf("标识 %d 被拒: %v", id, rc)
		}
	}
	if rc := send(3); rc != reason.QuotaExceeded {
		t.Fatalf("入站未确认表没有上限: %v", rc)
	}
	// PUBREL 腾出一份额度，第三条于是能收。
	pub.send(&packet.Ack{Kind: packet.PUBREL, PacketID: 1})
	pub.expect(packet.PUBCOMP)
	if rc := send(3); rc.IsError() {
		t.Fatalf("PUBREL 未归还入站额度: %v", rc)
	}
	// 清洁会话断开时剩下的那两份也要还：记录随连接消失，PUBREL 不会再
	// 来，不在这里归还的话同一个 clientId 重连后永久少两份额度。
	_ = pub.nc.Close()
	r.waitClientGone("pub")
	if n := r.lim.Current(quota.InboundInflight, "pub"); n != 0 {
		t.Fatalf("断开后入站额度残留 %d", n)
	}
}

func TestInboundQuotaIsNotDoubleHeldOnResume(t *testing.T) {
	// 持久会话的去重记录留在存储里继续生效，额度跟着继续占——与出站
	// 在途是同一条原则（见 conn.persist）。恢复时因此只能按**差额**补占：
	// 按条数补的话，同一节点上每重连一次就多挂一份，而 PUBREL 只还一份。
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.InboundInflight: 2})
	pub := r.dial(ConnInfo{})
	pub.connect("q2keep", false)
	pub.send(&packet.Publish{Topic: []byte("q2/x"), Payload: []byte("x"),
		QoS: packet.QoS2, PacketID: 1})
	pub.expect(packet.PUBREC)
	_ = pub.nc.Close()
	r.waitClientGone("q2keep")
	if n := r.lim.Current(quota.InboundInflight, "q2keep"); n != 1 {
		t.Fatalf("持久会话断开后入站额度 = %d，期望 1", n)
	}
	r.clk.advance(2 * time.Second)
	again := r.dial(ConnInfo{})
	if ack := again.connect("q2keep", false); !ack.SessionPresent {
		t.Fatal("会话未恢复")
	}
	if n := r.lim.Current(quota.InboundInflight, "q2keep"); n != 1 {
		t.Fatalf("恢复后入站额度 = %d，期望 1（按差额补占）", n)
	}
	again.send(&packet.Ack{Kind: packet.PUBREL, PacketID: 1})
	again.expect(packet.PUBCOMP)
	if n := r.lim.Current(quota.InboundInflight, "q2keep"); n != 0 {
		t.Fatalf("PUBREL 之后入站额度 = %d", n)
	}
}

func TestQueueDrainDoesNotEvictOnUnlimitedWindow(t *testing.T) {
	// 离线队列的补发不得把订阅者自己挤掉线。
	//
	// 两个窗口判据都可能整个失效：客户端不声明 Receive Maximum 时第一个
	// 让到 65535，`outbound_inflight` 配成 0 时第二个恒为假（基准测试正是
	// 这么跑的）。两者同时失效时，补发循环会把整条离线队列（上限 100）
	// 灌进出站队列，而队列满即按慢订阅者驱逐（MQTT-035）——于是重连的第
	// 一件事就是被踢下线，且一条都收不到。
	//
	// 同一个闸要装在两处：重连那次走 flushQueued，此后每次确认走
	// promoteQueued。两臂的分工是**默认配置**与**真正的判据**：
	//
	//   - default：32 深的出站队列，小载荷下写出池跟得上，所以这一臂量的
	//     是「现实默认配置下补发 80 条不出事」。它单独拿掉任意一道闸都
	//     还是绿的——积压到不了上限，所以它不构成判据。
	//   - tight：把出站队列压到 4 深，于是补发几条就必须停下、等确认腾
	//     位置。三样东西各自拿掉它都会红：flushQueued 里那道闸、
	//     promoteQueued 循环里那道闸、以及 queueDrainBlocked 的出站队列
	//     判据（前两者都经它）。已逐个验过。
	//
	// 只写 default 的话，这三样是不是真的接上了完全看不出来。
	//
	// 深度不取 1：那时 CONNACK 自己就占满了出站队列，而补发一条都没发出
	// 去就意味着在途表是空的——于是没有任何确认会回来把队列推下去
	// （见 queueDrainBlocked）。那是个配置本身就不自洽的角落，不是本用例
	// 要钉的行为。
	for _, arm := range []struct {
		name string
		buf  int
	}{
		{"default", 0},
		{"tight", 4},
	} {
		t.Run(arm.name, func(t *testing.T) {
			const queued = 80
			r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.OutboundInflight: 0})
			sub := r.dial(ConnInfo{})
			sub.connect("sub", false)
			sub.subscribe("drain/x", packet.QoS1)
			_ = sub.nc.Close()
			r.waitClientGone("sub")

			pub := r.dial(ConnInfo{})
			pub.connect("pub", true)
			for i := 0; i < queued; i++ {
				pub.publish("drain/x", fmt.Sprint(i), packet.QoS1, false)
			}

			if arm.buf > 0 {
				// 运行时的容量在 CONNECT 时由 NewRuntime 取走，所以改在
				// 重连之前；sendWindowFull 读的是同一个字段。
				r.b.opt.OutboundBuffer = arm.buf
			}
			if r.b.opt.OutboundBuffer >= queued {
				t.Fatalf("出站队列深 %d，用例要求小于 %d", r.b.opt.OutboundBuffer, queued)
			}

			r.clk.advance(2 * time.Second)
			sub = r.dial(ConnInfo{})
			sub.connect("sub", false)
			// 逐条读并确认，顺序必须保持：每个 PUBACK 让 promoteQueued
			// 再推一批。
			for i := 0; i < queued; i++ {
				if p := sub.expectPublish(); string(p.Payload) != fmt.Sprint(i) {
					t.Fatalf("第 %d 条收到 %q", i, p.Payload)
				}
			}
			sub.expectNothing(100 * time.Millisecond)
		})
	}
}

func TestMessageExpiryRemaining(t *testing.T) {
	// 「剩余不足 1000 毫秒归 0」是 MQTT-071 刻意定下的，不是整除的副作用
	// （普通投递那条路径上原先还带着一段 `secs == 0 时置 0` 的死代码，
	// 注释写得像是在做事）。两条投递路径共用这一个函数，所以这里钉它。
	for _, c := range []struct {
		name        string
		expiry, now int64
		wantSecs    uint32
		wantAlive   bool
	}{
		{"不过期", 0, 5000, 0, true},
		{"整秒", 9000, 5000, 4, true},
		{"向下取整", 9900, 5000, 4, true},
		{"不足一秒归零", 5500, 5000, 0, true},
		{"正好到点即死", 5000, 5000, 0, false},
		{"已过期", 4000, 5000, 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			secs, alive := messageExpiryRemaining(c.expiry, c.now)
			if secs != c.wantSecs || alive != c.wantAlive {
				t.Fatalf("得到 (%d, %v)，期望 (%d, %v)", secs, alive, c.wantSecs, c.wantAlive)
			}
		})
	}
}
