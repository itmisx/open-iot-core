package broker

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/router"
	"github.com/itmisx/open-iot-core/internal/session"
)

func TestBudgetRejectionPreservesLatestCheckpoint(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	r.b.queueBudget = session.NewQueueBudget(1)
	st := &session.State{ClientID: "review-budget", Epoch: 1, ProtoVer: 5, ExpiryInterval: 3600,
		PendingQueued: []session.QueuedMsg{{Topic: "t", Payload: []byte("first"), QoS: 1}}}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		r.owners.Claim(context.Background(), "seed", r.b.opt.Node)
	}
	gate := &parkRemoteLoad{Store: r.sessFault, entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	t.Cleanup(release)
	r.b.opt.Sessions = gate
	sub := r.dial(ConnInfo{})
	sub.send(&packet.Connect{Version: packet.V5, ClientID: []byte(st.ClientID), Props: durableResumeProps()})
	<-gate.entered
	st.PendingQueued = append(st.PendingQueued, session.QueuedMsg{Topic: "t", Payload: []byte("accepted-after-load"), QoS: 1})
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	release()
	ack := sub.expect(packet.CONNACK).(*packet.Connack)
	if !ack.Code.IsError() {
		t.Fatal("expected budget rejection")
	}
	r.waitClientGone(st.ClientID)
	saved, _, err := r.sess.Load(context.Background(), st.ClientID)
	if err != nil || len(saved.PendingQueued) != 2 {
		t.Fatalf("budget rejection overwrote latest checkpoint: pending=%d epoch=%v err=%v", len(saved.PendingQueued), saved.Epoch, err)
	}
}

type parkLateAppend struct {
	session.Store
	entered, release chan struct{}
	once             sync.Once
}

func (s *parkLateAppend) AppendQueuedBounded(id string, m session.QueuedMsg, limit int, epoch cluster.Epoch) error {
	s.once.Do(func() { close(s.entered); <-s.release })
	return s.Store.AppendQueuedBounded(id, m, limit, epoch)
}
func TestOfflineAppendAcrossRecovery(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.QueuedPerSession: 1, quota.OutboundInflight: 1})
	gate := &parkLateAppend{Store: r.sessFault, entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	t.Cleanup(release)
	r.b.opt.Sessions = gate
	sub := r.dial(ConnInfo{})
	sub.connect("review-late", false)
	sub.subscribe("review/t", packet.QoS1)
	sub.send(&packet.Disconnect{})
	r.waitClientGone("review-late")
	result := make(chan bool, 1)
	go func() {
		result <- r.b.deliverTo(router.SubRef{ClientID: "review-late", QoS: 1},
			&router.Message{Topic: "review/t", QoS: 1, Payload: []byte("late")})
	}()
	<-gate.entered
	r.clk.advance(2 * time.Second)
	resumed := r.dial(ConnInfo{})
	resumed.connect("review-late", false)
	syncConn(resumed)
	release()
	// 迟到的追加带着旧 epoch，存储必须拒绝它；broker 随后按新的一代重判并重新
	// 入队，设备不靠重发就要收到，而且只收到一次（CLU-327）。
	if queued := <-result; !queued {
		t.Fatal("恢复期间迟到的消息被丢掉了")
	}
	late := recvPublish(resumed)
	if string(late.Payload) != "late" {
		t.Fatalf("late append was not delivered: %q", late.Payload)
	}
	resumed.send(&packet.Ack{Kind: packet.PUBACK, PacketID: late.PacketID})
	syncConn(resumed) // 读到的下一个报文必须是 PINGRESP：没有第二份。
	saved, _, _ := r.sess.Load(context.Background(), "review-late")
	if len(saved.Queued)+len(saved.PendingQueued)+len(saved.Inflight) != 0 {
		t.Fatalf("late append did not drain: %+v", saved)
	}
}

func TestRetryMustWaitForQoS2Checkpoint(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	sub.connect("review-qos2", false)
	sub.subscribe("review/q2", packet.QoS2)
	pub := r.dial(ConnInfo{})
	pub.connect("review-qos2-pub", true)
	pub.publish("review/q2", "once", packet.QoS2, false)
	msg := recvPublish(sub)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	var parked sync.Once
	r.sessFault.armSaveHook(func(id string) {
		if id == "review-qos2" {
			parked.Do(func() { close(entered); <-release })
		}
	})
	sub.send(&packet.Ack{Kind: packet.PUBREC, PacketID: msg.PacketID})
	<-entered
	fired := make(chan struct{})
	go func() { r.advance(2 * time.Second); close(fired) }()
	sub.expectNothing(30 * time.Millisecond)
	once.Do(func() { close(release) })
	<-fired
	sub.expect(packet.PUBREL)
	saved, _, err := r.sess.Load(context.Background(), "review-qos2")
	if err != nil {
		t.Fatal(err)
	}
	if len(saved.Inflight) != 1 || saved.Inflight[0].State != session.AwaitPubcomp {
		t.Fatalf("PUBREL sent by retry before phase committed: %+v", saved.Inflight)
	}
}

func TestOnlineQueueIncludesConcurrentOfflineBacklog(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.QueuedPerSession: 1, quota.OutboundInflight: 1})
	sub := r.dial(ConnInfo{})
	sub.connect("combined-bound", false)
	syncConn(sub)
	c := r.b.lookup("combined-bound")
	ref := router.SubRef{ClientID: "combined-bound", QoS: 1}
	if err := c.deliver(&router.Message{Topic: "t", QoS: 1, Payload: []byte("inflight")}, ref, nil); err != nil {
		t.Fatal(err)
	}
	recvPublish(sub)
	// A delayed offline publisher has committed, but its wakeup has not run yet.
	if err := r.sess.AppendQueuedBounded("combined-bound", session.QueuedMsg{Topic: "t", QoS: 1, Payload: []byte("offline")}, 1, c.epoch); err != nil {
		t.Fatal(err)
	}
	if err := c.deliver(&router.Message{Topic: "t", QoS: 1, Payload: []byte("rejected")}, ref, nil); !errors.Is(err, session.ErrQueuedFull) {
		t.Fatalf("online admission: %v", err)
	}
	if len(c.rt.QueuedSnapshot()) != 0 {
		t.Fatal("rejected online append remained in runtime")
	}
	sub.send(&packet.Disconnect{})
	r.waitClientGone("combined-bound")
	saved, _, _ := r.sess.Load(context.Background(), "combined-bound")
	if len(saved.PendingQueued) != 0 || len(saved.Queued) != 1 {
		t.Fatalf("cleanup persisted rejected append: %+v", saved)
	}
}

// Pause after the offline decision but before reading the checkpoint. The read
// can then see the recovered epoch, so epoch fencing alone cannot wake delivery.
type parkLateLoad struct {
	session.Store
	armed            atomic.Bool
	entered, release chan struct{}
}

func (s *parkLateLoad) Load(ctx context.Context, id string) (*session.State, bool, error) {
	if s.armed.CompareAndSwap(true, false) {
		close(s.entered)
		<-s.release
	}
	return s.Store.Load(ctx, id)
}
func TestLateCurrentEpochAppendWakesOnlineConnection(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	gate := &parkLateLoad{Store: r.sessFault, entered: make(chan struct{}), release: make(chan struct{})}
	r.b.opt.Sessions = gate
	var once sync.Once
	release := func() { once.Do(func() { close(gate.release) }) }
	t.Cleanup(release)
	sub := r.dial(ConnInfo{})
	sub.connect("wake-current", false)
	sub.send(&packet.Disconnect{})
	r.waitClientGone("wake-current")
	gate.armed.Store(true)
	result := make(chan bool, 1)
	go func() {
		result <- r.b.deliverTo(router.SubRef{ClientID: "wake-current", QoS: 1},
			&router.Message{Topic: "t", QoS: 1, Payload: []byte("wake")})
	}()
	<-gate.entered
	r.clk.advance(2 * time.Second)
	next := r.dial(ConnInfo{})
	next.connect("wake-current", false)
	syncConn(next)
	release()
	if queued := <-result; !queued {
		t.Fatal("当前 epoch 的离线追加本该成功")
	}
	msg := recvPublish(next)
	if string(msg.Payload) != "wake" {
		t.Fatalf("wrong wakeup message: %q", msg.Payload)
	}
	next.send(&packet.Ack{Kind: packet.PUBACK, PacketID: msg.PacketID})
	syncConn(next)
	got, _, _ := r.sess.Load(context.Background(), "wake-current")
	if len(got.Queued)+len(got.PendingQueued)+len(got.Inflight) != 0 {
		t.Fatalf("wakeup did not drain: %+v", got)
	}
}

func TestOfflineAdmissionForRemoteOwner(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	st := &session.State{ClientID: "remote-owner", Owner: "another-node", Epoch: 1, ExpiryInterval: 3600, DisconnectUnixMs: r.clk.now()}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	ref := router.SubRef{ClientID: st.ClientID, QoS: 1}
	msg := &router.Message{Topic: "t", QoS: 1, Payload: []byte("offline")}
	// 会话归属别的节点但**已断开**：入队是安全的，围栏保护并发的恢复
	// （恢复会在领取队列之前先推高 epoch）。
	if !r.b.enqueueOffline(ref, msg, nil) {
		t.Fatal("归属远端但已断开的会话本该可以入队")
	}
	st.Epoch = 2
	st.DisconnectUnixMs = 0
	st.Queued = nil
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	// 会话此刻在别的节点上**在线**：本节点这条路由已经过时，不得往上追加。
	//
	// 这是稳态而不是故障——持久会话离线期间订阅刻意留在本地路由表里，而
	// 设备换节点之后本节点没有任何位置会去摘掉它。所以判据只是「这一份
	// 不是我投的」：回错误会让每条匹配的 QoS 1 都断开发布设备（曾有一版
	// 如此，见 conn.finishPublish 的说明）。
	if r.b.enqueueOffline(ref, msg, nil) {
		t.Fatal("过时的本地路由不该往已在别处上线的会话追加")
	}
}

// parkAuth 在认证已经放行、尚未返回时停住，等同于 CONNECT 停在后面的等待里。
type parkAuth struct {
	Authenticator
	entered, release chan struct{}
}

func (a *parkAuth) Authenticate(v *meta.View, info ConnInfo, id string, user, pass []byte) (Principal, reason.Code) {
	p, rc := a.Authenticator.Authenticate(v, info, id, user, pass)
	close(a.entered)
	<-a.release
	return p, rc
}

// 等所有权期间证书被吊销：吊销只踢已登记的连接，此刻还没有登记，
// 所以建连自己必须再核对一次，否则设备会凭已吊销的证书一直在线（CLU-329）。
func TestRevocationWhileWaitingForOwnership(t *testing.T) {
	park := &parkAuth{Authenticator: CertAuthenticator{},
		entered: make(chan struct{}), release: make(chan struct{})}
	r := newRig(t, park, nil)
	ps := r.addPolicy(policyFull)
	fp := meta.CertFingerprint{3, 2, 9}
	r.addCert(fp, "thing-a", ps, meta.CertActive)
	var once sync.Once
	release := func() { once.Do(func() { close(park.release) }) }
	t.Cleanup(release)

	c := r.dial(ConnInfo{HasCert: true, CertFP: fp})
	c.send(&packet.Connect{Version: packet.V5, ClientID: []byte("client-x"), Props: durableResumeProps()})
	<-park.entered
	r.revoke(fp, "thing-a", ps, "test")
	release()
	// 吊销通知是异步的：它若恰好在登记之后、核对之前踢到这条连接，套接字
	// 直接关闭，设备看不到 CONNACK。两种结果都对，放行或先发 DISCONNECT 不对。
	if p, err := c.recv(); err == nil {
		if ack, ok := p.(*packet.Connack); !ok || ack.Code != reason.NotAuthorized {
			t.Fatalf("证书已吊销，收到 %+v", p)
		}
	}
	r.waitClientGone("client-x")
}

// CONNACK 必须是服务端发出的第一个报文（MQTT-167）。连接登记之后、CONNACK
// 之前就可能被踢出或接管，这时不得先发 DISCONNECT。
func TestEvictBeforeConnackSendsNoDisconnect(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	// 这个回调恰好跑在登记之后、CONNACK 之前。
	r.b.opt.OnTakeover = func(id string) {
		r.b.lookup(id).evict(reason.SessionTakenOver, cluster.EvictTakenOver)
	}
	c := r.dial(ConnInfo{})
	c.send(&packet.Connect{Version: packet.V5, ClientID: []byte("client-x"), CleanStart: true})
	if p, err := c.recv(); err == nil {
		t.Fatalf("CONNACK 之前收到 %s", p.Type())
	}
	r.waitClientGone("client-x")
}

// evictOnWrite 在第一次写出完成、Write 尚未返回时执行 evict。
type evictOnWrite struct {
	net.Conn
	once  sync.Once
	evict func()
}

func (w *evictOnWrite) Write(p []byte) (int, error) {
	n, err := w.Conn.Write(p)
	w.once.Do(w.evict)
	return n, err
}

// 设备已经看得到 CONNACK，而本连接还没记下「已应答」时被踢出：DISCONNECT
// 仍须带着原因码发出，不能被当成 CONNACK 之前的踢出而省掉（MQTT-167）。
func TestEvictWhileWritingConnackKeepsReason(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	r.b.opt.OnTakeover = func(id string) {
		// 跑在连接自己的读协程上，此后第一次写出就是 CONNACK。
		c := r.b.lookup(id)
		c.nc = &evictOnWrite{Conn: c.nc, evict: func() {
			c.evict(reason.SessionTakenOver, cluster.EvictTakenOver)
		}}
	}
	c := r.dial(ConnInfo{})
	c.send(&packet.Connect{Version: packet.V5, ClientID: []byte("client-x"), CleanStart: true})
	if ack := c.expect(packet.CONNACK).(*packet.Connack); ack.Code != reason.Success {
		t.Fatalf("CONNACK = %s", ack.Code)
	}
	if d := c.expect(packet.DISCONNECT).(*packet.Disconnect); d.Code != reason.SessionTakenOver {
		t.Fatalf("断开原因码 = %s", d.Code)
	}
	r.waitClientGone("client-x")
}
