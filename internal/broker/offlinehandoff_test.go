package broker

import (
	"context"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/router"
	"github.com/itmisx/open-iot-core/internal/session"
)

func handoffState(id string) *session.State {
	return &session.State{
		ClientID: id, Epoch: 3, Owner: "gone", ExpiryInterval: 3600, DisconnectUnixMs: 1,
		Subscriptions: []session.Subscription{{Filter: "h/" + id + "/#", QoS: 1}, {Share: "g", Filter: "s/#", QoS: 1}},
	}
}

// Drain 断开设备并说明原因，但离线订阅继续收消息（CLU-312、TST-379）。
func TestDrainKeepsQueueingForOfflineClients(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	c := r.dial(ConnInfo{})
	c.connect("drained", false)
	c.subscribe("h/drained/#", packet.QoS1)

	for r.b.Drain() != 0 {
		// 断开跑在连接自己的协程上；调用方按约定重试到 0。
	}
	if rc := c.expectClosed(5 * time.Second); rc != reason.ServerShuttingDown {
		t.Fatalf("原因码 = 0x%02x，期望 0x8B", byte(rc))
	}
	if ids := r.b.OfflineClients(); len(ids) != 1 || ids[0] != "drained" {
		t.Fatalf("离线客户端 = %v", ids)
	}
	if n := r.b.route(nil, &router.Message{Topic: "h/drained/1", Payload: []byte("x"), QoS: 1}, nil); n != 1 {
		t.Fatalf("排空期间的消息没有入队: %d", n)
	}
	if done, err := r.b.OfflineHandedOff(context.Background(), "drained"); err != nil || done {
		t.Fatalf("归属未变却报告已移交: %v %v", done, err)
	}
	st, _, _ := r.sess.Load(context.Background(), "drained")
	st.Owner, st.Queued = "other", nil
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	if done, err := r.b.OfflineHandedOff(context.Background(), "drained"); err != nil || !done {
		t.Fatalf("归属已变仍报告未移交: %v %v", done, err)
	}
}

// 接管的订阅要占额度，撤回时要如数归还；设备在线时两者都不得动它的路由。
func TestAdoptOfflineBalancesQuotaAndYieldsToLiveClient(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	before := r.lim.Current(quota.Subscriptions, "")
	for range 2 { // 重复接管是就地替换，不得多占。
		if !r.b.AdoptOffline(handoffState("off")) {
			t.Fatal("离线会话没有被接管")
		}
	}
	if got := r.lim.Current(quota.Subscriptions, "") - before; got != 2 {
		t.Fatalf("占用额度 %d，期望 2", got)
	}
	r.b.DropOffline("off")
	if got := r.lim.Current(quota.Subscriptions, "") - before; got != 0 {
		t.Fatalf("撤回后仍占 %d", got)
	}
	if len(r.b.OfflineClients()) != 0 {
		t.Fatal("撤回后路由表里仍有残留")
	}

	c := r.dial(ConnInfo{})
	c.connect("live", false)
	c.subscribe("mine/#", packet.QoS1)
	if r.b.AdoptOffline(handoffState("live")) || r.rt.Has("live", "h/live/#") {
		t.Fatal("旧记录改动了在线设备的路由")
	}
	r.b.DropOffline("live")
	if !r.rt.Has("live", "mine/#") {
		t.Fatal("撤回接管删掉了在线设备的订阅")
	}
}

// 断开那一次落盘失败过的会话在记录里仍是「在线」，接管方不会去碰它；本节点必须
// 自己补记断开，否则退役会一直等下去。
func TestOfflineHandedOffRepairsStaleOnlineRecord(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	ctx := context.Background()
	st := handoffState("stale")
	st.Owner, st.DisconnectUnixMs = r.b.opt.Node, 0
	if err := r.sess.Save(ctx, st); err != nil {
		t.Fatal(err)
	}
	if done, err := r.b.OfflineHandedOff(ctx, "stale"); err != nil || done {
		t.Fatalf("归属未变却报告已移交: %v %v", done, err)
	}
	got, ok, err := r.sess.Load(ctx, "stale")
	if err != nil || !ok || got.DisconnectUnixMs == 0 {
		t.Fatalf("没有补记断开时刻: %+v %v %v", got, ok, err)
	}
}

// relayCapture 记下本节点往外发的帧。
type relayCapture struct {
	cluster.Transport
	to     []cluster.NodeID
	frames []cluster.Frame
}

func (m *relayCapture) Forward(_ context.Context, to []cluster.NodeID, batch []cluster.Frame) error {
	m.to, m.frames = append(m.to, to...), append(m.frames, batch...)
	return nil
}

func (m *relayCapture) take() []cluster.Frame {
	out := m.frames
	m.to, m.frames = nil, nil
	return out
}

// 旧接入节点一侧（CLU-327）：帧到达时设备已在别处上线，对方没有这条就必须补转；
// 对方已有的不得转，否则设备搬走之后每条消息都会重复。
func TestRelayMovedSessionOnlyWhenNewOwnerMissedIt(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	mesh := &relayCapture{}
	r.b.opt.Mesh = mesh
	st := &session.State{ClientID: "moved", Owner: "new", Epoch: 9, ExpiryInterval: 3600,
		// 两条重叠订阅：只许转一帧。
		Subscriptions: []session.Subscription{{Filter: "m/#", QoS: 1}, {Filter: "m/+", QoS: 1}}}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	r.b.AdoptOffline(st)
	r.clk.advance(time.Minute)
	send := func(mut func(*cluster.Frame)) []cluster.Frame {
		f := cluster.Frame{Version: cluster.FrameVersion, Origin: "pub", Topic: "m/1", QoS: 1,
			Payload: []byte("x"), PublishedUnixMs: r.clk.now()}
		mut(&f)
		r.b.DeliverRemote("pub", []cluster.Frame{f})
		return mesh.take()
	}
	want := func(label string, got []cluster.Frame, n int) {
		t.Helper()
		if len(got) != n {
			t.Fatalf("%s：补转 %d 帧，期望 %d", label, len(got), n)
		}
		if n == 1 && (len(got[0].Targets) != 1 || got[0].Targets[0] != "moved" || string(got[0].Payload) != "x") {
			t.Fatalf("%s：帧内容不对 %+v", label, got[0])
		}
	}
	reached := func(f *cluster.Frame) { f.SentTo = []cluster.NodeID{"node-1", "new"} }
	want("对方不在名单里", send(func(*cluster.Frame) {}), 1)
	want("名单里另有别人", send(func(f *cluster.Frame) { f.SentTo = []cluster.NodeID{"node-1", "other"} }), 1)
	want("对方收到过，但可能早于设备上线", send(reached), 1)
	want("QoS 0", send(func(f *cluster.Frame) { f.QoS = 0 }), 0)
	want("旧版本的帧", send(func(f *cluster.Frame) { f.PublishedUnixMs = 0 }), 0)
	want("补转来的帧", send(func(f *cluster.Frame) { f.Targets = []string{"moved"} }), 0)

	// 本节点自己就是发布节点时没有帧，同样要补转。
	if n := r.b.route(nil, &router.Message{Topic: "m/1", Payload: []byte("x"), QoS: 1}, nil); n != 1 {
		t.Fatalf("本地发布没有补转: %d", n)
	}
	want("本地发布", mesh.take(), 1)

	r.clk.advance(time.Minute)
	want("稳态：对方收到过", send(reached), 0)
	want("稳态：对方就是发布节点", send(func(f *cluster.Frame) { f.Origin = "new" }), 0)
	want("稳态：对方不在名单里", send(func(*cluster.Frame) {}), 1)
}

// 新接入节点一侧（CLU-327）：补转来的帧要投给设备，但自己已经投过的、设备已不再
// 订阅的不投。
func TestRelayedFrameDeliversOnceAndRespectsSubscriptions(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	first := r.dial(ConnInfo{})
	first.connect("moved", false)
	first.subscribe("m/#", packet.QoS1)
	dropConn(r, first, 0)
	published := r.clk.now()
	r.clk.advance(2 * time.Second)

	relay := func(topicName, payload string, at int64, sent ...cluster.NodeID) {
		r.b.DeliverRemote("old", []cluster.Frame{{Version: cluster.FrameVersion, Origin: "pub",
			Topic: topicName, QoS: 1, Payload: []byte(payload), PublishedUnixMs: at,
			SentTo: sent, Targets: []string{"moved"}}})
	}
	// 设备又断开了：进离线队列，重连时补发。
	relay("m/1", "while-offline", published)
	c := r.dial(ConnInfo{})
	c.connect("moved", false)
	expect := func(want string) {
		t.Helper()
		if got := string(c.expectPublish().Payload); got != want {
			t.Fatalf("收到 %q，期望 %q", got, want)
		}
	}
	expect("while-offline")
	relay("m/1", "missed", published)
	expect("missed")
	relay("m/1", "routed-before-online", published, "old", "node-1")
	expect("routed-before-online")

	r.clk.advance(time.Minute)
	relay("m/1", "already-delivered", r.clk.now(), "old", "node-1")
	relay("other/1", "not-subscribed", published)
	relay("m/1", "last", r.clk.now())
	expect("last") // 中间两条都没有投
}

// movingSessions 在第一次入队之前让会话换一代，重现「读完记录、写入之前设备重连」。
type movingSessions struct {
	session.Store
	move func()
}

func (s *movingSessions) AppendQueuedBounded(id string, m session.QueuedMsg, limit int, e cluster.Epoch) error {
	if move := s.move; move != nil {
		s.move = nil
		move()
	}
	return s.Store.AppendQueuedBounded(id, m, limit, e)
}

// 入队因 epoch 变了被拒，不等于队列满：在本节点重连的要重新入队，搬走的要补转。
func TestEnqueueRacingReconnectIsNotLost(t *testing.T) {
	for _, owner := range []cluster.NodeID{"node-1", "new"} {
		t.Run(string(owner), func(t *testing.T) {
			r := newPolicyRig(t, policyFull, nil)
			mesh := &relayCapture{}
			r.b.opt.Mesh = mesh
			ctx := context.Background()
			st := &session.State{ClientID: "racing", Owner: "node-1", Epoch: 1, ExpiryInterval: 3600, DisconnectUnixMs: 1,
				Subscriptions: []session.Subscription{{Filter: "m/#", QoS: 1}}}
			if err := r.sess.Save(ctx, st); err != nil {
				t.Fatal(err)
			}
			r.b.AdoptOffline(st)
			r.b.opt.Sessions = &movingSessions{Store: r.sessFault, move: func() {
				next := *st
				next.Epoch, next.Owner, next.DisconnectUnixMs = 2, owner, 0
				if err := r.sess.Save(ctx, &next); err != nil {
					t.Error(err)
				}
			}}
			r.b.DeliverRemote("pub", []cluster.Frame{{Version: cluster.FrameVersion, Origin: "pub",
				Topic: "m/1", QoS: 1, PublishedUnixMs: r.clk.now()}})
			saved, _, err := r.sess.Load(ctx, "racing")
			if err != nil {
				t.Fatal(err)
			}
			queued, relayed := len(saved.Queued), len(mesh.take())
			if owner == "node-1" && (queued != 1 || relayed != 0) || owner == "new" && (queued != 0 || relayed != 1) {
				t.Fatalf("入队 %d 条、补转 %d 帧", queued, relayed)
			}
		})
	}
}
