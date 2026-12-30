package broker

import (
	"context"
	"testing"
	"time"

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
