package broker

import (
	"context"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/session"
	"testing"
	"time"
)

func TestNegativePubrecCheckpointsCompletion(t *testing.T) {
	for _, tc := range []struct {
		name       string
		persistent bool
		failWrite  bool
	}{
		{"persistent", true, false},
		{"storage-failure", true, true},
		{"nonpersistent", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newPolicyRig(t, policyFull, nil)
			const clientID = "negative-pubrec"
			sub := r.dial(ConnInfo{})
			sub.connect(clientID, !tc.persistent)
			sub.subscribe("negative/x", packet.QoS2)
			pub := r.dial(ConnInfo{})
			pub.connect("negative-publisher", true)
			pub.publish("negative/x", "rejected", packet.QoS2, false)
			msg := recvPublish(sub)
			if tc.persistent {
				st, ok, err := r.sess.Load(context.Background(), clientID)
				if err != nil || !ok || len(st.Inflight) != 1 {
					t.Fatalf("missing initial checkpoint: %+v, %v", st, err)
				}
			}
			r.sessFault.armWriteFailure(tc.failWrite)
			defer r.sessFault.armWriteFailure(false)
			sub.send(&packet.Ack{Kind: packet.PUBREC, PacketID: msg.PacketID, Code: reason.NotAuthorized})
			if tc.persistent && tc.failWrite {
				// A failed checkpoint must terminate the connection with an explicit
				// storage error, not continue with divergent runtime/durable state.
				d := sub.expect(packet.DISCONNECT).(*packet.Disconnect)
				if d.Code != reason.ServerUnavailable {
					t.Fatalf("checkpoint failure reason: %v", d.Code)
				}
				r.waitClientGone(clientID)
			} else {
				// Also proves no PUBREL is sent after a negative PUBREC.
				syncConn(sub)
				if got := r.b.lookup(clientID).rt.InflightLen(); got != 0 {
					t.Fatalf("completed inflight remains in runtime: %d", got)
				}
				st, ok, err := r.sess.Load(context.Background(), clientID)
				if err != nil {
					t.Fatal(err)
				}
				if tc.persistent && (!ok || len(st.Inflight) != 0) {
					t.Fatalf("negative PUBREC not checkpointed: %+v", st)
				}
				if !tc.persistent && ok {
					t.Fatal("nonpersistent completion wrote a session")
				}
			}
			if held := r.lim.Current(quota.OutboundInflight, clientID); held != 0 {
				t.Fatalf("completed inflight retained quota: %d", held)
			}
		})
	}
}

func TestPersistentStateCheckpointedBeforeAcknowledgment(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.OutboundInflight: 1})
	sub := r.dial(ConnInfo{})
	sub.connect("durable-sub", false)
	sub.subscribe("durable/x", packet.QoS1)
	load := func() *session.State {
		t.Helper()
		st, ok, err := r.sess.Load(context.Background(), "durable-sub")
		if err != nil || !ok {
			t.Fatalf("load: %v %v", ok, err)
		}
		return st
	}
	if len(load().Subscriptions) != 1 {
		t.Fatal("SUBACK preceded durable subscription")
	}
	pub := r.dial(ConnInfo{})
	pub.connect("durable-pub", true)
	pub.publish("durable/x", "first", packet.QoS1, false)
	first := recvPublish(sub)
	if st := load(); len(st.Inflight) != 1 || st.Inflight[0].PacketID != first.PacketID {
		t.Fatalf("PUBLISH preceded durable inflight: %+v", st.Inflight)
	}
	pub.publish("durable/x", "second", packet.QoS1, false)
	if st := load(); len(st.PendingQueued) != 1 || string(st.PendingQueued[0].Payload) != "second" {
		t.Fatalf("PUBACK preceded backlog checkpoint: %+v", st.PendingQueued)
	}
	sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: first.PacketID})
	second := recvPublish(sub)
	sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: second.PacketID})
	syncConn(sub)
	if st := load(); len(st.Inflight) != 0 || len(st.PendingQueued) != 0 {
		t.Fatalf("ACK state not durable: %+v", st)
	}
}

// TestSubscriberCheckpointFailureEvictsSubscriberNotPublisher 钉住
// 「订阅者自己的会话写入失败时断开**订阅者**，而发布者照常拿到 PUBACK」。
//
// 这里的失败是订阅者那条持久会话的在途落盘，和发布者毫无关系。曾有一版把
// 它回传给发布者并断开它（2026-11-29 撤回）：一次扇出里其余订阅者已经收到
// 了，断开发布者只会让它重连重发，于是一个订阅者的磁盘问题变成全网重连。
//
// 新增的保证是那条断开：此前订阅者的存储失败是静默的，消息没投出去也没人
// 知道。断开让它重连并从存储恢复，而落盘失败这件事经事件总线可见。
func TestSubscriberCheckpointFailureEvictsSubscriberNotPublisher(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	sub.connect("disk-sub", false)
	sub.subscribe("disk/x", packet.QoS1)
	pub := r.dial(ConnInfo{})
	pub.connect("disk-pub", true)
	r.sessFault.armWriteFailure(true)
	defer r.sessFault.armWriteFailure(false)
	if rc := pub.publish("disk/x", "must-retry", packet.QoS1, false); rc.IsError() {
		t.Fatalf("发布者为订阅者的存储故障买了单: %s", rc)
	}
	sub.expect(packet.DISCONNECT)
}

func TestQoS2ResumesCheckpointBeforeRouting(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	sub.connect("pending-sub", true)
	sub.subscribe("pending/x", packet.QoS1)
	// This is the exact durable image left by a crash after acceptance, before routing.
	st := &session.State{ClientID: "pending-pub", Epoch: 1, ExpiryInterval: 3600, ProtoVer: 5,
		InboundUnacked: []uint16{7}, InboundPending: []session.InboundPublish{{PacketID: 7,
			Message: session.QueuedMsg{Topic: "pending/x", Payload: []byte("original"), QoS: 2}}}}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	pub := r.dial(ConnInfo{})
	pub.connect("pending-pub", false)
	pub.send(&packet.Publish{Topic: []byte("pending/x"), Payload: []byte("original"), QoS: packet.QoS2, PacketID: 7, Dup: true})
	pub.expect(packet.PUBREC)
	if got := sub.expectPublish(); string(got.Payload) != "original" {
		t.Fatalf("payload=%q", got.Payload)
	}
	saved, _, err := r.sess.Load(context.Background(), "pending-pub")
	if err != nil || len(saved.InboundPending) != 0 || len(saved.InboundUnacked) != 1 {
		t.Fatalf("completion not durable: %+v %v", saved, err)
	}
	pub.send(&packet.Publish{Topic: []byte("pending/x"), Payload: []byte("original"), QoS: packet.QoS2, PacketID: 7, Dup: true})
	pub.expect(packet.PUBREC)
	sub.expectNothing(50 * time.Millisecond)
}

// TestOnlineQueueBackpressureIsBounded 钉住在线积压的条数上限真的封得住，
// 且**不把发布者拖下线**。
//
// 上限之外的那一条就是丢了，与离线队列满同一条语义（MQTT-035、QTA-111）：
// 配额拦的是入队，不是发布。
func TestOnlineQueueBackpressureIsBounded(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.OutboundInflight: 1, quota.QueuedPerSession: 2})
	sub := r.dial(ConnInfo{})
	sub.connect("slow-sub", true)
	sub.subscribe("slow/x", packet.QoS1)
	pub := r.dial(ConnInfo{})
	pub.connect("slow-pub", true)
	for i := 0; i < 4; i++ {
		if rc := pub.publish("slow/x", "x", packet.QoS1, false); rc.IsError() {
			t.Fatalf("第 %d 条发布被慢订阅者的队列上限拖累: %s", i, rc)
		}
	}
	if got := len(r.b.lookup("slow-sub").rt.QueuedSnapshot()); got != 2 {
		t.Fatalf("在线积压 = %d，期望封在 2 条", got)
	}
}

func TestClaimMemoryFailurePreservesDurableBacklog(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	sub.connect("claim-budget", false)
	sub.subscribe("claim-budget/x", packet.QoS1)
	sub.nc.Close()
	r.waitClientGone("claim-budget")
	pub := r.dial(ConnInfo{})
	pub.connect("claim-budget-pub", true)
	pub.publish("claim-budget/x", "saved-offline", packet.QoS1, false)
	// No active runtime uses this budget yet; the restored entry exceeds it.
	r.b.queueBudget = session.NewQueueBudget(1)
	r.clk.advance(2 * time.Second)
	resumed := r.dial(ConnInfo{})
	resumed.connect("claim-budget", false)
	resumed.expect(packet.DISCONNECT)
	r.waitClientGone("claim-budget")
	st, _, err := r.sess.Load(context.Background(), "claim-budget")
	if err != nil || len(st.PendingQueued) != 1 || string(st.PendingQueued[0].Payload) != "saved-offline" {
		t.Fatalf("cleanup erased committed claim: %+v %v", st, err)
	}
}

func TestRestartWithSmallerQuotaKeepsAllInflight(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.OutboundInflight: 1})
	st := &session.State{ClientID: "smaller-window", ExpiryInterval: 3600, ProtoVer: 5}
	for id := uint16(1); id <= 3; id++ {
		st.Inflight = append(st.Inflight, session.InflightMsg{PacketID: id, QoS: 1, Topic: "smaller/x", Payload: []byte{byte(id)}, State: session.AwaitPuback})
	}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	sub := r.dial(ConnInfo{})
	sub.connect(st.ClientID, false)
	for id := uint16(1); id <= 3; id++ {
		got := recvPublish(sub)
		if got.PacketID != id || !got.Dup {
			t.Fatalf("recovered packet: %+v", got)
		}
		sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: id})
	}
	syncConn(sub)
	saved, _, err := r.sess.Load(context.Background(), st.ClientID)
	if err != nil || len(saved.Inflight) != 0 {
		t.Fatalf("unfinished recovered inflight: %+v %v", saved, err)
	}
}

type committedClaimError struct{ session.Store }

func (s committedClaimError) ClaimQueued(st *session.State) ([]session.QueuedMsg, error) {
	if _, err := s.Store.ClaimQueued(st); err != nil {
		return nil, err
	}
	return nil, errSessionWriteFailed
}
func TestAmbiguousClaimFailureDoesNotEraseCommittedQueue(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	st := &session.State{ClientID: "ambiguous-claim", ExpiryInterval: 3600, ProtoVer: 5,
		Queued: []session.QueuedMsg{{Topic: "t", Payload: []byte("already-accepted"), QoS: 1}}}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	r.b.opt.Sessions = committedClaimError{r.sessFault}
	sub := r.dial(ConnInfo{})
	sub.connect(st.ClientID, false)
	sub.expect(packet.DISCONNECT)
	r.waitClientGone(st.ClientID)
	saved, _, err := r.sess.Load(context.Background(), st.ClientID)
	if err != nil || len(saved.PendingQueued) != 1 {
		t.Fatalf("ambiguous commit lost: %+v %v", saved, err)
	}
}

func TestFailedClaimStartsExpiryWithoutLosingBacklog(t *testing.T) {
	for _, mode := range []string{"ambiguous-commit", "memory-budget"} {
		t.Run(mode, func(t *testing.T) {
			r := newPolicyRig(t, policyFull, nil)
			st := &session.State{ClientID: "failed-claim-expiry", ExpiryInterval: 3600, ProtoVer: 5,
				Queued: []session.QueuedMsg{{Topic: "t", Payload: []byte("accepted"), QoS: 1}}}
			if err := r.sess.Save(context.Background(), st); err != nil {
				t.Fatal(err)
			}
			if mode == "ambiguous-commit" {
				r.b.opt.Sessions = committedClaimError{r.sessFault}
			} else {
				r.b.queueBudget = session.NewQueueBudget(1)
			}
			sub := r.dial(ConnInfo{})
			sub.connect(st.ClientID, false)
			sub.expect(packet.DISCONNECT)
			r.waitClientGone(st.ClientID)
			saved, _, err := r.sess.Load(context.Background(), st.ClientID)
			if err != nil || len(saved.PendingQueued) != 1 || string(saved.PendingQueued[0].Payload) != "accepted" {
				t.Fatalf("lost committed backlog: %+v %v", saved, err)
			}
			if saved.DisconnectUnixMs == 0 {
				t.Fatal("failed claim left session permanently online")
			}
			deadline := saved.DisconnectUnixMs + int64(saved.ExpiryInterval)*1000
			if saved.Expired(deadline-1) || !saved.Expired(deadline) {
				t.Fatal("incorrect expiry deadline")
			}
			if n, err := r.sess.Expire(context.Background(), deadline); err != nil || n != 1 {
				t.Fatalf("failed claim did not expire: %d %v", n, err)
			}
		})
	}
}

// TestQoS2ReplayDoesNotClobberRetained 钉住「未完成的 QoS 2 在恢复后重放时
// 不改 retained」。
//
// 场景是崩溃恢复：pending 记录里躺着一条 retain 消息，崩溃之后别人往同一个
// 主题写了新值，然后原设备重连并重发那条 PUBLISH。重放若再调一次
// NextVersion，它拿到的版本号比新值**更大**，于是旧值覆盖新值，而且这个
// 错误的值还会经 mesh 广播盖掉其他节点上的正确值（MQTT-123 的覆盖判据就是
// 「版本更大才覆盖」）。重复投递一次是 QoS 语义允许的，retained 回退不是。
func TestQoS2ReplayDoesNotClobberRetained(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	const topic = "$aws/things/replay-pub/retain"

	// 崩溃之前留下的持久镜像：标识已登记、负载在 pending 里、还没销账。
	st := &session.State{ClientID: "replay-pub", Epoch: 1, ExpiryInterval: 3600, ProtoVer: 5,
		InboundUnacked: []uint16{9},
		InboundPending: []session.InboundPublish{{PacketID: 9, Message: session.QueuedMsg{
			Topic: topic, Payload: []byte("stale"), QoS: 2, Retain: true}}}}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}

	// 崩溃之后，别人往同一个主题写了新值。
	writer := r.dial(ConnInfo{})
	writer.connect("replay-pub-writer", true)
	if rc := writer.publish(topic, "fresh", packet.QoS1, true); rc.IsError() {
		t.Fatalf("写入新的 retained 失败: %s", rc)
	}
	syncConn(writer)

	// 原设备重连并重发那条 PUBLISH：投递要续上，retained 不许动。
	pub := r.dial(ConnInfo{})
	pub.connect("replay-pub", false)
	pub.send(&packet.Publish{Topic: []byte(topic), Payload: []byte("stale"),
		QoS: packet.QoS2, PacketID: 9, Dup: true, Retain: true})
	pub.expect(packet.PUBREC)

	got := r.b.opt.Router.RetainedFor([]byte(topic))
	if len(got) != 1 {
		t.Fatalf("retained 条数 = %d，期望 1", len(got))
	}
	if string(got[0].Payload) != "fresh" {
		t.Fatalf("retained = %q，期望 \"fresh\"；重放把旧值写回去了，"+
			"而它拿到的版本号更大，这个错误会经 mesh 盖掉别的节点", got[0].Payload)
	}
}
