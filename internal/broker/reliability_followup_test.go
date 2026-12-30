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

type failRetainedCheckpointStore struct{ session.Store }

func (s failRetainedCheckpointStore) Save(ctx context.Context, st *session.State) error {
	if len(st.Inflight) > 0 {
		return errSessionWriteFailed
	}
	return s.Store.Save(ctx, st)
}
func TestRetainedCheckpointFailureDisconnects(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	pub := r.dial(ConnInfo{})
	pub.connect("review-pub", true)
	pub.publish("review/retained", "value", packet.QoS1, true)
	r.b.opt.Sessions = failRetainedCheckpointStore{r.sessFault}
	sub := r.dial(ConnInfo{})
	sub.connect("review-sub", false)
	sub.send(&packet.Subscribe{PacketID: 2, Filters: []packet.Subscription{{Filter: []byte("review/retained"), QoS: packet.QoS1}}})
	for {
		p, err := sub.recv()
		if err != nil {
			t.Fatalf("expected explicit disconnect: %v", err)
		}
		if d, ok := p.(*packet.Disconnect); ok {
			if d.Code != reason.ServerUnavailable {
				t.Fatalf("disconnect reason: %v", d.Code)
			}
			break
		}
		if _, ok := p.(*packet.Suback); !ok {
			t.Fatalf("unexpected packet: %T", p)
		}
	}
	r.waitClientGone("review-sub")
	saved, _, err := r.sess.Load(context.Background(), "review-sub")
	if err != nil || len(saved.Inflight) != 0 {
		t.Fatalf("failed delivery left inflight: %+v %v", saved, err)
	}

}
func TestRecoveryRejectsOversizedQueueWithoutLoss(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.OutboundInflight: 1, quota.QueuedPerSession: 2})
	st := &session.State{ClientID: "review-backlog", Epoch: 1, ExpiryInterval: 3600, ProtoVer: 5,
		Inflight:      []session.InflightMsg{{PacketID: 1, QoS: 1, State: session.AwaitPuback, Topic: "t", Payload: []byte("inflight")}},
		PendingQueued: []session.QueuedMsg{{Topic: "t", QoS: 1}, {Topic: "t", QoS: 1}},
		Queued:        []session.QueuedMsg{{Topic: "t", QoS: 1}, {Topic: "t", QoS: 1}}}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	sub := r.dial(ConnInfo{})
	sub.connect(st.ClientID, false)
	for {
		p, err := sub.recv()
		if err != nil {
			t.Fatalf("expected disconnect: %v", err)
		}
		if _, ok := p.(*packet.Disconnect); ok {
			break
		}
		if _, ok := p.(*packet.Publish); !ok {
			t.Fatalf("unexpected packet: %T", p)
		}
	}
	r.waitClientGone(st.ClientID)
	saved, _, err := r.sess.Load(context.Background(), st.ClientID)
	if err != nil || len(saved.PendingQueued)+len(saved.Queued) != 4 {
		t.Fatalf("oversized recovery lost messages: %+v %v", saved, err)
	}
	if r.b.queueBudget.Used() != 0 {
		t.Fatal("rejected recovery leaked budget")
	}

}

func TestRejectedTakeoverStartsExpiry(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	old := r.dial(ConnInfo{})
	old.connect("review-takeover", false)
	syncConn(old)
	c := r.b.lookup("review-takeover")
	// State after a committed claim cannot be materialized or its reply is lost,
	// before the failed connection has run its disconnect cleanup.
	c.retryState().deliveryMu.Lock()
	c.retryState().preserveCheckpoint = true
	c.retryState().deliveryMu.Unlock()
	r.clk.advance(2 * time.Second)
	next := r.dial(ConnInfo{})
	if ack := next.connect("review-takeover", false); !ack.Code.IsError() {
		t.Fatal("expected retryable rejection")
	}
	r.waitClientGone("review-takeover")
	r.waitConns(0)
	saved, ok, err := r.sess.Load(context.Background(), "review-takeover")
	if err != nil || !ok {
		t.Fatalf("load: %v %v", ok, err)
	}
	if saved.DisconnectUnixMs == 0 {
		t.Fatal("rejected takeover left old epoch checkpoint permanently online")
	}
}

func TestOfflineQueueAccountsPendingBacklog(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.QueuedPerSession: 2})
	st := &session.State{ClientID: "pending-limit", Epoch: 1, ExpiryInterval: 3600,
		PendingQueued: []session.QueuedMsg{{Topic: "t", QoS: 1}, {Topic: "t", QoS: 1}}}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	// 在线积压（PendingQueued）与离线队列合并计入条数上限，否则一个
	// 恢复中的会话能把上限绕开一倍。
	if r.b.enqueueOffline(router.SubRef{ClientID: st.ClientID, QoS: 1}, &router.Message{Topic: "t", QoS: 1}, nil) {
		t.Fatal("在线积压没有计入条数上限")
	}
	saved, _, err := r.sess.Load(context.Background(), st.ClientID)
	if err != nil || len(saved.PendingQueued) != 2 || len(saved.Queued) != 0 {
		t.Fatalf("rejected enqueue changed queue: %+v %v", saved, err)
	}
}
