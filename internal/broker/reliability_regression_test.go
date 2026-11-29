package broker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/session"
)

// Delivery checkpoints run on other publishers' goroutines while this client's
// reader handles DISCONNECT or EOF. Exercise both will suppression and consumption.
func TestCheckpointConcurrentWithDisconnect(t *testing.T) {
	for _, mode := range []string{"normal", "with-will", "eof"} {
		t.Run(mode, func(t *testing.T) {
			r := newPolicyRig(t, policyFull, nil)
			watcher := r.dial(ConnInfo{})
			watcher.connect("disconnect-watcher", true)
			watcher.subscribe("disconnect/will", packet.QoS0)
			sub := r.dial(ConnInfo{})
			cp := &packet.Connect{Version: packet.V5, ClientID: []byte("checkpoint-disconnect"),
				Will: &packet.Will{Topic: []byte("disconnect/will"), Payload: []byte("bye")}}
			cp.Props.SessionExpiry = 3600
			cp.Props.Set(packet.PropSessionExpiry)
			sub.send(cp)
			sub.expect(packet.CONNACK)
			c := r.b.lookup("checkpoint-disconnect")
			started := make(chan struct{})
			stop := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				close(started)
				for {
					select {
					case <-stop:
						return
					default:
					}
					if err := c.checkpoint(); err != nil {
						return
					}
				}
			}()
			defer func() { close(stop); wg.Wait() }()
			<-started
			wantExpiry := uint32(10)
			if mode == "eof" {
				wantExpiry = 3600
				_ = sub.nc.Close()
			} else {
				d := &packet.Disconnect{}
				d.Props.SessionExpiry = wantExpiry
				d.Props.Set(packet.PropSessionExpiry)
				if mode == "with-will" {
					d.Code = reason.DisconnectWithWill
				}
				sub.send(d)
			}
			r.waitClientGone("checkpoint-disconnect")
			st, ok, err := r.sess.Load(context.Background(), "checkpoint-disconnect")
			if err != nil || !ok || st.ExpiryInterval != wantExpiry || st.HasWill {
				t.Fatalf("disconnect checkpoint: %+v, found=%v, err=%v", st, ok, err)
			}
			if mode != "normal" {
				if got := watcher.expectPublish(); string(got.Payload) != "bye" {
					t.Fatalf("will payload: %q", got.Payload)
				}
			}
			watcher.expectNothing(20 * time.Millisecond)
		})
	}
}

func TestLocalTakeoverTransfersQueueBudget(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.OutboundInflight: 1})
	r.b.queueBudget = session.NewQueueBudget(1024)
	sub := r.dial(ConnInfo{})
	sub.connect("budget-takeover", false)
	sub.subscribe("budget/x", packet.QoS1)
	pub := r.dial(ConnInfo{})
	pub.connect("budget-publisher", true)
	pub.publish("budget/x", "first", packet.QoS1, false)
	first := recvPublish(sub)
	payload := strings.Repeat("x", 600)
	pub.publish("budget/x", payload, packet.QoS1, false)
	used := r.b.queueBudget.Used()
	if used <= 512 || used > 1024 {
		t.Fatalf("expected backlog to consume over half the budget, got %d", used)
	}
	r.clk.advance(2 * time.Second)
	resumed := r.dial(ConnInfo{})
	if ack := resumed.connect("budget-takeover", false); ack.Code.IsError() || !ack.SessionPresent {
		t.Fatalf("takeover failed: %+v", ack)
	}
	if got := r.b.queueBudget.Used(); got != used {
		t.Fatalf("takeover changed reservation: got %d, want %d", got, used)
	}
	replayed := recvPublish(resumed)
	if replayed.PacketID != first.PacketID || !replayed.Dup {
		t.Fatalf("inflight not recovered: %+v", replayed)
	}
	resumed.send(&packet.Ack{Kind: packet.PUBACK, PacketID: replayed.PacketID})
	queued := recvPublish(resumed)
	if string(queued.Payload) != payload {
		t.Fatalf("backlog not recovered: %q", queued.Payload)
	}
	resumed.send(&packet.Ack{Kind: packet.PUBACK, PacketID: queued.PacketID})
	syncConn(resumed)
	if got := r.b.queueBudget.Used(); got != 0 {
		t.Fatalf("drained backlog retained %d budget bytes", got)
	}
}

// TestRemoteSharedMissingMemberDoesNotPoisonBatch 钉住「远端共享组帧在本地
// 找不到成员时被安全丢弃，且不影响同一批里的其他帧」。
//
// 曾有一版让这种情形回 ErrBackpressure 并一路传到发布者那边把它断开
// （2026-11-29 撤回）。发布者在**另一个**节点上，而组内暂时无在线成员是
// 常态；持久的组队列是 MQTT-095，属 v0.4。
func TestRemoteSharedMissingMemberDoesNotPoisonBatch(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	sub := r.dial(ConnInfo{})
	sub.connect("batch-sibling", true)
	sub.subscribe("sibling/t", packet.QoS1)

	for _, qos := range []uint8{0, 1, 2} {
		batch := []cluster.Frame{
			{Version: cluster.FrameVersion, QoS: qos,
				Topic: "shared/x", Share: "group", Filter: "shared/#"},
			{Version: cluster.FrameVersion, QoS: qos,
				Topic: "sibling/t", Payload: []byte("sibling")},
		}
		r.b.DeliverRemote("remote", batch)
		got := recvPublish(sub)
		if string(got.Payload) != "sibling" {
			t.Fatalf("QoS %d：无成员的共享组帧带坏了同一批的兄弟帧，收到 %q",
				qos, got.Payload)
		}
		if qos > 0 {
			sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: got.PacketID})
		}
	}
	syncConn(sub)
}

func TestRestoredBacklogStillRequiresQueueBudget(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	r.b.queueBudget = session.NewQueueBudget(1)
	st := &session.State{ClientID: "budget-restore", ExpiryInterval: 3600, ProtoVer: 5,
		PendingQueued: []session.QueuedMsg{{Topic: "budget/x", Payload: []byte("saved"), QoS: 1}}}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	sub := r.dial(ConnInfo{})
	if ack := sub.connect(st.ClientID, false); !ack.Code.IsError() {
		t.Fatal("restored backlog bypassed memory budget")
	}
	r.waitClientGone(st.ClientID)
	saved, _, err := r.sess.Load(context.Background(), st.ClientID)
	if err != nil || len(saved.PendingQueued) != 1 || string(saved.PendingQueued[0].Payload) != "saved" {
		t.Fatalf("rejection lost durable backlog: %+v %v", saved, err)
	}
	if got := r.b.queueBudget.Used(); got != 0 {
		t.Fatalf("rejected connection leaked %d budget bytes", got)
	}
}

// Park after the claim has committed but before flushQueued can install its
// result. A takeover must not replace that durable result with the old runtime.
type parkedCommittedClaim struct {
	session.Store
	entered      chan struct{}
	release      chan struct{}
	loaded       chan struct{}
	parked       atomic.Bool
	loadNotified atomic.Bool
	resumeOnce   sync.Once
	fail         bool
}

func (s *parkedCommittedClaim) resume() { s.resumeOnce.Do(func() { close(s.release) }) }

func (s *parkedCommittedClaim) Load(ctx context.Context, id string) (*session.State, bool, error) {
	st, ok, err := s.Store.Load(ctx, id)
	if s.parked.Load() && s.loadNotified.CompareAndSwap(false, true) {
		close(s.loaded)
	}
	return st, ok, err
}

func (s *parkedCommittedClaim) ClaimQueued(st *session.State) ([]session.QueuedMsg, error) {
	q, err := s.Store.ClaimQueued(st)
	if s.parked.CompareAndSwap(false, true) {
		close(s.entered)
		select {
		case <-s.release:
		case <-time.After(5 * time.Second):
			return nil, errors.New("timed out waiting to release claim")
		}
		if s.fail {
			return nil, errors.New("claim response lost after commit")
		}
	}
	return q, err
}

func TestTakeoverWaitsForCommittedQueueClaim(t *testing.T) {
	for _, fail := range []bool{false, true} {
		name := "success"
		if fail {
			name = "ambiguous-failure"
		}
		t.Run(name, func(t *testing.T) {
			r := newPolicyRig(t, policyFull, nil)
			store := &parkedCommittedClaim{Store: r.b.opt.Sessions,
				entered: make(chan struct{}), release: make(chan struct{}), loaded: make(chan struct{}), fail: fail}
			r.b.opt.Sessions = store
			t.Cleanup(store.resume)
			st := &session.State{ClientID: "claim-takeover", ExpiryInterval: 3600, ProtoVer: 5}
			if err := r.sess.Save(context.Background(), st); err != nil {
				t.Fatal(err)
			}
			if err := r.sess.AppendQueued(st.ClientID, session.QueuedMsg{
				Topic: "claim/x", Payload: []byte("accepted"), QoS: 1}); err != nil {
				t.Fatal(err)
			}
			old := r.dial(ConnInfo{})
			old.connect(st.ClientID, false)
			select {
			case <-store.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("claim did not start")
			}
			r.clk.advance(2 * time.Second)
			next := r.dial(ConnInfo{})
			connected := make(chan *packet.Connack, 1)
			go func() { connected <- next.connect(st.ClientID, false) }()
			select {
			case <-store.loaded:
			case <-time.After(2 * time.Second):
				t.Fatal("takeover did not load the session")
			}
			select {
			case ack := <-connected:
				t.Fatalf("takeover completed before claim installed its result: %+v", ack)
			case <-time.After(100 * time.Millisecond):
			}
			// Waiting for storage must not hold the client shard's index lock.
			lookedUp := make(chan struct{})
			go func() { r.b.lookup(st.ClientID); close(lookedUp) }()
			select {
			case <-lookedUp:
			case <-time.After(time.Second):
				t.Fatal("claim wait blocked the client index")
			}
			store.resume()
			var ack *packet.Connack
			select {
			case ack = <-connected:
			case <-time.After(2 * time.Second):
				t.Fatal("takeover did not finish")
			}
			if ack.Code.IsError() {
				// Even a successful claim may finish disconnect cleanup before
				// register reacquires the index. That invalidates the preloaded
				// snapshot, so a retry is required in either claim outcome.
				r.waitClientGone(st.ClientID)
				r.clk.advance(2 * time.Second)
				next = r.dial(ConnInfo{})
				ack = next.connect(st.ClientID, false)
			}
			if ack.Code.IsError() || !ack.SessionPresent {
				t.Fatalf("session not resumed: %+v", ack)
			}
			msg := recvPublish(next)
			if string(msg.Payload) != "accepted" {
				t.Fatalf("claimed message lost: %+v", msg)
			}
			next.send(&packet.Ack{Kind: packet.PUBACK, PacketID: msg.PacketID})
			syncConn(next)
			saved, _, err := r.sess.Load(context.Background(), st.ClientID)
			if err != nil || len(saved.PendingQueued)+len(saved.Queued)+len(saved.Inflight) != 0 {
				t.Fatalf("acknowledged claim retained: %+v, %v", saved, err)
			}
			if used := r.b.queueBudget.Used(); used != 0 {
				t.Fatalf("queue budget leaked: %d", used)
			}
		})
	}
}

func TestRejectedTakeoverReleasesConnectionQuotaOnce(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.Connections: 3})
	other := r.dial(ConnInfo{})
	other.connect("unrelated", true)
	old := r.dial(ConnInfo{})
	old.connect("rejected-takeover", false)
	syncConn(old)
	// A committed claim that could not be installed requires rejecting a live
	// takeover. Keep another connection online to expose double quota release.
	c := r.b.lookup("rejected-takeover")
	c.retryState().deliveryMu.Lock()
	c.retryState().preserveCheckpoint = true
	c.retryState().deliveryMu.Unlock()
	r.clk.advance(2 * time.Second)
	next := r.dial(ConnInfo{})
	if ack := next.connect("rejected-takeover", false); !ack.Code.IsError() {
		t.Fatal("expected takeover rejection")
	}
	r.waitConns(1)
	if got := r.lim.Current(quota.Connections, ""); got != 1 {
		t.Fatalf("one connection remains, quota count=%d", got)
	}
	for _, id := range []string{"second", "third"} {
		if ack := r.dial(ConnInfo{}).connect(id, true); ack.Code.IsError() {
			t.Fatalf("available capacity rejected: %+v", ack)
		}
	}
	if ack := r.dial(ConnInfo{}).connect("over-limit", true); !ack.Code.IsError() {
		t.Fatal("connection limit bypassed after rejected takeover")
	}
}

func TestTakeoverClearsCompletedInboundFromStaleLoad(t *testing.T) {
	b := newThingIndexBroker()
	old := indexedTestConn("q2-takeover", "")
	old.rt = session.NewRuntime(&session.State{Epoch: 1, InboundUnacked: []uint16{7},
		InboundPending: []session.InboundPublish{{PacketID: 7, Message: session.QueuedMsg{
			Topic: "q2/x", Payload: []byte("once"), QoS: 2}}}}, nil, 1)
	old.epoch = 1
	b.register(old)
	// CONNECT has loaded a pending checkpoint, then the old connection completes
	// delivery before register takes its live snapshot.
	loaded := old.rt.CloneState()
	old.rt.CompleteInbound(old.epoch, 7)
	loaded.Epoch = 2
	next := indexedTestConn("q2-takeover", "")
	next.epoch = 2
	next.rt = session.NewRuntime(loaded, nil, 1)
	if _, adopted := b.register(next); !adopted {
		t.Fatal("live state not adopted")
	}
	if !next.rt.HasInbound(7) {
		t.Fatal("lost QoS 2 deduplication marker")
	}
	if _, pending := next.rt.PendingInbound(7); pending {
		t.Fatal("stale loaded publish resurrected: retry would route it again")
	}
}
