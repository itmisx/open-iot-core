package broker

import (
	"context"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/session"
	"sync"
	"testing"
	"time"
)

type parkRemoteLoad struct {
	session.Store
	entered, release chan struct{}
	once             sync.Once
}

func (s *parkRemoteLoad) Load(ctx context.Context, id string) (*session.State, bool, error) {
	st, ok, err := s.Store.Load(ctx, id)
	s.once.Do(func() { close(s.entered); <-s.release })
	return st, ok, err
}
func TestRemoteTakeoverRejectsObsoleteCheckpoint(t *testing.T) {
	a := newPolicyRig(t, policyFull, map[quota.ID]int{quota.OutboundInflight: 1})
	b := newPolicyRig(t, policyFull, map[quota.ID]int{quota.OutboundInflight: 1})
	sub := a.dial(ConnInfo{})
	sub.connect("remote-resume", false)
	sub.subscribe("remote/t", packet.QoS1)
	pub := a.dial(ConnInfo{})
	pub.connect("remote-pub", true)
	pub.publish("remote/t", "first", packet.QoS1, false)
	recvPublish(sub)
	parked := &parkRemoteLoad{Store: a.sessFault, entered: make(chan struct{}), release: make(chan struct{})}
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(parked.release) }) })
	b.b.opt.Sessions = parked
	// Allocate a strictly newer token on B without delivering an eviction to A,
	// modeling the interval before a remote notification reaches the old node.
	for i := 0; i < 3; i++ {
		if _, err := b.owners.Claim(context.Background(), "seed-epoch", b.b.opt.Node); err != nil {
			t.Fatal(err)
		}
	}
	next := b.dial(ConnInfo{})
	next.send(&packet.Connect{Version: packet.V5, ClientID: []byte("remote-resume"), Props: durableResumeProps()})
	select {
	case <-parked.entered:
	case <-time.After(time.Second):
		t.Fatal("load did not start")
	}
	pub.publish("remote/t", "acknowledged-after-load", packet.QoS1, false)
	before, _, _ := a.sess.Load(context.Background(), "remote-resume")
	if len(before.PendingQueued) != 1 {
		t.Fatalf("publish was not durably queued: %+v", before)
	}
	release.Do(func() { close(parked.release) })
	ack := next.expect(packet.CONNACK).(*packet.Connack)
	if ack.Code != reason.ServerUnavailable {
		t.Fatalf("obsolete snapshot accepted: %+v", ack)
	}
	b.waitClientGone("remote-resume")
	a.b.KickClient("remote-resume", reason.SessionTakenOver)
	a.waitClientGone("remote-resume")
	after, _, err := a.sess.Load(context.Background(), "remote-resume")
	if err != nil {
		t.Fatal(err)
	}
	if len(after.PendingQueued)+len(after.Queued)+len(after.Inflight) != 2 {
		t.Fatalf("rejected resume changed acknowledged messages: %+v", after)
	}
	b.clk.advance(2 * time.Second)
	resumed := b.dial(ConnInfo{})
	if ack := resumed.connect("remote-resume", false); ack.Code.IsError() || !ack.SessionPresent {
		t.Fatalf("fresh snapshot rejected: %+v", ack)
	}
	for _, want := range []string{"first", "acknowledged-after-load"} {
		msg := recvPublish(resumed)
		if string(msg.Payload) != want {
			t.Fatalf("payload=%q want=%q", msg.Payload, want)
		}
		resumed.send(&packet.Ack{Kind: packet.PUBACK, PacketID: msg.PacketID})
	}
	syncConn(resumed)

}
func durableResumeProps() packet.Properties {
	var p packet.Properties
	p.SessionExpiry = 3600
	p.Set(packet.PropSessionExpiry)
	return p
}
func TestUnsendableHeadDoesNotStallRecoveredInflight(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.OutboundInflight: 1})
	st := &session.State{ClientID: "small-packet-resume", Epoch: 1, ExpiryInterval: 3600, ProtoVer: 5,
		Inflight: []session.InflightMsg{
			{PacketID: 1, QoS: 1, State: session.AwaitPuback, Topic: "t", Payload: make([]byte, 200)},
			{PacketID: 2, QoS: 1, State: session.AwaitPuback, Topic: "t", Payload: []byte("ok")}}}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	sub := r.dial(ConnInfo{})
	cp := &packet.Connect{Version: packet.V5, ClientID: []byte(st.ClientID), Props: durableResumeProps()}
	cp.Props.MaximumPacketSize = 100
	cp.Props.Set(packet.PropMaximumPacketSize)
	sub.send(cp)
	sub.expect(packet.CONNACK)
	got := recvPublish(sub)
	if got.PacketID != 2 || string(got.Payload) != "ok" {
		t.Fatalf("remaining message not recovered: %+v", got)
	}
	sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: got.PacketID})
	syncConn(sub)
	if c := r.b.lookup(st.ClientID); c.rt.InflightLen() != 0 {
		t.Fatal("inflight not drained")
	}
}
