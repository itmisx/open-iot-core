package broker

import (
	"context"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/router"
	"github.com/itmisx/open-iot-core/internal/session"
	"sync/atomic"
	"testing"
)

type barrierOfflineLoad struct {
	session.Store
	reads   atomic.Int32
	release chan struct{}
}

func (s *barrierOfflineLoad) Load(ctx context.Context, id string) (*session.State, bool, error) {
	st, ok, err := s.Store.Load(ctx, id)
	n := s.reads.Add(1)
	if n <= 2 {
		if n == 2 {
			close(s.release)
		}
		<-s.release
	}
	return st, ok, err
}
func TestConcurrentOfflineLimitIsAtomic(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{quota.QueuedPerSession: 1})
	st := &session.State{ClientID: "concurrent-offline-limit", Epoch: 1, ExpiryInterval: 3600, ProtoVer: 5}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	gate := &barrierOfflineLoad{Store: r.sessFault, release: make(chan struct{})}
	r.b.opt.Sessions = gate
	// 判据是「入了几条」而不是「谁拿到了错误」：订阅者侧的容量结果不回传
	// 给发布者（见 conn.finishPublish 的说明），所以这里看的是 bool。
	result := make(chan bool, 2)
	for i := 0; i < 2; i++ {
		go func() {
			result <- r.b.enqueueOffline(router.SubRef{ClientID: st.ClientID, QoS: 1},
				&router.Message{Topic: "t", QoS: 1, Payload: []byte("accepted")}, nil)
		}()
	}
	first, second := <-result, <-result
	saved, _, err := r.sess.Load(context.Background(), st.ClientID)
	if err != nil {
		t.Fatal(err)
	}
	if len(saved.Queued) != 1 {
		t.Fatalf("atomic limit exceeded: %d", len(saved.Queued))
	}
	if first == second {
		t.Fatalf("期望恰好一条入队、一条被限额拦下，实际两条都是 %v", first)
	}
	sub := r.dial(ConnInfo{})
	if ack := sub.connect(st.ClientID, false); ack.Code.IsError() {
		t.Fatalf("recovery failed: %+v", ack)
	}
	msg := recvPublish(sub)
	sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: msg.PacketID})
	syncConn(sub)
	saved, _, err = r.sess.Load(context.Background(), st.ClientID)
	if err != nil || len(saved.PendingQueued)+len(saved.Queued)+len(saved.Inflight) != 0 {
		t.Fatalf("queue did not drain: %+v %v", saved, err)
	}
}
