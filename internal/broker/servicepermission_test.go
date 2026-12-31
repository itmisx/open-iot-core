package broker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/session"
)

func TestServicePermissionStopsEstablishedConnectionAndPublish(t *testing.T) {
	var permitted atomic.Bool
	permitted.Store(true)
	r := newPolicyRig(t, policyFull, nil, permitted.Load)
	client := r.dial(ConnInfo{})
	if ack := client.connect("permitted", true); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	client.send(&packet.Pingreq{})
	client.expect(packet.PINGRESP)
	publisher := r.dial(ConnInfo{})
	if ack := publisher.connect("publisher", true); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	permitted.Store(false)
	client.send(&packet.Pingreq{})
	_ = client.nc.SetReadDeadline(time.Now().Add(time.Second))
	if p, err := client.recv(); err == nil {
		t.Fatalf("许可失效后仍写出报文: %v", p)
	} else if timeout, ok := err.(interface{ Timeout() bool }); ok && timeout.Timeout() {
		t.Fatal("许可失效后只停止响应却没有关闭连接", err)
	}
	publisher.send(&packet.Publish{Topic: []byte("fenced/value"), Payload: []byte("device"), Retain: true})
	publisher.expectClosed(time.Second)
	fresh := r.dial(ConnInfo{})
	fresh.expectClosed(time.Second)
	if err := r.b.PublishData(context.Background(), "fenced/value", []byte("data"), 0, true); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatal(err)
	}
	if err := r.b.PublishConsole(context.Background(), ConsolePublish{Topic: "fenced/value", Payload: []byte("console"), Retain: true}); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatal(err)
	}
	r.b.publishWill(nil, session.WillMsg{Topic: "fenced/value", Payload: []byte("will"), Retain: true})
	if _, ok := r.rt.Retained().Get([]byte("fenced/value")); ok {
		t.Fatal("失效许可仍修改保留消息")
	}
	if got := r.b.PublishInternal("fenced/value", []byte("platform"), false); got != 0 {
		t.Fatal(got)
	}
	permitted.Store(true)
	recovered := r.dial(ConnInfo{})
	if ack := recovered.connect("recovered", true); ack.Code != reason.Success {
		t.Fatal("恢复许可后新连接仍被拒绝", ack.Code)
	}
}

type permissionWriterConn struct {
	discardWriterConn
	writes int
	closed bool
}

func (c *permissionWriterConn) Write(p []byte) (int, error) { c.writes++; return len(p), nil }
func (c *permissionWriterConn) Close() error                { c.closed = true; return nil }

func TestServicePermissionRecheckedWhenQueuedBytesFlush(t *testing.T) {
	permitted := true
	b := &Broker{opt: Options{ServiceAllowed: func() bool { return permitted }, ReadBufferSize: 64, MaxWriteBatch: 1024}}
	writer := idleWriterPool()
	b.writer = writer
	nc := &permissionWriterConn{}
	c := newConn(b, nc, ConnInfo{})
	c.rt = session.NewRuntime(&session.State{ClientID: "queued"}, nil, 4)
	released := 0
	if err := c.rt.Enqueue(0, session.Outbound{Bytes: []byte("queued-data"), Release: func() { released++ }}); err != nil {
		t.Fatal(err)
	}
	permitted = false
	writer.flush(c)
	if nc.writes != 0 || !nc.closed || released != 1 {
		t.Fatal(nc.writes, nc.closed, released)
	}
	if err := c.writeDirect([]byte("direct-data"), time.Second); !errors.Is(err, ErrServiceUnavailable) || nc.writes != 0 {
		t.Fatal(err, nc.writes)
	}
}

func TestServicePermissionStopsConsoleSubscriptionAndEnqueue(t *testing.T) {
	var permitted atomic.Bool
	permitted.Store(true)
	r := newPolicyRig(t, policyFull, nil, permitted.Load)
	tap, err := r.b.OpenTap()
	if err != nil {
		t.Fatal(err)
	}
	defer tap.Close()
	if err := r.b.PublishConsole(context.Background(), ConsolePublish{Topic: "permit/retained", Payload: []byte("secret"), Retain: true}); err != nil {
		t.Fatal(err)
	}
	permitted.Store(false)
	if _, err := r.b.OpenTap(); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatal(err)
	}
	if err := tap.Subscribe("permit/#", 1); !errors.Is(err, ErrServiceUnavailable) {
		t.Fatal(err)
	}
	if tap.enqueue(TapMessage{Topic: "permit/queued"}) {
		t.Fatal("许可失效仍入队")
	}
	select {
	case m := <-tap.Messages():
		t.Fatal("许可失效仍重放", m)
	default:
	}
	if r.rt.Has(tap.id, "permit/#") {
		t.Fatal("许可失效仍安装订阅")
	}
	permitted.Store(true)
	if err := tap.Subscribe("permit/#", 1); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-tap.Messages():
		if string(m.Payload) != "secret" {
			t.Fatal(m)
		}
	default:
		t.Fatal("恢复后未重放保留消息")
	}
}

// lapsingStore 在第 failAt 次入队时等不到多数派，同时许可到期。
type lapsingStore struct {
	session.Store
	permitted *atomic.Bool
	failAt    int
}

func (s *lapsingStore) AppendQueuedBounded(id string, m session.QueuedMsg, limit int, epoch cluster.Epoch) error {
	if s.failAt--; s.failAt == 0 {
		s.permitted.Store(false)
		return cluster.ErrNoQuorum
	}
	return s.Store.AppendQueuedBounded(id, m, limit, epoch)
}

// 失去服务许可期间，对端转来的帧不得丢掉却应答「已收」：停在那一帧报错，许可恢复
// 后从那一帧接着收，离线设备一条不少（CLU-332、TST-412）。
func TestRemoteFramesAreRefusedWithoutPermission(t *testing.T) {
	var permitted atomic.Bool
	r := newPolicyRig(t, policyFull, nil, permitted.Load)
	st := &session.State{ClientID: "off", Owner: "node-1", Epoch: 3, ExpiryInterval: 3600, DisconnectUnixMs: 1,
		Subscriptions: []session.Subscription{{Filter: "p/#", QoS: 1}}}
	if err := r.sess.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	r.b.AdoptOffline(st)
	r.b.opt.Sessions = &lapsingStore{Store: r.b.opt.Sessions, permitted: &permitted, failAt: 2}
	var batch []cluster.Frame
	for _, v := range []string{"1", "2", "3"} {
		batch = append(batch, cluster.Frame{Version: cluster.FrameVersion, Origin: "pub", Topic: "p/x", QoS: 1, Payload: []byte(v)})
	}
	for _, step := range []struct {
		permit bool
		done   int
		err    error
	}{{false, 0, ErrServiceUnavailable}, {true, 1, ErrServiceUnavailable}, {true, 2, nil}} {
		permitted.Store(step.permit)
		n, err := r.b.DeliverRemote("pub", batch)
		if n != step.done || !errors.Is(err, step.err) {
			t.Fatalf("许可=%v：收下 %d 帧 %v，期望 %d %v", step.permit, n, err, step.done, step.err)
		}
		batch = batch[n:]
	}
	got, _, err := r.sess.Load(context.Background(), "off")
	if err != nil {
		t.Fatal(err)
	}
	var queued string
	for _, m := range got.Queued {
		queued += string(m.Payload)
	}
	if queued != "123" {
		t.Fatalf("离线队列 = %q，期望 123", queued)
	}
}
