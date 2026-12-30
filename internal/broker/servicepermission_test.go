package broker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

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
