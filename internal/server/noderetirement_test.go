package server

import (
	"context"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

func TestDeviceQuiesceRequiresAuthorityAndCannotReopen(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) { clusterConfig(t, c, "a") })
	cert := r.issue("drain-device")
	r.start()
	client, err := r.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := client.connect("drain-device"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	if err := r.s.repl.QuiesceNode(context.Background(), "a"); err == nil {
		t.Fatal("没有退役授权也允许排空")
	}
	if !r.s.Ready() || len(r.s.MQTTAddrs()) == 0 {
		t.Fatal("被拒请求停止了设备接入")
	}
	if err := r.s.stopDeviceServing(); err != nil {
		t.Fatal(err)
	}
	client.expectClosed(5 * time.Second)
	if r.s.Ready() || len(r.s.MQTTAddrs()) != 0 {
		t.Fatal("排空后仍报告就绪或监听地址")
	}
	if err := r.s.stopDeviceServing(); err != nil {
		t.Fatal(err)
	}
	if err := r.s.startMQTTListeners(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(r.s.MQTTAddrs()) != 0 || r.s.Ready() {
		t.Fatal("排空后重新挂载设备监听")
	}
}
