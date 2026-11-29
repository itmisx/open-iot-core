package broker

import (
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

// TestDisconnectEventDistinguishesClientInitiated 钉住断开事件区分
// 「客户端自己走的」与「连接掉了」（OBS-164）。
//
// 为什么要专门一条：两者的**原因码是同一个**（NormalDisconnection），
// 所以从 ReasonCode 上分不出来。presence 的 disconnectReason 要把它们
// 分成 CLIENT_INITIATED_DISCONNECT 与 CONNECTION_LOST，依据只有
// ClientDisconnect 这一个标记位——而它搭在 closedRC 的高位上，close 里
// 那一步是 Store，置位的顺序写反就会被整个覆盖掉，且不报错。
func TestDisconnectEventDistinguishesClientInitiated(t *testing.T) {
	for _, tc := range []struct {
		name       string
		clientID   string
		disconnect bool
	}{
		{"客户端发 DISCONNECT", "dev-bye", true},
		{"连接直接掉", "dev-drop", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newPolicyRig(t, policyFull, nil)
			get, stop := r.collect(events.Filter{Kinds: events.KindConn.Mask()})
			defer stop()

			c := r.dial(ConnInfo{})
			if ack := c.connect(tc.clientID, true); ack.Code != reason.Success {
				t.Fatalf("CONNACK = %v", ack.Code)
			}
			if tc.disconnect {
				c.send(&packet.Disconnect{Code: reason.NormalDisconnection})
			}
			_ = c.nc.Close()
			r.waitClientGone(tc.clientID)

			ev := waitDisconnectEvent(t, get, tc.clientID)
			if ev.Conn.ReasonCode != reason.NormalDisconnection {
				t.Errorf("原因码 = %v，期望 NormalDisconnection——"+
					"两种断开本来就该落在同一个码上，变了说明这条测试的前提没了",
					ev.Conn.ReasonCode)
			}
			if ev.Conn.ClientDisconnect != tc.disconnect {
				t.Errorf("ClientDisconnect = %v，期望 %v",
					ev.Conn.ClientDisconnect, tc.disconnect)
			}
			if !ev.Conn.WasOnline {
				t.Error("连上之后断开，WasOnline 应为真——否则 presence 不会发出 disconnected")
			}
		})
	}
}

// waitDisconnectEvent 等到某个 clientId 的断开事件出现并返回它。
func waitDisconnectEvent(t *testing.T, get func() []events.Event, clientID string) events.Event {
	t.Helper()
	deadline := time.Now().Add(testPatience) // contract:allow-time-now 测试超时
	for time.Now().Before(deadline) {
		for _, ev := range get() {
			if ev.ClientID == clientID && ev.Conn.Result == events.ConnClosed {
				return ev
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("等 %q 的断开事件超时", clientID)
	return events.Event{}
}
