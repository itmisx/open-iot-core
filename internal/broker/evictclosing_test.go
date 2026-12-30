package broker

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

// 连接自己已经在关、正停在会话落盘里时再被驱逐，DISCONNECT 仍须发出且只发
// 一次（MQTT-166）。
//
// 优雅关闭天然制造这个形状：上下文先取消，刚醒来的读协程自己走进 close，
// 随后 Broker.Close 才逐条驱逐。集群下落盘是一次复制往返，窗口有几十毫秒，
// 而这里用落盘钩子把它撑开成确定的——靠时序去碰的话，几乎总是全绿。
func TestEvictDuringPersistStillSendsDisconnect(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, done := r.dialCtx(ctx, ConnInfo{})
	if ack := c.connect("dev-closing", false); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}

	saving, release := make(chan struct{}), make(chan struct{})
	var entered, released sync.Once
	unblock := func() { released.Do(func() { close(release) }) }
	defer unblock()
	r.sessFault.armSaveHook(func(string) {
		entered.Do(func() { close(saving) })
		<-release
	})
	cancel()
	c.send(&packet.Pingreq{}) // 读循环要醒一次才会看见上下文已取消
	select {
	case <-saving:
	case <-time.After(testPatience):
		t.Fatal("读协程没有走到会话落盘")
	}

	// 落盘还停着：驱逐不得等它，也不得只把套接字一关了之。
	if err := r.b.Close(); err != nil {
		t.Fatal(err)
	}
	var codes []reason.Code
	for {
		if err := c.nc.SetReadDeadline(time.Now().Add(testPatience)); err != nil { // contract:allow-time-now 测试超时
			t.Fatal(err)
		}
		p, err := c.recv()
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				t.Fatal("驱逐之后连接没有关闭")
			}
			break
		}
		if d, ok := p.(*packet.Disconnect); ok {
			codes = append(codes, d.Code)
		}
	}
	if len(codes) != 1 || codes[0] != reason.ServerShuttingDown {
		t.Errorf("收到的 DISCONNECT 原因码 = %v，期望恰好一个 0x8B", codes)
	}
	unblock()
	select {
	case <-done:
	case <-time.After(testPatience):
		t.Fatal("落盘放行之后连接没有收尾")
	}
}

// 另一方正在写 DISCONNECT 时，后来的驱逐既不得等它，也不得先把套接字关掉。
func TestEvictLeavesSocketToDisconnectWriter(t *testing.T) {
	r := newPolicyRig(t, policyFull, nil)
	c := r.dial(ConnInfo{})
	c.connect("dev-writing", true)
	target := r.b.lookup("dev-writing")

	st := target.retryState()
	st.disconnectMu.Lock() // 充当正在写出的那一方
	target.evict(reason.ServerShuttingDown, cluster.EvictAdministrative)
	c.send(&packet.Pingreq{})
	c.expect(packet.PINGRESP) // 套接字还开着
	st.disconnectMu.Unlock()
}
