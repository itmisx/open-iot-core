package broker

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/session"
)

// TestFinalAckSkipsCheckpointAlreadyCovered 钉住 MQTT-162 的两半。
//
// 在途窗口满时，一条消息此前要三次会话写入：压回待发队列一次
// （pushQueued）、腾出窗口后投递一次（promoteQueued）、确认一次。而第三次
// 是**纯冗余**——会话写入是整份状态，promoteQueued 那次写的快照取在移除
// 之后，里面已经没有这条在途记录了。实测这一栏的天花板就是「每条消息几次
// 写入 × 单次写入耗时」（集群下单次约 168 ms），所以少一次就是少三分之一。
//
// 两半都要钉，而且方向相反：
//
//   - **被覆盖时不要再写**：前两次确认各自只应产生一次写入（promoteQueued
//     投下一条那次），不是两次。退回无条件落盘它就红。
//   - **没被覆盖时必须写**：最后一次确认后面没有东西可投，于是没有任何级联
//     写入覆盖它，这一次**必须**自己写——否则存储里永久留着一条已经确认过
//     的在途记录，重连时重投一遍。把判定写成「一律视为已覆盖」它就红。
//
// 只钉第一半是不够的，而且危险：那一半单独成立的最省事实现正是「永远不
// 写」，而它在功能上几乎看不出来（QoS 1 允许重复投递），要到重连才显形。
func TestFinalAckSkipsCheckpointAlreadyCovered(t *testing.T) {
	r := newPolicyRig(t, policyFull, map[quota.ID]int{
		// 窗口取 1，于是第二、三条必然进在线积压，确认才会触发
		// promoteQueued 真的投一条出去——那正是「覆盖」发生的条件。
		quota.OutboundInflight: 1,
		quota.QueuedPerSession: 4,
	})
	sub := r.dial(ConnInfo{})
	sub.connect("cov-sub", false)
	sub.subscribe("cov/x", packet.QoS1)

	var writes atomic.Int64
	r.sessFault.armSaveHook(func(clientID string) {
		if clientID == "cov-sub" {
			writes.Add(1)
		}
	})
	t.Cleanup(func() { r.sessFault.armSaveHook(nil) })

	load := func() *session.State {
		t.Helper()
		st, ok, err := r.sess.Load(context.Background(), "cov-sub")
		if err != nil || !ok {
			t.Fatalf("load: %v %v", ok, err)
		}
		return st
	}

	pub := r.dial(ConnInfo{})
	pub.connect("cov-pub", true)
	for _, body := range []string{"m1", "m2", "m3"} {
		pub.publish("cov/x", body, packet.QoS1, false)
	}
	first := recvPublish(sub)

	// 前两次确认：每次都应当恰好一次写入（投下一条那次），而确认自己不写。
	ids := []uint16{first.PacketID}
	for i := range 2 {
		writes.Store(0)
		sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: ids[i]})
		next := recvPublish(sub)
		ids = append(ids, next.PacketID)
		syncConn(sub)
		if n := writes.Load(); n != 1 {
			t.Fatalf("第 %d 次确认产生了 %d 次会话写入，期望 1（投递那一次）"+
				"——确认自己那一次是冗余的，见 MQTT-162", i+1, n)
		}
		// 覆盖是真覆盖：存储里不得还留着刚确认掉的那条。
		st := load()
		for _, m := range st.Inflight {
			if m.PacketID == ids[i] {
				t.Fatalf("第 %d 次确认跳过了落盘，而存储里那条在途记录还在：%+v",
					i+1, st.Inflight)
			}
		}
	}

	// 最后一次确认：没有下一条可投，没有任何级联写入，所以它必须自己写。
	writes.Store(0)
	sub.send(&packet.Ack{Kind: packet.PUBACK, PacketID: ids[2]})
	syncConn(sub)
	if n := writes.Load(); n != 1 {
		t.Fatalf("最后一次确认产生了 %d 次会话写入，期望 1——"+
			"后面没有东西可投，这一次没人替它落盘", n)
	}
	if st := load(); len(st.Inflight) != 0 || len(st.PendingQueued) != 0 {
		t.Fatalf("三条都确认完了，存储里却还有残留：%+v", st)
	}
}
