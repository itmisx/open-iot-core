package session

import (
	"errors"
	"github.com/itmisx/open-iot-core/internal/cluster"
	"testing"
)

func TestInboundQoS2State(t *testing.T) {
	r := NewRuntime(&State{Epoch: 1}, nil, 1)
	if r.HasInbound(7) || r.RemoveInbound(1, 7) {
		t.Fatal("空状态命中")
	}
	if _, err := r.AddInbound(2, 7); !errors.Is(err, cluster.ErrStaleEpoch) {
		t.Fatal("未校验 epoch")
	}
	if added, err := r.AddInbound(1, 7); err != nil || !added {
		t.Fatalf("首次登记 added=%v err=%v", added, err)
	}
	// 重复登记必须报 added=false：调用方按它决定占不占第二份入站额度。
	if added, err := r.AddInbound(1, 7); err != nil || added {
		t.Fatalf("重复登记 added=%v err=%v", added, err)
	}
	if !r.HasInbound(7) || len(r.InboundSnapshot()) != 1 {
		t.Fatal("去重记录不幂等")
	}
	snapshot := r.InboundSnapshot()
	snapshot[0] = 8
	if !r.HasInbound(7) {
		t.Fatal("快照共享底层切片")
	}
	if r.RemoveInbound(2, 7) {
		t.Fatal("陈旧 epoch 删除成功")
	}
	if err := r.ReplaceInbound(2, []uint16{8}); !errors.Is(err, cluster.ErrStaleEpoch) {
		t.Fatal(err)
	}
	if err := r.ReplaceInbound(1, []uint16{8, 9}); err != nil {
		t.Fatal(err)
	}
	if !r.RemoveInbound(1, 9) || r.HasInbound(9) || !r.HasInbound(8) {
		t.Fatal("删除错误")
	}
}

func TestAdoptInboundReplacesLoadedState(t *testing.T) {
	prev := NewRuntime(&State{Epoch: 1, InboundUnacked: []uint16{7, 8},
		InboundPending: []InboundPublish{{PacketID: 8, Message: QueuedMsg{
			Topic: "pending", Payload: []byte("original"), Props: []byte{1}, SubIDs: []uint32{2}}}}}, nil, 1)
	next := NewRuntime(&State{Epoch: 2, InboundUnacked: []uint16{7, 9},
		InboundPending: []InboundPublish{{PacketID: 7}, {PacketID: 9}}}, nil, 1)
	if err := next.AdoptInbound(1, prev); !errors.Is(err, cluster.ErrStaleEpoch) {
		t.Fatalf("stale takeover accepted: %v", err)
	}
	if !next.HasInbound(9) {
		t.Fatal("stale takeover changed destination")
	}
	if err := next.AdoptInbound(2, prev); err != nil {
		t.Fatal(err)
	}
	if !next.HasInbound(7) || !next.HasInbound(8) || next.HasInbound(9) {
		t.Fatal("inbound IDs were merged instead of replaced")
	}
	if _, ok := next.PendingInbound(7); ok {
		t.Fatal("completed publish resurrected")
	}
	if _, ok := next.PendingInbound(9); ok {
		t.Fatal("removed publish resurrected")
	}
	// Mutating the old runtime must not change the adopted payload or properties.
	prev.mu.Lock()
	prev.state.InboundUnacked[0] = 10
	prev.state.InboundPending[0].Message.Payload[0] = 'X'
	prev.state.InboundPending[0].Message.Props[0] = 3
	prev.state.InboundPending[0].Message.SubIDs[0] = 4
	prev.mu.Unlock()
	m, ok := next.PendingInbound(8)
	if !ok || string(m.Payload) != "original" || m.Props[0] != 1 || m.SubIDs[0] != 2 || !next.HasInbound(7) {
		t.Fatalf("adopted state aliases old runtime: %+v", m)
	}
	prev.CompleteInbound(1, 8)
	if err := next.AdoptInbound(2, prev); err != nil {
		t.Fatal(err)
	}
	if _, ok := next.PendingInbound(8); ok {
		t.Fatal("empty pending snapshot did not clear destination")
	}
	if err := next.AdoptInbound(2, next); err != nil || !next.HasInbound(8) {
		t.Fatalf("self adoption changed state: %v", err)
	}
}

func TestPendingInboundAcceptanceSnapshots(t *testing.T) {
	r := NewRuntime(&State{Epoch: 1}, nil, 1)
	msg := QueuedMsg{Topic: "t", Payload: []byte("original"), Props: []byte{1}, SubIDs: []uint32{2}}
	if _, err := r.AddPendingInbound(2, 7, msg); !errors.Is(err, cluster.ErrStaleEpoch) {
		t.Fatalf("stale acceptance: %v", err)
	}
	if added, err := r.AddPendingInbound(1, 7, msg); err != nil || !added {
		t.Fatalf("acceptance: %v %v", added, err)
	}
	msg.Payload[0] = 'X'
	msg.Props[0] = 3
	msg.SubIDs[0] = 4
	if added, err := r.AddPendingInbound(1, 7, msg); err != nil || added {
		t.Fatalf("duplicate acceptance: %v %v", added, err)
	}
	got, _ := r.PendingInbound(7)
	if string(got.Payload) != "original" || got.Props[0] != 1 || got.SubIDs[0] != 2 {
		t.Fatalf("acceptance aliased or replaced original: %+v", got)
	}
	r.RemoveInbound(1, 7)
	// Check the same snapshots used by persistence and takeover while acceptance
	// races with them. Every visible marker must have its resumable payload.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 10000; i++ {
			r.AddPendingInbound(1, 7, msg)
			r.RemoveInbound(1, 7)
		}
	}()
	for {
		st := r.CloneState()
		if len(st.InboundUnacked) != len(st.InboundPending) {
			<-done
			t.Fatalf("incomplete acceptance snapshot: %+v", st)
		}
		select {
		case <-done:
			return
		default:
		}
	}
}
