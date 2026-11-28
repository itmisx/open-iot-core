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
