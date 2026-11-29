package session

import (
	"errors"
	"github.com/itmisx/open-iot-core/internal/cluster"
	"sync"
	"sync/atomic"
	"testing"
)

func TestWaitingQueueLimitsAreAtomic(t *testing.T) {
	r := NewRuntime(&State{Epoch: 1}, nil, 32)
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r.PushQueuedBounded(1, QueuedMsg{Payload: []byte("x")}, 5) == nil {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 5 || len(r.QueuedSnapshot()) != 5 {
		t.Fatalf("accepted=%d queue=%d", accepted.Load(), len(r.QueuedSnapshot()))
	}
	big := NewRuntime(&State{Epoch: 1}, nil, 32)
	if err := big.PushQueued(1, QueuedMsg{Payload: make([]byte, MaxQueuedBytes)}); !errors.Is(err, ErrQueuedFull) {
		t.Fatalf("oversized payload: %v", err)
	}
}

func TestNodeQueueBudgetReleasedOnDrainAndClose(t *testing.T) {
	budget := NewQueueBudget(260)
	a := NewRuntime(&State{Epoch: 1}, nil, 32)
	b := NewRuntime(&State{Epoch: 1}, nil, 32)
	for _, r := range []*Runtime{a, b} {
		if err := r.BindQueueBudget(budget); err != nil {
			t.Fatal(err)
		}
	}
	m := QueuedMsg{Payload: []byte("x")}
	if err := a.PushQueued(1, m); err != nil {
		t.Fatal(err)
	}
	if err := b.PushQueued(1, m); err != nil {
		t.Fatal(err)
	}
	if err := a.PushQueued(1, m); !errors.Is(err, ErrQueuedFull) {
		t.Fatalf("aggregate budget: %v", err)
	}
	a.PopQueued(1)
	if err := b.PushQueued(1, m); err != nil {
		t.Fatal(err)
	}
	b.Close(1, cluster.EvictAdministrative)
	b.Close(1, cluster.EvictAdministrative)
	if budget.Used() != 0 {
		t.Fatalf("leaked budget %d", budget.Used())
	}
	if err := b.PushQueued(1, m); !errors.Is(err, ErrDetached) {
		t.Fatalf("closed runtime accepted message: %v", err)
	}
}

func TestTakeoverTransfersQueueBudgetWithoutDoubleCharge(t *testing.T) {
	budget := NewQueueBudget(129)
	old := NewRuntime(&State{Epoch: 1}, nil, 32)
	next := NewRuntime(&State{Epoch: 2}, nil, 32)
	if err := old.BindQueueBudget(budget); err != nil {
		t.Fatal(err)
	}
	if err := next.BindQueueBudget(budget); err != nil {
		t.Fatal(err)
	}
	if err := old.PushQueued(1, QueuedMsg{Payload: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if err := next.AdoptQueued(2, old); err != nil {
		t.Fatal(err)
	}
	old.Close(1, cluster.EvictAdministrative)
	if budget.Used() != 129 || len(next.QueuedSnapshot()) != 1 {
		t.Fatalf("handoff budget=%d", budget.Used())
	}
	next.PopQueued(2)
	if budget.Used() != 0 {
		t.Fatalf("leaked handoff budget=%d", budget.Used())
	}
}

func TestRestoredQueueLimitsIncludeAllGroups(t *testing.T) {
	one := []QueuedMsg{{Topic: "t", Payload: []byte("m")}}
	if err := CheckQueuedLimit(2, one, one); err != nil {
		t.Fatal(err)
	}
	if err := CheckQueuedLimit(1, one, one); !errors.Is(err, ErrQueuedFull) {
		t.Fatalf("split count limit: %v", err)
	}
	large := []QueuedMsg{{Payload: make([]byte, MaxQueuedBytes/2)}}
	if err := CheckQueuedLimit(100, large, large); !errors.Is(err, ErrQueuedFull) {
		t.Fatalf("split byte limit: %v", err)
	}
}

// TestQueuedBytesInvariantSurvivesBindAndAdopt 钉住 Runtime.queuedBytes 的
// 不变量：它恒等于 state.Queued 里每条 queuedBytes(m) 之和。
//
// 这条测试的由来：queuedBytes 与「已向节点预算 reserve 的量」原先是两个
// 字段，而 BindQueueBudget 与 AdoptQueued 都只更新了后者。于是**恢复重连
// 与本地接管这两条主路径上，每会话 16 MiB 的上限完全不生效**——字段停在
// 0，而队列里已经有恢复或接管来的消息。两处都没有任何测试覆盖，所以它在
// 两轮评审之间一直是绿的。合成一个字段之后，预算占用与每会话上限读的是
// 同一个数，这一条断言因此同时钉住两者。
func TestQueuedBytesInvariantSurvivesBindAndAdopt(t *testing.T) {
	budget := NewQueueBudget(1 << 20)
	msg := QueuedMsg{Topic: "t", Payload: make([]byte, 4096), QoS: 1}
	want := int64(queuedBytes(msg))

	// 恢复重连：队列由 NewRuntime 带进来，绑定预算时必须按它的实际大小记账。
	restored := NewRuntime(&State{ClientID: "c", Epoch: 1, Queued: []QueuedMsg{msg}}, nil, 8)
	if err := restored.BindQueueBudget(budget); err != nil {
		t.Fatalf("绑定预算: %v", err)
	}
	if got := budget.Used(); got != want {
		t.Fatalf("绑定后预算占用 = %d，期望 %d；为 0 说明恢复回来的队列没被记账", got, want)
	}

	// 本地接管：队列与它的记账一起转移，总占用不变（不是重算、也不是清零）。
	taker := NewRuntime(&State{ClientID: "c", Epoch: 1}, nil, 8)
	if err := taker.AdoptQueued(1, restored); err != nil {
		t.Fatalf("接管队列: %v", err)
	}
	if got := budget.Used(); got != want {
		t.Fatalf("接管后预算占用 = %d，期望仍是 %d（转移而不是重算）", got, want)
	}
	if n := len(taker.QueuedSnapshot()); n != 1 {
		t.Fatalf("接管后队列条数 = %d，期望 1", n)
	}

	// 旧运行时已经把占用交出去了，它关闭时不得再还一遍——还了就是负记账，
	// 下一个会话会拿到比实际更多的预算。
	if err := restored.Close(0, cluster.EvictTakenOver); err != nil {
		t.Fatalf("关闭旧运行时: %v", err)
	}
	if got := budget.Used(); got != want {
		t.Fatalf("旧运行时关闭后预算占用 = %d，期望 %d（它已交出占用）", got, want)
	}

	// 排空之后归零：Pop 一条就还一条。
	if _, ok := taker.PopQueued(1); !ok {
		t.Fatal("接管来的队列取不出消息")
	}
	if got := budget.Used(); got != 0 {
		t.Fatalf("排空后预算占用 = %d，期望 0", got)
	}
}

// TestPerSessionByteLimitSurvivesAdopt 检验接管之后**每会话**字节上限仍然
// 生效。
//
// 为什么单独一条：上面那条只靠预算占用做断言，而漏转移 queuedBytes 时
// 「Pop 一条还一条」恰好把错误记账抵消回去——预算那几条断言全部通过，
// 测试绿，而真正坏掉的是每会话上限（字段停在 0，于是按空队列判）。这是
// §6.10 那句「先把实现改坏，确认它真的会失败」救回来的一条：第一版写完
// 跑反向验证，两个 bug 里只有一个让它红。
func TestPerSessionByteLimitSurvivesAdopt(t *testing.T) {
	// 预算给得足够大，这样拦下来的一定是每会话上限而不是节点预算。
	budget := NewQueueBudget(1 << 30)
	nearFull := QueuedMsg{Topic: "t", Payload: make([]byte, MaxQueuedBytes-4096), QoS: 1}

	prev := NewRuntime(&State{ClientID: "c", Epoch: 1, Queued: []QueuedMsg{nearFull}}, nil, 8)
	if err := prev.BindQueueBudget(budget); err != nil {
		t.Fatalf("绑定预算: %v", err)
	}
	taker := NewRuntime(&State{ClientID: "c", Epoch: 1}, nil, 8)
	if err := taker.AdoptQueued(1, prev); err != nil {
		t.Fatalf("接管队列: %v", err)
	}

	// 队列已经接近 16 MiB，再塞 8 KiB 必须被拒。
	err := taker.PushQueuedBounded(1, QueuedMsg{Topic: "t", Payload: make([]byte, 8192), QoS: 1}, 100)
	if !errors.Is(err, ErrQueuedFull) {
		t.Fatalf("接管后每会话字节上限失效: %v；接管没有把队列的字节记账一起转过来", err)
	}
	// 反过来确认拦的不是「队列非空就拒」：排空之后同一条要进得去。
	if _, ok := taker.PopQueued(1); !ok {
		t.Fatal("接管来的队列取不出消息")
	}
	if err := taker.PushQueuedBounded(1, QueuedMsg{Topic: "t", Payload: make([]byte, 8192), QoS: 1}, 100); err != nil {
		t.Fatalf("排空之后仍然拒绝入队: %v", err)
	}
}
