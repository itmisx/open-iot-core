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
