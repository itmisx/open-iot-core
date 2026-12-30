package cluster

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlacementChecksBoundedAndFresh(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan struct{}, 16)
	release := make(chan struct{})
	var calls [16]atomic.Int32
	checks := make([]func(context.Context) error, len(calls))
	for i := range checks {
		checks[i] = func(ctx context.Context) error {
			calls[i].Add(1)
			started <- struct{}{}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	done := make(chan error, 1)
	go func() { done <- runPlacementTasks(ctx, checks) }()
	for i := 0; i < 4; i++ {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("独立检查未并发启动")
		}
	}
	select {
	case <-started:
		t.Fatal("超过并发上限")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for len(started) > 0 {
		<-started
	}
	if err := runPlacementTasks(ctx, checks); err != nil {
		t.Fatal(err)
	}
	for i := range calls {
		if calls[i].Load() != 2 {
			t.Fatalf("检查%d跳过新鲜确认", i)
		}
	}
}

func TestPlacementChecksFailureCancelsAndJoins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	failure := errors.New("目标拒绝确认")
	entered := make(chan struct{})
	var exited atomic.Bool
	checks := []func(context.Context) error{
		func(ctx context.Context) error {
			select {
			case <-entered:
				return failure
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		func(ctx context.Context) error { close(entered); <-ctx.Done(); exited.Store(true); return ctx.Err() },
	}
	if err := runPlacementTasks(ctx, checks); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if !exited.Load() {
		t.Fatal("返回后仍有确认协程")
	}
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	if err := runPlacementTasks(cancelled, []func(context.Context) error{func(context.Context) error { t.Error("取消后仍执行检查"); return nil }}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// 期限约束每一项而不是整批（CLU-318）：整批耗时超过单项期限时仍须走完，
// 否则规模一大或机器一慢，每轮都在快做完时作废，交接永远提交不了。
func TestPlacementChecksTimeoutIsPerCheck(t *testing.T) {
	const each = 200 * time.Millisecond
	var ran atomic.Int32
	checks := make([]func(context.Context) error, 40)
	for i := range checks {
		checks[i] = func(ctx context.Context) error {
			select {
			case <-time.After(each / 4):
				ran.Add(1)
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	// 40 项、每批 4 项、每项 50ms：整批至少 500ms，是单项期限的两倍半。
	if err := runPlacementTasksWithin(context.Background(), each, checks); err != nil {
		t.Fatal("整批被单项期限取消", err)
	}
	if got := ran.Load(); got != int32(len(checks)) {
		t.Fatalf("只确认了 %d/%d 项", got, len(checks))
	}
	// 反过来，不应答的那一项必须在自己的期限内中止整批，而不是等外层。
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stuck := append([]func(context.Context) error{func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}}, checks...)
	if err := runPlacementTasksWithin(ctx, each, stuck); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("不应答的对端没有中止整批", err)
	}
	if ctx.Err() != nil {
		t.Fatal("等到了外层期限才中止")
	}
}
