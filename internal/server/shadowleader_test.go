package server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/shadow"
)

func TestResolveShadowWriteLeader(t *testing.T) {
	t.Run("transient", func(t *testing.T) {
		calls := 0
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		node, err := resolveShadowWriteLeader(ctx, func() (cluster.NodeID, bool) {
			calls++
			return "a", calls == 2
		})
		if err != nil || node != "a" || calls != 2 {
			t.Fatal(node, err, calls)
		}
	})
	t.Run("expired", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := resolveShadowWriteLeader(ctx, func() (cluster.NodeID, bool) {
			t.Fatal("过期请求仍在寻址")
			return "a", true
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer cancel()
		_, err := resolveShadowWriteLeader(ctx, func() (cluster.NodeID, bool) { return "", false })
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	})
	t.Run("canceled during resolution", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, err := resolveShadowWriteLeader(ctx, func() (cluster.NodeID, bool) {
			cancel()
			return "a", true
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

// 只有「可证明未发送」才重发，而且耗尽预算后交出去的仍是那个结论。
func TestRetryUnsentShadowWrite(t *testing.T) {
	t.Run("rerouted", func(t *testing.T) {
		var reroutes atomic.Uint64
		calls := 0
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		result, err := retryUnsentShadowWrite(ctx, &reroutes, func() (*shadow.Result, error) {
			calls++
			if calls == 1 {
				return nil, cluster.ErrRequestUnsent
			}
			return &shadow.Result{Version: 5}, nil
		})
		if err != nil || result == nil || result.Version != 5 || calls != 2 || reroutes.Load() != 1 {
			t.Fatal(result, err, calls, reroutes.Load())
		}
	})
	t.Run("uncertain", func(t *testing.T) {
		var reroutes atomic.Uint64
		calls := 0
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		// 结果不确定的错误一次都不许重发：重放它就是重复写。
		_, err := retryUnsentShadowWrite(ctx, &reroutes, func() (*shadow.Result, error) {
			calls++
			return nil, cluster.ErrNoQuorum
		})
		if !errors.Is(err, cluster.ErrNoQuorum) || calls != 1 || reroutes.Load() != 0 {
			t.Fatal(err, calls, reroutes.Load())
		}
	})
	t.Run("budget", func(t *testing.T) {
		var reroutes atomic.Uint64
		calls := 0
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		// 预算耗尽时返回「未发送」而不是 ctx 超时：后者会把「确定没写」
		// 降级成「不知道有没有写」，调用方据此就不敢再发了。
		_, err := retryUnsentShadowWrite(ctx, &reroutes, func() (*shadow.Result, error) {
			calls++
			return nil, cluster.ErrRequestUnsent
		})
		if !errors.Is(err, cluster.ErrRequestUnsent) || calls < 2 {
			t.Fatal(err, calls, reroutes.Load())
		}
	})
}
