package cluster

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

func TestReadBarrierRetriesOnlyTransientReadRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	calls := 0
	if err := retryReadBarrier(ctx, func() error {
		calls++
		switch calls {
		case 1:
			return dragonboat.ErrShardNotInitialized
		case 2:
			return dragonboat.ErrShardNotReady
		default:
			return nil
		}
	}); err != nil || calls != 3 {
		t.Fatalf("恢复后屏障未完成: calls=%d err=%v", calls, err)
	}
	for _, terminal := range []error{dragonboat.ErrShardClosed, dragonboat.ErrShardNotFound, dragonboat.ErrTimeout, errors.New("storage failure")} {
		calls = 0
		err := retryReadBarrier(ctx, func() error { calls++; return terminal })
		if !errors.Is(err, terminal) || calls != 1 {
			t.Fatalf("永久/超时错误被重试: calls=%d err=%v", calls, err)
		}
	}
}

func TestReadBarrierRetryHonorsOriginalDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	calls := 0
	err := retryReadBarrier(ctx, func() error { calls++; return dragonboat.ErrShardNotReady })
	if !errors.Is(err, context.DeadlineExceeded) || calls == 0 {
		t.Fatalf("截止时间未保留: calls=%d err=%v", calls, err)
	}
	calls = 0
	err = retryReadBarrier(ctx, func() error { calls++; return nil })
	if !errors.Is(err, context.DeadlineExceeded) || calls != 0 {
		t.Fatalf("过期请求仍执行读取: calls=%d err=%v", calls, err)
	}
}

// CLU-319：应答丢了要再问，而补问既不能打断慢的那次，也不能带来新的失败。
func TestReadBarrierReissuesLostRequest(t *testing.T) {
	const every, limit = 20 * time.Millisecond, 5 * time.Second
	lost := func(ctx context.Context) error { <-ctx.Done(); return dragonboat.ErrTimeout }
	run := func(limit time.Duration, read func(ctx context.Context, call int32) error) (error, int32, time.Duration) {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		var calls atomic.Int32
		started := time.Now()
		_, err := reissueRead(ctx, every, func(ctx context.Context) (struct{}, error) { return struct{}{}, read(ctx, calls.Add(1)) })
		return err, calls.Load(), time.Since(started)
	}
	if err, calls, took := run(limit, func(ctx context.Context, call int32) error {
		if call == 1 {
			return lost(ctx)
		}
		return nil
	}); err != nil || calls < 2 || took > limit/2 {
		t.Fatalf("丢了一次就等满期限: err=%v calls=%d took=%s", err, calls, took)
	}
	if err, _, _ := run(limit, func(ctx context.Context, call int32) error {
		if call > 1 {
			return lost(ctx)
		}
		select {
		case <-time.After(4 * every):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}); err != nil {
		t.Fatalf("补问打断了较慢的第一次: %v", err)
	}
	if err, calls, _ := run(limit, func(ctx context.Context, call int32) error {
		if call > 1 {
			return dragonboat.ErrTimeoutTooSmall
		}
		time.Sleep(4 * every)
		return nil
	}); err != nil || calls < 2 {
		t.Fatalf("补问的失败盖过了第一次的成功: err=%v calls=%d", err, calls)
	}
	if err, calls, _ := run(limit, func(context.Context, int32) error { return dragonboat.ErrShardNotReady }); !errors.Is(err, dragonboat.ErrShardNotReady) || calls != 1 {
		t.Fatalf("明确拒绝没有原样返回: err=%v calls=%d", err, calls)
	}
	if err, _, took := run(5*every, func(ctx context.Context, _ int32) error { return lost(ctx) }); !errors.Is(err, dragonboat.ErrTimeout) || took > limit/2 {
		t.Fatalf("期限没有保留: err=%v took=%s", err, took)
	}
}

func TestServingReplicaRequiresRecoveredVotingIdentity(t *testing.T) {
	base := dragonboat.ShardInfo{ShardID: 16, ReplicaID: 3, LeaderID: 1}
	for _, tc := range []struct {
		name string
		edit func(*dragonboat.ShardInfo)
		want bool
	}{
		{"recovered", func(*dragonboat.ShardInfo) {}, true},
		{"opening", func(i *dragonboat.ShardInfo) { i.Pending = true }, false},
		{"promotion_not_replayed", func(i *dragonboat.ShardInfo) { i.IsNonVoting = true }, false},
		{"witness", func(i *dragonboat.ShardInfo) { i.IsWitness = true }, false},
		{"retired_identity", func(i *dragonboat.ShardInfo) { i.ReplicaID = 2 }, false},
		{"other_shard", func(i *dragonboat.ShardInfo) { i.ShardID = 17 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := base
			tc.edit(&info)
			if got := servingReplicaRecovered([]dragonboat.ShardInfo{info}, 16, 3); got != tc.want {
				t.Fatalf("已知 leader 时恢复判据错误: got=%t want=%t info=%+v", got, tc.want, info)
			}
		})
	}
	if servingReplicaRecovered(nil, 16, 3) {
		t.Fatal("缺失副本被标记为已恢复")
	}
}

// 直接调用库的线性一致读就没有补问，而漏掉一处没有任何现象，只会偶尔多等几秒。
func TestLinearizableReadsGoThroughReissue(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatal("没有读到源码", err)
	}
	entry := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		raw, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		n := strings.Count(string(raw), ".SyncRead(") + strings.Count(string(raw), ".SyncGetShardMembership(")
		if name == "readbarrier.go" {
			entry = n
		} else if n != 0 {
			t.Errorf("%s 直接发起了 %d 处线性一致读，应走 syncBarrier 或 syncMembership", name, n)
		}
	}
	if entry != 2 {
		t.Fatalf("入口处的调用数是 %d，期望 2：扫描锚点已失效", entry)
	}
}
