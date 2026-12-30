package cluster

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/lni/dragonboat/v4"
)

func TestShardProposalErrorOnlyDroppedIsSafeToResend(t *testing.T) {
	for _, err := range []error{dragonboat.ErrShardNotReady, fmt.Errorf("wrapped: %w", dragonboat.ErrShardNotReady)} {
		if got := shardProposalError(err); !errors.Is(got, ErrRequestUnsent) {
			t.Fatal(got)
		}
	}
	for _, err := range []error{dragonboat.ErrTimeout, context.DeadlineExceeded, dragonboat.ErrShardClosed, dragonboat.ErrRejected, errors.New("disk failure")} {
		got := shardProposalError(err)
		if errors.Is(got, ErrRequestUnsent) {
			t.Fatalf("不确定或其他失败被允许重发: %v", err)
		}
		if err == dragonboat.ErrTimeout && !errors.Is(got, ErrNoQuorum) {
			t.Fatalf("超时不可被当成可改投的非 leader 拒绝: %v", got)
		}
		if err != dragonboat.ErrTimeout && got != err {
			t.Fatalf("丢失原始错误: %v", got)
		}
	}
}
