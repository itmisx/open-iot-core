package cluster

import (
	"context"
	"errors"
	"time"

	"github.com/lni/dragonboat/v4"
)

// ReadIndex 在启动重放/leader 交接期间可能被明确丢弃。读取无副作用，
// 可以在原截止时间内重试；不能把同样策略用于可能已经提交的写入。
func retryReadBarrier(ctx context.Context, read func() error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := read()
		if !errors.Is(err, dragonboat.ErrShardNotReady) && !errors.Is(err, dragonboat.ErrShardNotInitialized) {
			return err
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// readBarrierReissue 是一次读屏障多久没有回音就再问一次。正常应答是毫秒级的。
const readBarrierReissue = time.Second

// reissueRead 在原截止时间内反复发起同一次线性一致读，任何一次成功即为结果。
//
// ReadIndex 的请求与应答都是不重传的单条消息。对端重启之后，发送方手里的旧连接
// 要到下一次写入才发现已断，那一刻发往该地址的消息会被熔断器一起丢掉；只问一次
// 就会空等满整个期限，而本来再问一次几毫秒就有答案（CLU-319）。
//
// 重问时**不取消**之前的那次：应用落后较多时单次就要超过一秒，换成「逐次限时」
// 会让每一次都半途而废，永远等不到。补问只会让成功更早到来，不带来新的失败：
// 临近期限的补问会因剩余时间太短被库立即拒绝，那不代表第一次等不到结果。
func reissueRead[T any](ctx context.Context, every time.Duration, read func(context.Context) (T, error)) (T, error) {
	type outcome struct {
		value T
		err   error
	}
	var none T
	if err := ctx.Err(); err != nil {
		return none, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	first := make(chan outcome, 1)
	reissued := make(chan T, 1)
	go func() {
		value, err := read(ctx)
		first <- outcome{value, err}
	}()
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case got := <-first:
			return got.value, got.err
		case value := <-reissued:
			return value, nil
		case <-ticker.C:
			go func() {
				value, err := read(ctx)
				if err != nil {
					return
				}
				select {
				case reissued <- value:
				default: // 已经有一次成功在等着被取走。
				}
			}()
		}
	}
}

// syncBarrier 与 syncMembership 是本包里发起线性一致读的唯一入口：直接调用库的
// SyncRead 或 SyncGetShardMembership，就会漏掉上面的补问。
func syncBarrier(ctx context.Context, nh *dragonboat.NodeHost, shard uint64) error {
	_, err := reissueRead(ctx, readBarrierReissue, func(ctx context.Context) (any, error) {
		return nh.SyncRead(ctx, shard, barrierQuery{})
	})
	return err
}

func syncMembership(ctx context.Context, nh *dragonboat.NodeHost, shard uint64) (*dragonboat.Membership, error) {
	return reissueRead(ctx, readBarrierReissue, func(ctx context.Context) (*dragonboat.Membership, error) {
		return nh.SyncGetShardMembership(ctx, shard)
	})
}
