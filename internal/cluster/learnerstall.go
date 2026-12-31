package cluster

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lni/dragonboat/v4"
	pb "github.com/lni/dragonboat/v4/raftpb"
)

// 非投票成员收不到心跳时的恢复（CLU-330）。
//
// 副本从 2 缩到 1 的那一刻，leader 若还有一笔线性一致读没有得到确认，那笔读会
// 永远留在队列里：能确认它的投票成员已经没有了，而单副本之后的新读不再经过队列。
// dragonboat 在队列非空时只给投票成员发心跳，于是之后加入的非投票成员收不到任何
// 心跳；首条日志又常因它尚未启动而丢失，从此再没有消息，迁移永久停住。
//
// 队列只在重新当选时清空，库也没有别的公开入口，所以由 leader 自己发现「有非投票
// 成员，却连续数秒没有给它发过心跳」，重启一次本地副本。此时它是唯一的投票成员，
// 重启后必然由它自己再次当选，已提交的日志都在本地，代价是该分片约一个选举超时
// 不可写。

// learnerStallTicks 是连续多少个周期没有心跳才判定停住。一个周期约等于十次心跳。
const learnerStallTicks = 3

type learnerKey struct{ shard, replica uint64 }

// heartbeatTrace 记录最近一个周期里真正写出过哪些心跳，以及哪些地址最近一次没写通。
//
// 后者用来区分「没有生成心跳」与「对端不可达」：对端宕机时库的熔断器同样会让心跳
// 停在传输层之前，那种情况重启 leader 毫无用处，只会平白停写。
type heartbeatTrace struct {
	mu     sync.Mutex
	sent   map[learnerKey]struct{}
	failed map[string]struct{}
}

func (h *heartbeatTrace) wrote(target string, batch pb.MessageBatch) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.failed, target)
	for i := range batch.Requests {
		if m := &batch.Requests[i]; m.Type == pb.Heartbeat {
			if h.sent == nil {
				h.sent = make(map[learnerKey]struct{})
			}
			h.sent[learnerKey{m.ShardID, m.To}] = struct{}{}
		}
	}
}

func (h *heartbeatTrace) unreachable(target string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failed == nil {
		h.failed = make(map[string]struct{})
	}
	h.failed[target] = struct{}{}
}

func (h *heartbeatTrace) reachable(target string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, bad := h.failed[target]
	return !bad
}

func (h *heartbeatTrace) take() map[learnerKey]struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	sent := h.sent
	h.sent = nil
	return sent
}

// probe 主动拨一次，证明地址现在可达。只在它上次没写通时才需要：心跳本来就没有
// 生成的话，不会有别的流量来更新这个判断。
func (t *dragonTransport) probe(target string) {
	c, err := t.open(target, streamMessages)
	if err != nil {
		return
	}
	c.Close()
	t.trace.mu.Lock()
	delete(t.trace.failed, target)
	t.trace.mu.Unlock()
}

type learnerWatch struct {
	version  uint64 // 成员版本；变了就重新读成员表、重新计数
	learners map[uint64]string
	silent   int
}

// watchLearners 在 NodeHost 关闭前一直运行，覆盖元数据组与全部数据分片。
func (g *dragonGroup) watchLearners(ctx context.Context, every time.Duration, transport *dragonTransport) {
	watched := make(map[uint64]*learnerWatch)
	// 同一成员版本只重启一次：再发生就不是这个原因，反复重启等于反复停写。
	// 单独记，因为重启期间会短暂失去 leader，watched 里的条目随之清掉。
	restarted := make(map[uint64]uint64)
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		sent := transport.trace.take()
		info := g.nh.GetNodeHostInfo(dragonboat.NodeHostInfoOption{SkipLogInfo: true})
		if info == nil {
			return
		}
		for _, shard := range info.ShardInfoList {
			// 还有别的投票成员时，它的心跳应答会确认并清掉排队的读。
			if shard.Pending || shard.LeaderID != shard.ReplicaID || len(shard.Replicas) != 1 {
				delete(watched, shard.ShardID)
				continue
			}
			w := watched[shard.ShardID]
			if w == nil || w.version != shard.ConfigChangeIndex {
				readCtx, cancel := context.WithTimeout(ctx, every)
				ms, err := syncMembership(readCtx, g.nh, shard.ShardID)
				cancel()
				if err != nil {
					continue
				}
				w = &learnerWatch{version: ms.ConfigChangeID, learners: ms.NonVotings}
				watched[shard.ShardID] = w
				continue
			}
			if restarted[shard.ShardID] == w.version || !w.stalled(transport, shard.ShardID, sent) {
				continue
			}
			restarted[shard.ShardID] = w.version
			// 失败只会是正在关闭或该副本已退役，两者都不必再管。
			_ = g.restartReplica(ctx, shard.ShardID, shard.ReplicaID)
		}
	}
}

// stalled 记下这一周期的观察，报告是否已连续多个周期没有给可达的非投票成员发过心跳。
func (w *learnerWatch) stalled(transport *dragonTransport, shard uint64, sent map[learnerKey]struct{}) bool {
	silent := false
	for replica, addr := range w.learners {
		if _, ok := sent[learnerKey{shard, replica}]; ok {
			// 心跳是对全部非投票成员一起发的，有一个收到就没有停住。
			w.silent = 0
			return false
		}
		if !transport.trace.reachable(addr) {
			transport.probe(addr)
			continue
		}
		silent = true
	}
	if !silent {
		w.silent = 0
		return false
	}
	w.silent++
	return w.silent >= learnerStallTicks
}

func (g *dragonGroup) restartReplica(ctx context.Context, shard, replica uint64) error {
	if shard == metaShardID {
		return restartLocalReplica(ctx, func() error { return g.nh.StopReplica(shard, replica) }, g.startMeta)
	}
	if g.restartShard == nil {
		return ErrNotMember
	}
	return g.restartShard(ctx, shard, replica)
}

// restartLocalReplica 停掉再启动同一个副本。停止是异步的，执行引擎完全卸载之前
// 启动会得到 ErrShardAlreadyExist；必须一直试到成功、关闭或副本已退役，半途放弃
// 等于让这个分片从此没有副本。
func restartLocalReplica(ctx context.Context, stop, start func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := stop(); err != nil {
		return err
	}
	for {
		err := start()
		if err == nil || errors.Is(err, ErrClosed) || errors.Is(err, ErrNotMember) || errors.Is(err, dragonboat.ErrClosed) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// restartReplica 重启本地仍在运行的那个副本。启动参数沿用首次启动时的那一份：
// 库会校验落盘的 bootstrap 信息，换一套参数会被拒绝。
func (s *ShardGroup) restartReplica(ctx context.Context, shard, replica uint64) error {
	guarded := func(run func() error) func() error {
		return func() error {
			// 逐次加锁而不是全程持有：等待卸载期间不能挡住关闭与退役。
			s.lifecycleMu.Lock()
			defer s.lifecycleMu.Unlock()
			if s.lifecycleClosed {
				return ErrClosed
			}
			if s.runningReplicas[shard] != replica || s.replicaStarts[shard] == nil {
				return ErrNotMember
			}
			return run()
		}
	}
	return restartLocalReplica(ctx,
		guarded(func() error { return s.nh.StopReplica(shard, replica) }),
		guarded(func() error { return s.replicaStarts[shard]() }))
}

// startReplica 启动本地副本并记下启动方式，供 restartReplica 使用。调用方须持有
// lifecycleMu，或处在分片组尚未发布的装配阶段。
//
// 重启时 fresh 恒为假：那时身份已经绑定，不得再走新生命期的清理。
func (s *ShardGroup) startReplica(opt ShardOptions, shard, replica uint64, initial map[uint64]dragonboat.Target, join, fresh, nonVoting bool) error {
	start := func(fresh bool) error {
		return s.nh.StartOnDiskReplica(initial, join, shardMachineFactory(opt, shard, replica, fresh),
			shardReplicaConfig(s.nh, shard, replica, nonVoting))
	}
	if err := start(fresh); err != nil {
		return err
	}
	s.runningReplicas[shard] = replica
	s.replicaStarts[shard] = func() error { return start(false) }
	return nil
}
