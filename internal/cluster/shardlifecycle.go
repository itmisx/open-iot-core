package cluster

import (
	"context"
	"errors"
	"io"

	"github.com/lni/dragonboat/v4"
	sm "github.com/lni/dragonboat/v4/statemachine"
)

func newShardMachine(opt ShardOptions, shard, replica uint64, fresh bool) *metaMachine {
	m := &metaMachine{appliedIndex: func() uint64 { return opt.AppliedIndex(shard) },
		snapshotTo:  func(w io.Writer) error { return opt.SnapshotTo(shard, w) },
		restoreFrom: func(r io.Reader) error { return opt.RestoreFrom(shard, r) }}
	if opt.PrepareReplica != nil {
		m.prepare = func() error { return opt.PrepareReplica(shard, replica, fresh) }
	}
	if opt.Apply != nil {
		m.apply = func(index uint64, data []byte) (uint64, error) { return opt.Apply(shard, index, data) }
	}
	if opt.ApplyBatch != nil {
		m.applyBatch = func(ents []ShardEntry) error { return opt.ApplyBatch(shard, ents) }
	}
	return m
}

func shardMachineFactory(opt ShardOptions, shard, replica uint64, fresh bool) sm.CreateOnDiskStateMachineFunc {
	return func(uint64, uint64) sm.IOnDiskStateMachine { return newShardMachine(opt, shard, replica, fresh) }
}

// ensureTargetReplica 只启动已提交目标中的本地 learner，不改变路由或就绪。
// 上层须提供来自权威记录的状态；没有物化身份准备回调时宁可拒绝启动。
// Prepare 在 Open 内运行，此时 Dragonboat 已保证同分片的旧实例卸载。
func (s *ShardGroup) ensureTargetReplica(ctx context.Context, state PlacementState, shard uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := state.Validate(); err != nil {
		return err
	}
	if s.transport == nil || s.replicaOptions == nil || state.Base != s.shardBase() || state.Count != s.count || state.Target == nil {
		return errors.New("cluster: learner 启动缺少匹配的迁移目标")
	}
	target, ok := state.Target[shard][s.transport.id]
	if !ok {
		return ErrNotMember
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.lifecycleClosed {
		return ErrClosed
	}
	if id := s.runningReplicas[shard]; id != 0 {
		if id != target.ID {
			return errors.New("cluster: 旧分片副本尚未停止")
		}
		return nil
	}
	if retired, err := replicaRetired(s.transport.dir, shard, target.ID); err != nil {
		return err
	} else if retired {
		return errors.New("cluster: 不能重新启动已退役的目标身份")
	}
	if s.replicaOptions.PrepareReplica == nil {
		return errors.New("cluster: learner 缺少物化副本身份准备回调")
	}
	if current, exists := state.Current[shard][s.transport.id]; exists && current.ID == target.ID {
		return errors.New("cluster: 既有副本须走恢复路径，不能按新 learner 初始化")
	}
	opt := *s.replicaOptions
	return s.startReplica(opt, shard, target.ID, nil, true, true, true)
}

// replicaBarrier 与业务路由分开：learner 尚未发布为可服务副本，也必须能
// 验证其真实 applied 状态。请求必须点名生命期，不能只问「这个分片活着吗」。
func (s *ShardGroup) replicaBarrier(ctx context.Context, shard, replica uint64) error {
	s.lifecycleMu.Lock()
	running := s.runningReplicas[shard]
	closed := s.lifecycleClosed
	s.lifecycleMu.Unlock()
	if closed {
		return ErrClosed
	}
	if replica == 0 || running != replica {
		return ErrNotMember
	}
	return syncBarrier(ctx, s.nh, shard)
}

// retireReplica 先向全部目标确认真实成员表已收敛，再停止旧本地实例。
// 不删除日志或物化数据；新生命期的原子初始化负责清理，便于故障诊断。
func (s *ShardGroup) retireReplica(ctx context.Context, state PlacementState, shard, replica uint64) error {
	if !state.RoutingTarget {
		return errMigrationHandoff
	}
	if _, keep := state.Target[shard][s.transport.id]; keep {
		return errors.New("cluster: 不能停止目标副本")
	}
	route := s.routingView()
	if !route.targetRouting || route.generation != state.Generation {
		return errMigrationHandoff
	}
	// 上一轮已经停掉的不再重做：退役记录只在当时的全量确认之后才落盘，而身份
	// 永久作废。整组能否提交仍由元数据 leader 每轮重新全量确认，不看这里。
	s.lifecycleMu.Lock()
	running := s.runningReplicas[shard]
	s.lifecycleMu.Unlock()
	if running != replica {
		if retired, err := replicaRetired(s.transport.dir, shard, replica); err != nil || retired {
			return err
		}
	}
	var checks []func(context.Context) error
	for node, r := range state.Target[shard] {
		checks = append(checks, func(ctx context.Context) error {
			return s.transport.controlReplica(ctx, node, state, shard, r.ID, "settled")
		})
	}
	if err := runPlacementTasks(ctx, checks); err != nil {
		return err
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.lifecycleClosed {
		return ErrClosed
	}
	running = s.runningReplicas[shard]
	if running == 0 {
		return persistReplicaRetired(s.transport.dir, shard, replica)
	}
	if running != replica {
		return errors.New("cluster: 退役请求身份与运行副本不符")
	}
	if err := persistReplicaRetired(s.transport.dir, shard, replica); err != nil {
		return err
	}
	if err := s.nh.StopReplica(shard, replica); err != nil && !errors.Is(err, dragonboat.ErrShardNotFound) {
		return err
	}
	delete(s.runningReplicas, shard)
	delete(s.replicaStarts, shard)
	return nil
}
