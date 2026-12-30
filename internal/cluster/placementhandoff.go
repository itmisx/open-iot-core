package cluster

import (
	"context"
	"errors"
	"sync"
	"time"
)

// targetReplicaReady 同时验证正式投票身份与本地读屏障。仅有可读 learner
// 不能作为发布路由的依据；额外旧副本允许保留到交接结束。
func (s *ShardGroup) targetReplicaReady(ctx context.Context, state PlacementState, shard, replica uint64) error {
	membership, err := syncMembership(ctx, s.nh, shard)
	if err != nil {
		return err
	}
	for _, r := range state.Target[shard] {
		if membership.Nodes[r.ID] != r.Address {
			return errors.New("cluster: 目标副本尚未全部提升")
		}
	}
	leader, _, ready, err := s.nh.GetLeaderID(shard)
	if err != nil {
		return err
	}
	retained := false
	for _, r := range state.Target[shard] {
		retained = retained || r.ID == leader
	}
	if !ready || !retained {
		return errors.New("cluster: 目标副本尚未接管 leader")
	}
	return s.replicaBarrier(ctx, shard, replica)
}

func (s *ShardGroup) installTargetRouting(ctx context.Context, state PlacementState) error {
	if !state.RoutingTarget || state.Target == nil {
		return errors.New("cluster: 路由交接尚未提交")
	}
	local := s.transport.id
	admitted := false
	var checks []func(context.Context) error
	for shard, members := range state.Target {
		r, exists := members[local]
		if !exists {
			continue
		}
		admitted = true
		checks = append(checks, func(ctx context.Context) error { return s.replicaBarrier(ctx, shard, r.ID) })
	}
	if err := runPlacementTasks(ctx, checks); err != nil {
		return err
	}
	route, err := routingSnapshotForState(state, local, true)
	if err != nil {
		return err
	}
	route.awaitingPlacement = !admitted
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.lifecycleClosed {
		return ErrClosed
	}
	previous := s.routing.Load()
	if previous != nil && previous.generation > state.Generation {
		return errors.New("cluster: 拒绝回退路由代数")
	}
	// 同代重试不要清空已经学习到的 leader 缓存。
	if previous != nil && previous.generation == state.Generation && previous.targetRouting {
		return nil
	}
	route.targetRouting = true
	s.routing.Store(route)
	return nil
}

// TargetsReady 由控制面在提交路由阶段前调用；每个分片的每个目标都要回答。
func (s *ShardGroup) TargetsReady(ctx context.Context, state PlacementState) error {
	if err := state.Validate(); err != nil {
		return err
	}
	if state.Target == nil {
		return errors.New("cluster: 没有待验证目标")
	}
	var checks []func(context.Context) error
	for shard, members := range state.Target {
		for node, r := range members {
			checks = append(checks, func(ctx context.Context) error {
				return s.transport.controlReplica(ctx, node, state, shard, r.ID, "ready")
			})
		}
	}
	return runPlacementTasks(ctx, checks)
}

// ConfirmRouting 每次删除前重新向所有控制面成员及新旧数据节点确认。
// 暂不可达节点会阻止退役，不能用过期的内存成功标记跳过它。
func (s *ShardGroup) ConfirmRouting(ctx context.Context, state PlacementState) error {
	if !state.RoutingTarget {
		return errMigrationHandoff
	}
	omitted, err := s.placementOmissions(ctx, state)
	if err != nil {
		return err
	}
	nodes := map[NodeID]bool{}
	for _, member := range s.transport.Members() {
		nodes[member.ID] = true
	}
	for _, layout := range []map[uint64]map[NodeID]PlacementReplica{state.Current, state.Target, state.Abandoned} {
		for _, members := range layout {
			for node := range members {
				nodes[node] = true
			}
		}
	}
	var checks []func(context.Context) error
	for node := range nodes {
		if omitted[node] != 0 {
			continue
		}
		checks = append(checks, func(ctx context.Context) error {
			return s.transport.controlReplica(ctx, node, state, state.Base, 0, "route")
		})
	}
	return runPlacementTasks(ctx, checks)
}

func (s *ShardGroup) targetReplicaSettled(ctx context.Context, state PlacementState, shard, replica uint64) error {
	m, err := syncMembership(ctx, s.nh, shard)
	if err != nil {
		return err
	}
	if len(m.Nodes) != len(state.Target[shard]) || len(m.NonVotings) != 0 || len(m.Witnesses) != 0 {
		return errors.New("cluster: 分片成员仍未收敛")
	}
	for _, r := range state.Target[shard] {
		if m.Nodes[r.ID] != r.Address {
			return errors.New("cluster: 分片成员与目标不符")
		}
	}
	for _, r := range state.Abandoned[shard] {
		if _, removed := m.Removed[r.ID]; !removed {
			return errors.New("cluster: 废弃副本尚未确认永久移除")
		}
	}
	return s.replicaBarrier(ctx, shard, replica)
}

func (s *ShardGroup) TargetsSettled(ctx context.Context, state PlacementState) error {
	if !state.RoutingTarget {
		return errMigrationHandoff
	}
	var checks []func(context.Context) error
	for shard, members := range state.Target {
		for node, r := range members {
			checks = append(checks, func(ctx context.Context) error {
				return s.transport.controlReplica(ctx, node, state, shard, r.ID, "settled")
			})
		}
	}
	return runPlacementTasks(ctx, checks)
}

func (s *ShardGroup) RetireOldReplicas(ctx context.Context, state PlacementState) error {
	omitted, err := s.placementOmissions(ctx, state)
	if err != nil {
		return err
	}
	if len(omitted) != 0 {
		if err := s.TargetsSettled(ctx, state); err != nil {
			return err
		}
	}
	if !state.RoutingTarget {
		return errMigrationHandoff
	}
	var retirements []func(context.Context) error
	for _, layout := range []map[uint64]map[NodeID]PlacementReplica{state.Current, state.Abandoned} {
		for shard, members := range layout {
			for node, r := range members {
				if _, keep := state.Target[shard][node]; keep {
					continue
				}
				if omitted[node] != 0 {
					continue
				}
				retirements = append(retirements, func(ctx context.Context) error {
					return s.transport.controlReplica(ctx, node, state, shard, r.ID, "retire")
				})
			}
		}
	}
	return runPlacementTasks(ctx, retirements)
}

// 重规划的 Current 已由元数据提交为有效布局。部分节点可能错过上一轮
// 交接 RPC，因此在继续新迁移前发布这一基准；不得同代覆盖已发布的 Target。
func (s *ShardGroup) installReplannedCurrentRouting(ctx context.Context, state PlacementState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if state.Version != 3 || state.RoutingTarget || state.Target == nil || s.transport == nil {
		return errors.New("cluster: 重规划路由缺少未交接的版本 3 意图")
	}
	if err := state.Validate(); err != nil {
		return err
	}
	admitted := false
	for shard, members := range state.Current {
		if replica, exists := members[s.transport.id]; exists {
			admitted = true
			if err := s.replicaBarrier(ctx, shard, replica.ID); err != nil {
				return err
			}
		}
	}
	route, err := routingSnapshotForState(state, s.transport.id, false)
	if err != nil {
		return err
	}
	route.awaitingPlacement = !admitted
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.lifecycleClosed {
		return ErrClosed
	}
	previous := s.routing.Load()
	if previous != nil && (previous.generation > state.Generation || (previous.generation == state.Generation && previous.targetRouting)) {
		return errors.New("cluster: 拒绝重规划路由回退")
	}
	if previous != nil && previous.generation == state.Generation {
		return nil
	}
	s.routing.Store(route)
	return nil
}

// 全量确认仍须每轮重新执行；并发独立控制操作，不缓存成功，也不重放业务写。
// 退役各自核对目标收敛并持久化身份墓碑；部分完成后下轮重取状态，不能据此提前提交布局。
// 固定 worker 数避免分片数增长时同时发起无界 ReadIndex；返回前回收全部工作。
//
// 期限约束**每一项**，不是整批（CLU-318）。它要防的是某个对端不回话，而整批的
// 耗时随节点数与分片数增长：拿它约束整批，慢一点的机器每轮都在快做完时被取消，
// 下一轮又从头确认，数据早已迁完而布局永远提交不了。对端真的不应答时，第一项
// 失败就取消整批，中止得和原来一样快。
func runPlacementTasks(ctx context.Context, checks []func(context.Context) error) error {
	return runPlacementTasksWithin(ctx, placementTaskTimeout, checks)
}

// placementTaskTimeout 是一次对端控制请求、一次 Raft 操作或一项确认的期限。
const placementTaskTimeout = 5 * time.Second

// each 为 0 表示各项只受 ctx 约束，用于本身就由多次带期限的操作组成的动作。
func runPlacementTasksWithin(ctx context.Context, each time.Duration, checks []func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var once sync.Once
	var firstErr error
	jobs := make(chan func(context.Context) error)
	for i := 0; i < min(4, len(checks)); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for check := range jobs {
				if ctx.Err() != nil {
					continue
				}
				attempt, done := ctx, func() {}
				if each > 0 {
					attempt, done = context.WithTimeout(ctx, each)
				}
				err := check(attempt)
				done()
				if err != nil {
					once.Do(func() { firstErr = err; cancel() })
				}
			}
		}()
	}
	for _, check := range checks {
		select {
		case jobs <- check:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}
