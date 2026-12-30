package cluster

import "context"

// LocalPlacementStatus 区分期望、已启动及路由发布，不能用启动数冒充追平数。
// 采集只读本地状态，不在指标请求中发送网络探针。
type LocalPlacementStatus struct {
	Shard          uint64 `json:"shard"`
	DesiredReplica uint64 `json:"desiredReplica"`
	RunningReplica uint64 `json:"runningReplica"`
	ServingReplica uint64 `json:"servingReplica"`
	LeaderKnown    bool   `json:"leaderKnown"`
}

func (s *ShardGroup) LocalPlacement(state PlacementState) []LocalPlacementStatus {
	if s.transport == nil {
		return nil
	}
	desired := state.Current
	if state.Target != nil {
		desired = state.Target
	}
	route := s.routingView()
	s.lifecycleMu.Lock()
	running := make(map[uint64]uint64, len(s.runningReplicas))
	for shard, id := range s.runningReplicas {
		running[shard] = id
	}
	s.lifecycleMu.Unlock()
	out := make([]LocalPlacementStatus, 0, s.count)
	for shard := s.shardBase(); shard < s.shardBase()+s.count; shard++ {
		st := LocalPlacementStatus{Shard: shard, DesiredReplica: desired[shard][s.transport.id].ID, RunningReplica: running[shard]}
		if route.placement.contains(shard, route.local(shard)) {
			st.ServingReplica = route.local(shard)
		}
		if st.RunningReplica != 0 && s.nh != nil {
			_, _, ok, err := s.nh.GetLeaderID(shard)
			st.LeaderKnown = err == nil && ok
		}
		out = append(out, st)
	}
	return out
}

// LocalLeaderBarrier 只确认本节点当前承载且领导的分片，不转发读取。
// 供控制器在检查本地物化状态之前使用；不能用远端屏障证明本地已应用。
func (s *ShardGroup) LocalLeaderBarrier(ctx context.Context, shard uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	route := s.routingView()
	local := route.local(shard)
	if s.nh == nil || local == 0 || !route.placement.contains(shard, local) {
		return ErrNotLeader
	}
	return s.replicaLeaderBarrier(ctx, shard, local)
}

// A promoted target can lead before its service routing snapshot is published.
// Migration fence observations use the running Raft identity, not old routing.
func (s *ShardGroup) runningLeaderBarrier(ctx context.Context, shard uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.lifecycleMu.Lock()
	local, closed := s.runningReplicas[shard], s.lifecycleClosed
	s.lifecycleMu.Unlock()
	if closed || s.nh == nil || local == 0 {
		return ErrNotLeader
	}
	return s.replicaLeaderBarrier(ctx, shard, local)
}

func (s *ShardGroup) replicaLeaderBarrier(ctx context.Context, shard, local uint64) error {
	ctx, cancel := context.WithTimeout(ctx, s.applyTO)
	defer cancel()
	check := func() error {
		leader, _, ready, err := s.nh.GetLeaderID(shard)
		if err != nil {
			return err
		}
		if !ready || leader != local {
			return ErrNotLeader
		}
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	if err := retryReadBarrier(ctx, func() error { return syncBarrier(ctx, s.nh, shard) }); err != nil {
		return err
	}
	return check()
}

// ServiceNodeID 标识本地提案的服务来源；转发合批不得替换为接收 leader。
func (s *ShardGroup) ServiceNodeID() string {
	if s.transport == nil {
		return ""
	}
	return string(s.transport.id)
}
