package cluster

import (
	"maps"
	"sort"
	"sync/atomic"
)

// shardRoutingSnapshot 发布后不可修改。每次提交尝试只取一次快照，避免把旧代
// 副本集与新代身份映射拼在一起。缓存的 leader 也必须经该快照成员校验。
type shardRoutingSnapshot struct {
	targetRouting     bool
	awaitingPlacement bool
	leaderCache       []atomic.Uint64
	generation        uint64
	placement         sessionPlacement
	localIDs          map[uint64]uint64
	nodes             map[uint64]map[uint64]NodeID
	addresses         map[uint64]map[uint64]string
	// 仅用于静态装配与历史测试的共享身份；生产初始快照也保留这个值，
	// 使旧的一次性迁移指纹保持不变。
	legacyReplica uint64
	legacyNodes   map[uint64]NodeID
}

func (r shardRoutingSnapshot) local(shard uint64) uint64 {
	if r.localIDs != nil {
		return r.localIDs[shard]
	}
	return r.legacyReplica
}
func (r shardRoutingSnapshot) node(shard, replica uint64) NodeID {
	if r.nodes != nil {
		return r.nodes[shard][replica]
	}
	return r.legacyNodes[replica]
}
func (r shardRoutingSnapshot) nodeMap(shard uint64) map[uint64]NodeID {
	if r.nodes != nil {
		return r.nodes[shard]
	}
	return r.legacyNodes
}

func (s *ShardGroup) routingView() shardRoutingSnapshot {
	if r := s.routing.Load(); r != nil {
		return *r
	}
	// 手工构造的包内测试不经过 StartShardGroup，仍可使用静态字段。
	return shardRoutingSnapshot{awaitingPlacement: s.awaitingPlacement, placement: s.placement, leaderCache: s.leaderCache, legacyReplica: s.replica, legacyNodes: s.replicaNode}
}

func initialRoutingSnapshot(s *ShardGroup) *shardRoutingSnapshot {
	p := s.placement
	p.replicas = append([]uint64(nil), p.replicas...)
	p.byShard = make([][]uint64, len(s.placement.byShard))
	for i, members := range s.placement.byShard {
		p.byShard[i] = append([]uint64(nil), members...)
	}
	r := &shardRoutingSnapshot{generation: 1, awaitingPlacement: s.awaitingPlacement, placement: p, leaderCache: make([]atomic.Uint64, s.count), legacyReplica: s.replica, legacyNodes: maps.Clone(s.replicaNode)}
	if s.replicaOptions != nil {
		r.addresses = make(map[uint64]map[uint64]string, s.count)
		for shard := s.base; shard < s.base+s.count; shard++ {
			r.addresses[shard] = make(map[uint64]string)
			for _, replica := range p.members(shard) {
				r.addresses[shard][replica] = s.replicaOptions.Peers[s.replicaNode[replica]]
			}
		}
	}
	return r
}

// routingSnapshotForState 只编译路由，不证明副本已追平或交接已完成。
// 发布必须由迁移控制器在确认屏障后执行，不对管理面暴露直接切换入口。
func routingSnapshotForState(s PlacementState, self NodeID, target bool) (*shardRoutingSnapshot, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	layout := s.Current
	if target && s.Target != nil {
		layout = s.Target
	}
	r := &shardRoutingSnapshot{targetRouting: target && s.RoutingTarget, generation: s.Generation, leaderCache: make([]atomic.Uint64, s.Count),
		placement: sessionPlacement{base: s.Base, count: s.Count, byShard: make([][]uint64, s.Count)},
		localIDs:  make(map[uint64]uint64, s.Count), nodes: make(map[uint64]map[uint64]NodeID, s.Count),
		addresses: make(map[uint64]map[uint64]string, s.Count)}
	for shard, members := range layout {
		r.nodes[shard] = make(map[uint64]NodeID, len(members))
		r.addresses[shard] = make(map[uint64]string, len(members))
		ids := make([]uint64, 0, len(members))
		for node, replica := range members {
			ids = append(ids, replica.ID)
			r.nodes[shard][replica.ID] = node
			r.addresses[shard][replica.ID] = replica.Address
			if node == self {
				r.localIDs[shard] = replica.ID
			}
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		r.placement.byShard[shard-s.Base] = ids
	}
	return r, nil
}

// 身份和地址来自同一已发布布局，数据写入不再为寻址等待元数据多数派。
// 无地址只表示确定未发送，不能回退到另一代成员表拼接路由。
func (s *ShardGroup) forwardRoutedShard(route shardRoutingSnapshot, shard, replica uint64, data []byte) (uint64, error) {
	to := route.node(shard, replica)
	if route.addresses == nil {
		// 兼容未经过正式装配的历史包内测试。
		return s.transport.forwardShard(to, shard, data)
	}
	return s.transport.forwardShardAt(to, route.addresses[shard][replica], shard, data)
}
