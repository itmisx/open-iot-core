package cluster

import (
	"errors"
	"maps"
	"sort"
)

// replan 只构造候选记录，宿主仍须对完整旧记录做 CAS 并重新协商能力。
// 交接后的 Target 已承载服务，须提升为恢复基准；交接前不改变 Current。
// 废弃目标单独保留，既不冒充有效 voter，也不释放其已分配身份。
func (s PlacementState) replan(desired map[uint64]map[NodeID]string) (PlacementState, error) {
	if err := s.Validate(); err != nil {
		return PlacementState{}, err
	}
	if s.Target == nil || s.Generation == ^uint64(0) || len(desired) != int(s.Count) {
		return PlacementState{}, errors.New("cluster: 重规划要求在途目标、可递增代数与完整分片集合")
	}
	out := s
	out.Version, out.Generation, out.RoutingTarget = 3, s.Generation+1, false
	out.Current = clonePlacement(s.Current)
	if s.RoutingTarget {
		out.Current = clonePlacement(s.Target)
	}
	out.HighWater = maps.Clone(s.HighWater)
	out.Abandoned = clonePlacement(s.Abandoned)
	out.Target = make(map[uint64]map[NodeID]PlacementReplica, s.Count)
	abandon := func(shard uint64, node NodeID, replica PlacementReplica) error {
		if out.Abandoned == nil {
			out.Abandoned = make(map[uint64]map[NodeID]PlacementReplica)
		}
		if out.Abandoned[shard] == nil {
			out.Abandoned[shard] = make(map[NodeID]PlacementReplica)
		}
		if prior, exists := out.Abandoned[shard][node]; exists && prior != replica {
			return errors.New("cluster: 同一节点仍有另一个废弃副本待退役")
		}
		out.Abandoned[shard][node] = replica
		return nil
	}
	changed := false
	for shard := s.Base; shard < s.Base+s.Count; shard++ {
		if len(desired[shard]) == 0 {
			return PlacementState{}, errors.New("cluster: 重规划目标不能有空分片")
		}
		// 交接后的原 Current 可能仍有实例或迟到控制请求，不能丢弃其身份。
		if s.RoutingTarget {
			for node, replica := range s.Current[shard] {
				if _, retained := out.Current[shard][node]; !retained {
					if err := abandon(shard, node, replica); err != nil {
						return PlacementState{}, err
					}
				}
			}
		}
		nodes := make([]NodeID, 0, len(desired[shard]))
		for node := range desired[shard] {
			nodes = append(nodes, node)
		}
		sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
		out.Target[shard] = make(map[NodeID]PlacementReplica, len(nodes))
		for _, node := range nodes {
			addr := desired[shard][node]
			if _, pending := out.Abandoned[shard][node]; pending {
				return PlacementState{}, errors.New("cluster: 废弃副本尚未退役，不能在同一主机启动替代身份")
			}
			replica, exists := out.Current[shard][node]
			if !exists {
				replica, exists = s.Target[shard][node]
			}
			if exists {
				if replica.Address != addr {
					return PlacementState{}, errors.New("cluster: 重规划不能改绑已分配副本的地址")
				}
			} else {
				if out.HighWater[shard] == ^uint64(0) {
					return PlacementState{}, errors.New("cluster: 重规划副本身份已耗尽")
				}
				out.HighWater[shard]++
				replica = PlacementReplica{ID: out.HighWater[shard], Address: addr}
			}
			out.Target[shard][node] = replica
		}
		if !maps.Equal(out.Target[shard], s.Target[shard]) {
			changed = true
		}
		for node, replica := range s.Target[shard] {
			_, serving := out.Current[shard][node]
			_, retained := out.Target[shard][node]
			if !serving && !retained {
				if err := abandon(shard, node, replica); err != nil {
					return PlacementState{}, err
				}
			}
		}
	}
	if !changed {
		return PlacementState{}, ErrPlacementUnchanged
	}
	return out, out.Validate()
}

// ReplaceNode 只替换目标中该节点实际承载的分片，保留其他分片与副本数。
// 输入地址必须由宿主从已接纳成员表解析，不能直接接受管理请求提供的地址。
func (s PlacementState) ReplaceNode(source, replacement NodeID, address string) (PlacementState, error) {
	if err := s.Validate(); err != nil {
		return PlacementState{}, err
	}
	if source == "" || replacement == "" || source == replacement || address == "" {
		return PlacementState{}, errors.New("cluster: 无效的副本替换身份")
	}
	layout := s.Target
	if layout == nil {
		layout = s.Current
	}
	desired := make(map[uint64]map[NodeID]string, s.Count)
	changed := false
	for shard, members := range layout {
		desired[shard] = make(map[NodeID]string, len(members))
		for node, replica := range members {
			desired[shard][node] = replica.Address
		}
		if _, present := members[source]; !present {
			continue
		}
		if _, present := members[replacement]; present {
			return PlacementState{}, errors.New("cluster: 替换节点已经承载该分片，不能降低副本数")
		}
		delete(desired[shard], source)
		desired[shard][replacement] = address
		changed = true
	}
	if !changed {
		return PlacementState{}, ErrPlacementUnchanged
	}
	if s.Target == nil {
		return s.plan(desired)
	}
	return s.replan(desired)
}
