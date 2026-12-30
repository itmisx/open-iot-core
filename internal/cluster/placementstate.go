package cluster

import (
	"errors"
	"fmt"
	"maps"
	"sort"
)

// PlacementState 保存有效布局、在途目标及已分配身份上界。节点身份只用来
// 定位主机，副本身份属于分片的一次生命期；缩容后重新加入不能复用旧身份。
// 该值必须作为整体经过元数据条件写入，不能分别持久化 Next 与 Target。
var ErrPlacementUnchanged = errors.New("cluster: 目标与有效布局相同")

type PlacementState struct {
	RoutingTarget bool                                   `json:"routing_target,omitempty"`
	Version       int                                    `json:"version"`
	Generation    uint64                                 `json:"generation"`
	Base          uint64                                 `json:"base"`
	Count         uint64                                 `json:"count"`
	Current       map[uint64]map[NodeID]PlacementReplica `json:"current"`
	Target        map[uint64]map[NodeID]PlacementReplica `json:"target,omitempty"`
	Abandoned     map[uint64]map[NodeID]PlacementReplica `json:"abandoned,omitempty"`
	HighWater     map[uint64]uint64                      `json:"high_water"`
}

type PlacementReplica struct {
	ID      uint64 `json:"id"`
	Address string `json:"address"`
}

func InitialPlacementState(l ShardLayout) (PlacementState, error) {
	if err := l.Validate(); err != nil {
		return PlacementState{}, err
	}
	p, err := newShardPlacement(l.Base, l.Replicas, l.Count, l.RF)
	if err != nil {
		return PlacementState{}, err
	}
	s := PlacementState{Version: 1, Generation: 1, Base: l.Base, Count: l.Count,
		Current: make(map[uint64]map[NodeID]PlacementReplica), HighWater: make(map[uint64]uint64)}
	var highest uint64
	for _, id := range l.Replicas {
		if id > highest {
			highest = id
		}
	}
	for shard := l.Base; shard < l.Base+l.Count; shard++ {
		s.Current[shard] = make(map[NodeID]PlacementReplica)
		s.HighWater[shard] = highest
		for node, id := range l.Replicas {
			if p.contains(shard, id) {
				s.Current[shard][node] = PlacementReplica{id, l.Peers[node]}
			}
		}
	}
	return s, s.Validate()
}

func (s PlacementState) Validate() error {
	if (s.Version != 1 && s.Version != 2 && s.Version != 3) || s.Generation == 0 || s.Base <= metaShardID || s.Count == 0 || s.Count > 64 || s.Count > ^uint64(0)-s.Base {
		return errors.New("cluster: 无效的动态布局头")
	}
	if s.RoutingTarget && (s.Version < 2 || s.Target == nil) {
		return errors.New("cluster: 路由交接缺少目标或版本不符")
	}
	if s.Abandoned != nil && (s.Version != 3 || s.Target == nil) {
		return errors.New("cluster: 废弃副本要求在途布局版本 3")
	}
	for shard, members := range s.Abandoned {
		if shard < s.Base || shard >= s.Base+s.Count || len(members) == 0 {
			return errors.New("cluster: 废弃副本分片范围无效或集合为空")
		}
	}
	if len(s.Current) != int(s.Count) || len(s.HighWater) != int(s.Count) || (s.Target != nil && len(s.Target) != int(s.Count)) {
		return errors.New("cluster: 动态布局分片集合不完整")
	}
	for shard := s.Base; shard < s.Base+s.Count; shard++ {
		ids := make(map[uint64]NodeID)
		addresses := make(map[string]NodeID)
		for _, layout := range []map[uint64]map[NodeID]PlacementReplica{s.Current, s.Target} {
			if layout == nil {
				continue
			}
			if len(layout[shard]) == 0 {
				return errors.New("cluster: 动态布局不能有空分片")
			}
			for node, r := range layout[shard] {
				if node == "" || r.ID == 0 || r.ID > s.HighWater[shard] || r.Address == "" {
					return errors.New("cluster: 动态布局副本身份或分配上界无效")
				}
				if other, ok := ids[r.ID]; ok && other != node {
					return errors.New("cluster: 动态布局副本身份冲突")
				}
				if other, ok := addresses[r.Address]; ok && other != node {
					return errors.New("cluster: 动态布局地址冲突")
				}
				if old, ok := s.Current[shard][node]; ok && old != r {
					return errors.New("cluster: 在途迁移不能改变保留副本的身份或地址")
				}
				ids[r.ID], addresses[r.Address] = node, node
			}
		}
		for node, r := range s.Abandoned[shard] {
			if node == "" || r.ID == 0 || r.ID > s.HighWater[shard] || r.Address == "" {
				return errors.New("cluster: 废弃副本身份或分配上界无效")
			}
			if _, exists := s.Current[shard][node]; exists {
				return errors.New("cluster: 废弃目标不能同时承载有效副本")
			}
			if _, exists := s.Target[shard][node]; exists {
				return errors.New("cluster: 废弃目标不能同时承载新目标")
			}
			if _, exists := ids[r.ID]; exists {
				return errors.New("cluster: 废弃副本身份冲突")
			}
			if _, exists := addresses[r.Address]; exists {
				return errors.New("cluster: 废弃副本地址冲突")
			}
			ids[r.ID], addresses[r.Address] = node, node
		}
	}
	return nil
}

func clonePlacement(in map[uint64]map[NodeID]PlacementReplica) map[uint64]map[NodeID]PlacementReplica {
	if in == nil {
		return nil
	}
	out := make(map[uint64]map[NodeID]PlacementReplica, len(in))
	for shard, members := range in {
		out[shard] = maps.Clone(members)
	}
	return out
}

// plan 接受明确的逐分片目标，由上层放置策略决定节点集合。固定排序保证
// 并发提案对同一个输入产生相同身份；失败不修改调用者持有的有效快照。
func (s PlacementState) plan(desired map[uint64]map[NodeID]string) (PlacementState, error) {
	if err := s.Validate(); err != nil {
		return PlacementState{}, err
	}
	if s.Target != nil {
		return PlacementState{}, errors.New("cluster: 已有布局迁移在途")
	}
	if s.Generation == ^uint64(0) {
		return PlacementState{}, errors.New("cluster: 布局代数已耗尽")
	}
	if len(desired) != int(s.Count) {
		return PlacementState{}, errors.New("cluster: 目标必须包含全部分片")
	}
	out := s
	out.Current, out.HighWater = clonePlacement(s.Current), maps.Clone(s.HighWater)
	out.Target = make(map[uint64]map[NodeID]PlacementReplica, len(desired))
	changed := false
	for shard := s.Base; shard < s.Base+s.Count; shard++ {
		if len(desired[shard]) == 0 {
			return PlacementState{}, errors.New("cluster: 目标不能有空分片")
		}
		nodes := make([]NodeID, 0, len(desired[shard]))
		for node := range desired[shard] {
			nodes = append(nodes, node)
		}
		sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
		out.Target[shard] = make(map[NodeID]PlacementReplica, len(nodes))
		if len(nodes) != len(s.Current[shard]) {
			changed = true
		}
		for _, node := range nodes {
			addr := desired[shard][node]
			r, exists := s.Current[shard][node]
			if exists {
				if r.Address != addr {
					return PlacementState{}, fmt.Errorf("cluster: 节点 %q 地址不可在迁移中改变", node)
				}
			} else {
				if out.HighWater[shard] == ^uint64(0) {
					return PlacementState{}, errors.New("cluster: 副本身份已耗尽")
				}
				out.HighWater[shard]++
				r = PlacementReplica{out.HighWater[shard], addr}
				changed = true
			}
			out.Target[shard][node] = r
		}
	}
	if !changed {
		return PlacementState{}, ErrPlacementUnchanged
	}
	out.Generation++
	out.Version = max(2, s.Version)
	return out, out.Validate()
}

func (s PlacementState) migrations() ([]replicaMigration, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	if s.Target == nil {
		return nil, nil
	}
	plans := make([]replicaMigration, 0, s.Count)
	for shard := s.Base; shard < s.Base+s.Count; shard++ {
		p := replicaMigration{Generation: s.Generation, Shard: shard, From: make(map[uint64]string), To: make(map[uint64]string)}
		for _, r := range s.Current[shard] {
			p.From[r.ID] = r.Address
		}
		for _, r := range s.Target[shard] {
			p.To[r.ID] = r.Address
		}
		if len(s.Abandoned[shard]) != 0 {
			p.Abandoned = make(map[uint64]string, len(s.Abandoned[shard]))
			for _, r := range s.Abandoned[shard] {
				p.Abandoned[r.ID] = r.Address
			}
		}
		if err := p.validate(); err != nil {
			return nil, err
		}
		plans = append(plans, p)
	}
	return plans, nil
}

// settled 只构造待提交记录；调用方必须先完成所有分片迁移和路由交接，
// 再对原始整条记录做条件替换。身份上界即使缩到一个节点也不能回退。
func (s PlacementState) settled() (PlacementState, error) {
	if err := s.Validate(); err != nil {
		return PlacementState{}, err
	}
	if s.Target == nil {
		return PlacementState{}, errors.New("cluster: 没有在途布局")
	}
	s.Current, s.Target = clonePlacement(s.Target), nil
	s.Abandoned = nil
	s.RoutingTarget = false
	s.HighWater = maps.Clone(s.HighWater)
	return s, nil
}

// RouteTargetRecord 只构造待提交记录；调用方须先逐目标验证投票身份和屏障。
func (s PlacementState) RouteTargetRecord() (PlacementState, error) {
	if err := s.Validate(); err != nil {
		return PlacementState{}, err
	}
	if s.Target == nil {
		return PlacementState{}, errors.New("cluster: 没有目标可交接")
	}
	s.Version = max(2, s.Version)
	s.RoutingTarget = true
	return s, nil
}

func (s PlacementState) SettledRecord() (PlacementState, error) {
	if !s.RoutingTarget {
		return PlacementState{}, errors.New("cluster: 不能完成未交接的布局")
	}
	return s.settled()
}
