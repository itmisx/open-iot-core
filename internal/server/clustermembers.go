package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 复制组的成员变更（CLU-090 至 CLU-095）。
//
// 地址随成员列表一起复制：新加入的节点不出现在别人的配置文件里，别人
// 只能从成员列表里知道怎么连它。所以这里改的是复制日志，不是配置。

// selectiveReplicaPlacement 标识旧布局需要冻结成员变更的配置项。
// 身份布局版本 2 已支持逐副本迁移；接纳只改元数据，数据目标仍须显式提交。
func (s *Server) selectiveReplicaPlacement() string {
	rep := &s.cfg.Cluster.Replication
	switch {
	case rep.SessionReplicationFactor != 0:
		return "session_replication_factor"
	case rep.ShadowReplicationFactor != 0:
		return "shadow_replication_factor"
	}
	return ""
}

func errMembershipFrozen(knob string) error {
	return fmt.Errorf("server: 旧布局下 cluster.replication.%s 非零时不支持在线成员变更；"+
		"须先升级到支持逐副本迁移的身份布局", knob)
}

func (s *Server) requireDynamicMembershipLayout(record shardLayoutsRecord) error {
	if record.Version != 2 && record.Version != 3 && record.Version != 4 && record.Version != 5 && record.Version != 6 {
		if knob := s.selectiveReplicaPlacement(); knob != "" {
			return errMembershipFrozen(knob)
		}
		return errors.New("server: 成员变更要求身份布局版本 2")
	}
	return nil
}

// AddClusterMember 把一个节点加入复制组（CLU-090）。
func (s *Server) AddClusterMember(id, addr string, replicaID uint64) error {
	return s.addClusterMember(id, addr, replicaID, false)
}

// AddClusterNonVotingMember 允许数据节点接收元数据而不增加控制面票数。
func (s *Server) AddClusterNonVotingMember(id, addr string, replicaID uint64) error {
	return s.addClusterMember(id, addr, replicaID, true)
}

func (s *Server) addClusterMember(id, addr string, replicaID uint64, nonVoting bool) error {
	if s.repl == nil {
		return errors.New("server: 单机模式没有复制组")
	}
	if !s.repl.IsLeader() {
		return cluster.ErrNotLeader
	}
	err := s.repl.AddMemberAuthorized(cluster.NodeID(id), addr, replicaID, nonVoting, func() (uint64, error) {
		if err := s.repl.Barrier(5 * time.Second); err != nil {
			return 0, err
		}
		raw, err := s.kv.Get(shardLayoutKey)
		if err != nil {
			return 0, err
		}
		if _, err := decodeShardLayouts(raw); err != nil {
			return 0, err
		}
		var current shardLayoutsRecord
		if err := json.Unmarshal(raw, &current); err != nil {
			return 0, err
		}
		if err := s.requireDynamicMembershipLayout(current); err != nil {
			return 0, err
		}
		if current.ExcludedNodes[cluster.NodeID(id)] || current.FencedNodes[cluster.NodeID(id)] != 0 {
			return 0, errors.New("server: 已排除节点不能重新接纳")
		}
		binding := replicaID
		if binding == 0 {
			binding = s.cfg.Cluster.Replication.Replicas[id]
		}
		members, err := s.repl.ReadMembers(context.Background())
		if err != nil {
			return 0, err
		}
		after, err := planMetadataIdentityBindings(raw, members, cluster.NodeID(id), binding)
		if err != nil {
			return 0, err
		}
		if err := s.commitPlacementIntent(context.Background(), raw, after); err != nil {
			return 0, err
		}
		return current.MetadataVoterLimit, nil
	})
	if err != nil {
		return err
	}
	s.log.Info("已加入成员", "节点", id, "地址", addr)
	s.emitAudit("cluster", "", "POST", "/cluster/members", "AddMember", id)
	return nil
}

// RemoveClusterMember 把一个节点移出复制组。
func (s *Server) RemoveClusterMember(id string) error {
	if s.repl == nil {
		return errors.New("server: 单机模式没有复制组")
	}
	if err := s.excludePlacementNode(context.Background(), cluster.NodeID(id)); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// 移交离线订阅要几轮才完（CLU-312）。退役意图已经持久化，等不到也由后台
	// 续跑；在这里等是为了让小规模集群的同步删除仍然一次返回成功。
	//
	// 期限必须短于管理面的写超时（15 秒）：超过它，调用方拿到的是一个被掐断的
	// 空应答，而不是"还在移交，后台会继续"。
	// contract:allow-time-now 只界定同步等待多久
	until := time.Now().Add(10 * time.Second)
	for {
		err := s.finishNodeRetirement(ctx, cluster.NodeID(id))
		if !errors.Is(err, cluster.ErrHandoffPending) || time.Now().After(until) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// 在元数据成员变更前先复制排除记录，防止另一个 leader 同时把节点放回数据目标。
// 本步骤不负责迁移或关闭设备连接；仍有副本的节点必须先完成数据缩容。
func (s *Server) excludePlacementNode(ctx context.Context, id cluster.NodeID) error {
	if !s.repl.IsLeader() {
		return cluster.ErrNotLeader
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return err
	}
	memberFound, voter, voters := false, false, 0
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return err
	}
	for _, member := range members {
		if !member.NonVoting {
			voters++
		}
		if member.ID == id {
			memberFound = true
			voter = !member.NonVoting
		}
	}
	if !memberFound {
		return cluster.ErrNotMember
	}
	if voter && voters == 1 {
		return cluster.ErrLastMember
	}
	before, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return err
	}
	if _, err := decodeShardLayouts(before); err != nil {
		return err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(before, &record); err != nil {
		return err
	}
	if err := s.requireDynamicMembershipLayout(record); err != nil {
		return err
	}
	for _, state := range record.States {
		if state.Target != nil {
			return errPlacementBusy
		}
		for _, members := range state.Current {
			if _, exists := members[id]; exists {
				return errors.New("server: 节点仍承载数据副本，必须先完成数据缩容")
			}
		}
	}
	if record.ExcludedNodes[id] {
		return nil
	}
	if record.ExcludedNodes == nil {
		record.ExcludedNodes = map[cluster.NodeID]bool{}
	}
	record.ExcludedNodes[id] = true
	after, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return s.commitMetadataNodeAction(ctx, before, after, id)
}

// ClusterMembers 返回当前成员列表。单机返回只有本节点的一条。
func (s *Server) ClusterMembers() []cluster.Member {
	if s.repl == nil {
		return []cluster.Member{{ID: cluster.NodeID(s.mf.NodeID)}}
	}
	return s.repl.Members()
}
