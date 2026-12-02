package server

import (
	"errors"
	"fmt"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 复制组的成员变更（CLU-090 至 CLU-095）。
//
// 地址随成员列表一起复制：新加入的节点不出现在别人的配置文件里，别人
// 只能从成员列表里知道怎么连它。所以这里改的是复制日志，不是配置。

// selectiveReplicaPlacement 报出哪一个选择性副本因子正在生效。
//
// 它们各自都让「哪个节点承载哪个分片」成为**不可变**的输入：放置由
// replicas、RF 与分片数算出，并固化在各节点自己的布局文件里
// （`session-layout.json` / `shadow-layout.json`，CLU-140），落盘之后
// 下次启动算出不一样就拒绝启动。
//
// 缺的不是落盘而是**逐分片的 Raft 副本迁移**。没有它，在线加一个节点
// 之后那个节点按自己的配置算出一套含它自己的放置，而已有节点的布局钉在
// 旧成员集上、数据也是按旧放置裁剪过的——表现是"一部分设备的持久会话或
// 影子忽然不见了"，并且不指向成员变更。
//
// 两个因子都要查。只查会话那一个是这条规则上一版的样子，而影子那一侧
// 同样做过 PruneNonLocal：只开影子 RF 时成员变更照常通过，于是丢的是
// 影子而不是会话，现象一样难归因。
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
	return fmt.Errorf("server: cluster.replication.%s 非零时不支持在线成员变更；"+
		"须先迁移各分片的 Raft 副本", knob)
}

// AddClusterMember 把一个节点加入复制组（CLU-090）。
func (s *Server) AddClusterMember(id, addr string, replicaID uint64) error {
	if s.repl == nil {
		return errors.New("server: 单机模式没有复制组")
	}
	if knob := s.selectiveReplicaPlacement(); knob != "" {
		return errMembershipFrozen(knob)
	}
	if err := s.repl.AddMember(cluster.NodeID(id), addr, replicaID); err != nil {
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
	if knob := s.selectiveReplicaPlacement(); knob != "" {
		return errMembershipFrozen(knob)
	}
	if err := s.repl.RemoveMember(cluster.NodeID(id)); err != nil {
		return err
	}
	s.log.Info("已移除成员", "节点", id)
	s.emitAudit("cluster", "", "DELETE", "/cluster/members", "RemoveMember", id)
	return nil
}

// ClusterMembers 返回当前成员列表。单机返回只有本节点的一条。
func (s *Server) ClusterMembers() []cluster.Member {
	if s.repl == nil {
		return []cluster.Member{{ID: cluster.NodeID(s.mf.NodeID)}}
	}
	return s.repl.Members()
}
