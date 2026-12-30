package cluster

import (
	"context"
	"errors"
	"fmt"

	"github.com/lni/dragonboat/v4"
)

// promoteKnownMember只执行已绑定配置版本的晋升。authorize须验证持久晋升
// 意图及目标追平证据；不能把它用于普通成员接纳或在失败后改用新配置号。
func (g *dragonGroup) promoteKnownMember(ctx context.Context, member Member, voterLimit uint64, authorize func() error) error {
	if !g.IsLeader() {
		return ErrNotLeader
	}
	if authorize == nil || voterLimit == 0 || !member.NonVoting || member.replicaID == 0 || member.membershipVersion == 0 || member.ID == "" || member.Addr == "" {
		return errors.New("cluster: 晋升缺少有界名额、权威成员凭据或持久授权")
	}
	g.mu.RLock()
	known := g.byReplica[member.replicaID]
	g.mu.RUnlock()
	if known != member.ID {
		return errors.New("cluster: 晋升节点名与权威副本身份不一致")
	}
	ms, err := syncMembership(ctx, g.nh, metaShardID)
	if err != nil {
		return err
	}
	_, removed := ms.Removed[member.replicaID]
	if ms.ConfigChangeID != member.membershipVersion || ms.NonVotings[member.replicaID] != member.Addr || removed {
		return errors.New("cluster: 晋升所依据的成员配置已过期")
	}
	if len(ms.Nodes) == 0 || uint64(len(ms.Nodes)) >= voterLimit {
		return fmt.Errorf("cluster: 元数据投票成员不存在空缺，当前%d，上限%d", len(ms.Nodes), voterLimit)
	}
	if err := authorize(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return g.nh.SyncRequestAddReplica(ctx, metaShardID, member.replicaID, member.Addr, member.membershipVersion)
}

// invalidateMetadataPromotion仅将已保留的空身份记为墓碑，以使旧配置号的
// 晋升请求失效。authorize须核对复制的取消意图与保留ID；超时由调用方读取
// 真实配置恢复，不能通过移除真实成员来伪造取消完成。
func (g *dragonGroup) invalidateMetadataPromotion(ctx context.Context, marker, version uint64, authorize func() error) error {
	if !g.IsLeader() {
		return ErrNotLeader
	}
	if marker == 0 || version == 0 || authorize == nil {
		return errors.New("cluster: 取消屏障缺少保留身份或持久授权")
	}
	ms, err := syncMembership(ctx, g.nh, metaShardID)
	if err != nil {
		return err
	}
	if ms.ConfigChangeID != version {
		return dragonboat.ErrRejected
	}
	_, removed := ms.Removed[marker]
	if ms.Nodes[marker] != "" || ms.NonVotings[marker] != "" || ms.Witnesses[marker] != "" || removed {
		return errors.New("cluster: 取消屏障身份不是未使用的保留身份")
	}
	if err := authorize(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return g.nh.SyncRequestDeleteReplica(ctx, metaShardID, marker, version)
}

func metadataReplicaCeiling(ms *dragonboat.Membership) uint64 {
	var highest uint64
	for _, members := range []map[uint64]string{ms.Nodes, ms.NonVotings, ms.Witnesses} {
		for id := range members {
			highest = max(highest, id)
		}
	}
	for id := range ms.Removed {
		highest = max(highest, id)
	}
	return highest
}
