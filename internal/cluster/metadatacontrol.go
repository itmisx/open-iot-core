package cluster

import (
	"context"
	"errors"
)

// MetadataMembership只承载权威读取结果，不是晋升授权。成员内的私有凭据
// 仍绑定这一次配置号；调用方不得从持久化JSON重建这些凭据。
type MetadataMembership struct {
	Members        []Member
	Configuration  uint64
	ReplicaCeiling uint64
}

func (g *TLSGroup) ReadMetadataMembership(ctx context.Context) (MetadataMembership, error) {
	group, ok := g.g().(*dragonGroup)
	if !ok {
		return MetadataMembership{}, ErrNotMember
	}
	members, err := g.ReadMembers(ctx)
	if err != nil {
		return MetadataMembership{}, err
	}
	actual, err := syncMembership(ctx, group.nh, metaShardID)
	if err != nil {
		return MetadataMembership{}, err
	}
	if len(actual.Witnesses) != 0 || len(members) != len(actual.Nodes)+len(actual.NonVotings) {
		return MetadataMembership{}, errors.New("cluster: metadata membership changed during identity resolution")
	}
	for _, member := range members {
		address := actual.Nodes[member.replicaID]
		if member.NonVoting {
			address = actual.NonVotings[member.replicaID]
		}
		if member.membershipVersion != actual.ConfigChangeID || address != member.Addr {
			return MetadataMembership{}, errors.New("cluster: metadata membership changed during identity resolution")
		}
	}
	return MetadataMembership{Members: members, Configuration: actual.ConfigChangeID, ReplicaCeiling: metadataReplicaCeiling(actual)}, nil
}

func (m Member) MetadataConfiguration() uint64 { return m.membershipVersion }

func (g *TLSGroup) PrepareMetadataPromotion(ctx context.Context, member Member) error {
	return g.prepareMetadataPromotion(ctx, member)
}

// 执行端再次准备候选，避免只凭生成意图之前的探测结果晋升。
// authorize必须核对仍有效的持久意图；成员配置号始终保持不变。
func (g *TLSGroup) PromoteMetadataMember(ctx context.Context, member Member, limit uint64, authorize func() error) error {
	group, ok := g.g().(*dragonGroup)
	if !ok {
		return ErrNotMember
	}
	if authorize == nil {
		return errors.New("cluster: metadata promotion requires durable authorization")
	}
	return group.promoteKnownMember(ctx, member, limit, func() error {
		if err := g.prepareMetadataPromotion(ctx, member); err != nil {
			return err
		}
		return authorize()
	})
}

func (g *TLSGroup) InvalidateMetadataPromotion(ctx context.Context, marker, configuration uint64, authorize func() error) error {
	group, ok := g.g().(*dragonGroup)
	if !ok {
		return ErrNotMember
	}
	return group.invalidateMetadataPromotion(ctx, marker, configuration, authorize)
}
