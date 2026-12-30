package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
)

// 准备请求不改变角色。只在候选自身读屏障完成并验证精确配置后返回，
// 协调者仍须把准备结果绑定原意图和配置号，不能缓存后用于新的晋升尝试。
type metadataPreparation struct {
	Node          NodeID `json:"node"`
	Address       string `json:"address"`
	Replica       uint64 `json:"replica"`
	Configuration uint64 `json:"configuration"`
}

func (g *TLSGroup) prepareMetadataPromotion(ctx context.Context, member Member) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !member.NonVoting || member.ID == "" || member.Addr == "" || member.replicaID == 0 || member.membershipVersion == 0 {
		return errors.New("cluster: 元数据准备缺少候选凭据")
	}
	request := metadataPreparation{member.ID, member.Addr, member.replicaID, member.membershipVersion}
	if member.ID == g.id {
		return g.prepareMetadataLocal(ctx, request)
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return err
	}
	// 地址取自本次权威读取；证书必须匹配候选身份，不能经leader代做屏障。
	pc, err := g.dialOwnContext(ctx, member.ID, member.Addr)
	if err != nil {
		return err
	}
	defer pc.close()
	stop := context.AfterFunc(ctx, pc.close)
	defer stop()
	resp, err := pc.exchange(&wireMsg{Kind: wireMetadataPrepareKind, From: string(g.id), Data: raw}, g.reqTO)
	if err != nil {
		return err
	}
	return errFromWire(resp)
}

func (g *TLSGroup) dispatchMetadataPreparation(ctx context.Context, raw []byte) error {
	if len(raw) == 0 || len(raw) > 4096 {
		return errors.New("cluster: 无效元数据准备请求大小")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var request metadataPreparation
	if err := decoder.Decode(&request); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("cluster: 元数据准备请求含尾随数据")
	}
	return g.prepareMetadataLocal(ctx, request)
}

func (g *TLSGroup) prepareMetadataLocal(ctx context.Context, request metadataPreparation) error {
	if g.draining.Load() {
		return ErrDraining
	}
	group, ok := g.g().(*dragonGroup)
	if !ok {
		return ErrNotMember
	}
	if request.Node != g.id || request.Replica == 0 || request.Replica != group.replica || request.Address == "" || request.Configuration == 0 {
		return errors.New("cluster: 元数据准备目标身份不符")
	}
	// SyncRead等待本地应用线程越过ReadIndex；仅查询leader或比较心跳不足以证明追平。
	if err := retryReadBarrier(ctx, func() error { return syncBarrier(ctx, group.nh, metaShardID) }); err != nil {
		return err
	}
	membership, err := syncMembership(ctx, group.nh, metaShardID)
	if err != nil {
		return err
	}
	if membership.ConfigChangeID != request.Configuration || membership.NonVotings[request.Replica] != request.Address {
		return errors.New("cluster: 元数据准备配置或候选角色已过期")
	}
	if g.draining.Load() {
		return ErrDraining
	}
	return ctx.Err()
}
