package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 每次提交前重新检查完整意图。普通布局CAS不能使已发出的配置请求
// 失效，所以Raft操作仍固定原配置号，取消由独立配置屏障负责。
func (s *Server) authorizeMetadataPromotion(ctx context.Context, expected []byte, intent metadataPromotionIntent) error {
	raw, record, err := s.readPlacementRecord(ctx)
	if err != nil {
		return err
	}
	if !bytes.Equal(raw, expected) || record.MetadataVoterPolicy == nil || record.MetadataVoterPolicy.Intent == nil || *record.MetadataVoterPolicy.Intent != intent {
		return errPlacementBusy
	}
	if intent.Phase == metadataPromotionPending {
		if record.MetadataVoterPolicy.Mode != metadataVoterFill || record.ExcludedNodes[intent.Node] || record.FencedNodes[intent.Node] != 0 || placementPolicy(record).Draining[intent.Node] {
			return errors.New("server: promotion candidate authorization revoked")
		}
	}
	return nil
}

// 单步执行已经持久化的尝试，不创建新意图，也不刷新失败尝试的配置号。
// 返回值只描述这次观察；即使提交返回成功也留待下一次权威读取确认结果。
func (s *Server) advanceMetadataPromotion(ctx context.Context, raw []byte, record shardLayoutsRecord, snapshot cluster.MetadataMembership) (metadataPromotionOutcome, error) {
	policy := metadataVoterPolicy(record)
	if policy.Intent == nil {
		return metadataPromotionUnresolved, errPlacementBusy
	}
	intent := *policy.Intent
	outcome, err := observeMetadataPromotion(intent, snapshot)
	if err != nil {
		return outcome, err
	}
	if outcome != metadataPromotionUnresolved {
		return outcome, nil
	}
	authorize := func() error { return s.authorizeMetadataPromotion(ctx, raw, intent) }
	if intent.Phase == metadataPromotionCancelling {
		err = s.repl.InvalidateMetadataPromotion(ctx, intent.CancelMarker, intent.Configuration, authorize)
		return metadataPromotionUnresolved, err
	}
	member, err := metadataIntentMember(intent, snapshot)
	if err != nil {
		return metadataPromotionUnresolved, err
	}
	err = s.repl.PromoteMetadataMember(ctx, member, record.MetadataVoterLimit, authorize)
	return metadataPromotionUnresolved, err
}

func planCancelMetadataPromotion(raw []byte, node cluster.NodeID, attempt uint64) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	policy, err := cancelMetadataPromotion(metadataVoterPolicy(record), node, attempt)
	if err != nil {
		return nil, err
	}
	record.MetadataVoterPolicy = &policy
	return json.Marshal(record)
}
