package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 外部动作持有返回的确切before，并仅用一次CAS提交finalize结果。
// 后台若先释放取消意图，最终CAS必须失败，不能重读并沿用旧授权。
func (s *Server) prepareMetadataNodeCancellation(ctx context.Context, raw []byte, node cluster.NodeID) ([]byte, *metadataPromotionIntent, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, nil, err
	}
	policy := metadataVoterPolicy(record)
	if policy.Intent == nil || policy.Intent.Node != node {
		return raw, nil, nil
	}
	intent := *policy.Intent
	if intent.Phase != metadataPromotionCancelling {
		after, err := planCancelMetadataPromotion(raw, node, intent.Attempt)
		if err != nil {
			return nil, nil, err
		}
		if err := s.commitPlacementIntent(ctx, raw, after); err != nil {
			return nil, nil, err
		}
		raw = after
		intent.Phase = metadataPromotionCancelling
	}
	snapshot, err := s.repl.ReadMetadataMembership(ctx)
	if err != nil {
		return nil, nil, err
	}
	outcome, err := observeMetadataPromotion(intent, snapshot)
	if err != nil {
		return nil, nil, err
	}
	if outcome == metadataPromotionUnresolved {
		err = s.repl.InvalidateMetadataPromotion(ctx, intent.CancelMarker, intent.Configuration, func() error { return s.authorizeMetadataPromotion(ctx, raw, intent) })
		if err != nil {
			return nil, nil, err
		}
		snapshot, err = s.repl.ReadMetadataMembership(ctx)
		if err != nil {
			return nil, nil, err
		}
		outcome, err = observeMetadataPromotion(intent, snapshot)
		if err != nil {
			return nil, nil, err
		}
	}
	if outcome == metadataPromotionUnresolved {
		return nil, nil, errors.New("server: metadata cancellation is still pending")
	}
	current, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return nil, nil, err
	}
	if !bytes.Equal(current, raw) {
		return nil, nil, errPlacementBusy
	}
	return raw, &intent, nil
}

// planned已经过外部动作全部校验；取消阶段只能改变投票意图。将完成后
// 的投票策略嵌回原计划，保留该请求的围栏/排除/替换目标和原CAS授权。
func (s *Server) commitMetadataNodeAction(ctx context.Context, before, planned []byte, node cluster.NodeID) error {
	guarded, intent, err := s.prepareMetadataNodeCancellation(ctx, before, node)
	if err != nil {
		return err
	}
	if intent == nil {
		return s.commitPlacementIntent(ctx, before, planned)
	}
	snapshot, err := s.repl.ReadMetadataMembership(ctx)
	if err != nil {
		return err
	}
	after, err := planMetadataCancellationCompletion(guarded, intent.Attempt, snapshot, func(candidate []byte) ([]byte, error) {
		return mergeMetadataCancellationAction(candidate, planned, node)
	})
	if err != nil {
		return err
	}
	return s.commitPlacementIntent(ctx, guarded, after)
}

func mergeMetadataCancellationAction(candidate, planned []byte, node cluster.NodeID) ([]byte, error) {
	if _, err := decodeShardLayouts(candidate); err != nil {
		return nil, err
	}
	if _, err := decodeShardLayouts(planned); err != nil {
		return nil, err
	}
	var final, completed shardLayoutsRecord
	if err := json.Unmarshal(planned, &final); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(candidate, &completed); err != nil {
		return nil, err
	}
	if !final.ExcludedNodes[node] && final.FencedNodes[node] == 0 && !placementPolicy(final).Draining[node] {
		return nil, errors.New("server: final metadata action does not exclude candidate")
	}
	final.MetadataVoterPolicy = completed.MetadataVoterPolicy
	return json.Marshal(final)
}
