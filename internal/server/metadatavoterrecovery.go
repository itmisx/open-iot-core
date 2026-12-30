package server

import (
	"encoding/json"
	"errors"
	"reflect"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

type metadataPromotionOutcome string

const (
	metadataPromotionUnresolved  metadataPromotionOutcome = "unresolved"
	metadataPromotionCommitted   metadataPromotionOutcome = "committed"
	metadataPromotionInvalidated metadataPromotionOutcome = "invalidated"
)

// 结果只来自权威成员读取。请求返回超时不证明未提交，取消屏障成功
// 也不能推翻已经赢得同一配置号的晋升。配置号未推进时不释放意图。
func observeMetadataPromotion(intent metadataPromotionIntent, snapshot cluster.MetadataMembership) (metadataPromotionOutcome, error) {
	if intent.Configuration == 0 || intent.Replica == 0 || intent.Node == "" || intent.Address == "" || snapshot.Configuration < intent.Configuration || len(snapshot.Members) == 0 {
		return metadataPromotionUnresolved, errors.New("server: invalid metadata recovery snapshot")
	}
	seen := map[cluster.NodeID]bool{}
	var target *cluster.Member
	for i := range snapshot.Members {
		member := &snapshot.Members[i]
		if member.MetadataConfiguration() != snapshot.Configuration || member.MetadataReplicaID() == 0 || seen[member.ID] {
			return metadataPromotionUnresolved, errors.New("server: inconsistent metadata recovery credentials")
		}
		seen[member.ID] = true
		if member.ID == intent.Node || member.MetadataReplicaID() == intent.Replica {
			if member.ID != intent.Node || member.MetadataReplicaID() != intent.Replica || member.Addr != intent.Address {
				return metadataPromotionUnresolved, errors.New("server: metadata recovery identity mismatch")
			}
			target = member
		}
	}
	if snapshot.Configuration == intent.Configuration {
		if target == nil || !target.NonVoting {
			return metadataPromotionUnresolved, errors.New("server: unchanged configuration contradicts promotion intent")
		}
		return metadataPromotionUnresolved, nil
	}
	if target != nil && !target.NonVoting {
		return metadataPromotionCommitted, nil
	}
	return metadataPromotionInvalidated, nil
}

// 最终动作接收已清除意图的候选字节，但调用方只提交最后返回的整记录。
// 不向存储写中间状态，原始before仍是含取消意图的记录。
func planMetadataCancellationCompletion(raw []byte, attempt uint64, snapshot cluster.MetadataMembership, finalize func([]byte) ([]byte, error)) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	policy := metadataVoterPolicy(record)
	if policy.Intent == nil || policy.Intent.Attempt != attempt || policy.Intent.Phase != metadataPromotionCancelling {
		return nil, errPlacementBusy
	}
	if _, err := observeMetadataPromotion(*policy.Intent, snapshot); err != nil {
		return nil, err
	}
	next, err := finishMetadataPromotionCancellation(policy, attempt, snapshot.Configuration)
	if err != nil {
		return nil, err
	}
	if finalize == nil {
		return nil, errors.New("server: cancellation completion requires explicit final action")
	}
	record.MetadataVoterPolicy = &next
	intermediate, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	after, err := finalize(intermediate)
	if err != nil {
		return nil, err
	}
	if _, err := decodeShardLayouts(after); err != nil {
		return nil, err
	}
	var final shardLayoutsRecord
	if err := json.Unmarshal(after, &final); err != nil {
		return nil, err
	}
	if !reflect.DeepEqual(final.MetadataVoterPolicy, &next) {
		return nil, errors.New("server: final action changed metadata cancellation result")
	}
	return after, nil
}
