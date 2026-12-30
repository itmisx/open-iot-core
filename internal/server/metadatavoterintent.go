package server

import (
	"encoding/json"
	"errors"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 此规划不执行准备或Raft变更。调用者先探测候选，再把返回值与原始
// 整记录CAS；执行前仍须验证同一个意图并再次准备目标。
func planMetadataPromotionIntent(raw []byte, snapshot cluster.MetadataMembership, candidate cluster.Member) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	policy := metadataVoterPolicy(record)
	if record.Version < 5 || policy.Mode != metadataVoterFill || policy.Intent != nil {
		return nil, errPlacementBusy
	}
	if policy.Attempt == ^uint64(0) {
		return nil, errors.New("server: metadata promotion attempts exhausted")
	}
	if snapshot.Configuration == 0 || candidate.MetadataConfiguration() != snapshot.Configuration || candidate.MetadataReplicaID() == 0 || candidate.MetadataReplicaID() > snapshot.ReplicaCeiling {
		return nil, errors.New("server: metadata candidate lacks current credentials")
	}
	// 筛选阶段可以跳过低ID不可达候选，故这里核对候选资格和真实名额，
	// 不重新强制选回失败的低ID节点。所有成员仍参与投票名额计数。
	if _, available, err := metadataVoterCandidate(record, snapshot.Members); err != nil {
		return nil, err
	} else if !available {
		return nil, errPlacementBusy
	}
	found := false
	for _, member := range snapshot.Members {
		if member == candidate {
			found = true
		}
	}
	if !found || !candidate.NonVoting || record.ExcludedNodes[candidate.ID] || record.FencedNodes[candidate.ID] != 0 || placementPolicy(record).Draining[candidate.ID] {
		return nil, errors.New("server: metadata candidate no longer eligible")
	}
	marker, err := nextMetadataCancellationMarker(record, policy, snapshot.ReplicaCeiling)
	if err != nil {
		return nil, err
	}
	if policy.Reserved == nil {
		policy.Reserved = map[uint64]bool{}
	}
	policy.Reserved[marker] = true
	policy.Attempt++
	policy.Intent = &metadataPromotionIntent{Attempt: policy.Attempt, PolicyGeneration: policy.Generation, Node: candidate.ID, Address: candidate.Addr, Replica: candidate.MetadataReplicaID(), Configuration: snapshot.Configuration, CancelMarker: marker, Phase: metadataPromotionPending}
	record.MetadataVoterPolicy = &policy
	next, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	if _, err := decodeShardLayouts(next); err != nil {
		return nil, err
	}
	return next, nil
}

func metadataIntentMember(intent metadataPromotionIntent, snapshot cluster.MetadataMembership) (cluster.Member, error) {
	if intent.Configuration == 0 || snapshot.Configuration != intent.Configuration {
		return cluster.Member{}, errPlacementBusy
	}
	for _, member := range snapshot.Members {
		if member.ID == intent.Node && member.Addr == intent.Address && member.MetadataReplicaID() == intent.Replica && member.MetadataConfiguration() == intent.Configuration && member.NonVoting {
			return member, nil
		}
	}
	return cluster.Member{}, errors.New("server: persisted promotion candidate changed")
}
