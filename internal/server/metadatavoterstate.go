package server

import (
	"errors"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

const metadataVoterManual = "manual"
const metadataVoterFill = "fill"
const metadataPromotionPending = "pending"
const metadataPromotionCancelling = "cancelling"

// 这是v5整记录的一部分。保留身份不会随意图完成而回收，否则迟到的取消
// 请求可能删除复用同一副本号的新成员。Generation只标识策略，Attempt标识
// 单次晋升；关闭后重新开启不能复活已取消尝试。
type metadataVoterPolicyRecord struct {
	Generation uint64                   `json:"generation"`
	Mode       string                   `json:"mode"`
	Attempt    uint64                   `json:"attempt"`
	Reserved   map[uint64]bool          `json:"reserved,omitempty"`
	Intent     *metadataPromotionIntent `json:"intent,omitempty"`
}

type metadataPromotionIntent struct {
	Attempt          uint64         `json:"attempt"`
	PolicyGeneration uint64         `json:"policy_generation"`
	Node             cluster.NodeID `json:"node"`
	Address          string         `json:"address"`
	Replica          uint64         `json:"replica"`
	Configuration    uint64         `json:"configuration"`
	CancelMarker     uint64         `json:"cancel_marker"`
	Phase            string         `json:"phase"`
}

func validateMetadataVoterPolicy(p metadataVoterPolicyRecord, record shardLayoutsRecord) error {
	if p.Generation == 0 || (p.Mode != metadataVoterManual && p.Mode != metadataVoterFill) || record.MetadataVoterLimit == 0 {
		return errors.New("server: invalid bounded metadata voter policy")
	}
	used := map[uint64]bool{}
	for _, id := range record.MetadataIdentities {
		used[id] = true
	}
	if initial := record.Groups["session"]; initial != nil {
		for _, id := range initial.Replicas {
			used[id] = true
		}
	}
	for id, reserved := range p.Reserved {
		if id == 0 || !reserved || used[id] {
			return errors.New("server: reserved metadata identity collides with admission")
		}
	}
	in := p.Intent
	if in == nil {
		return nil
	}
	if in.Attempt == 0 || in.Attempt != p.Attempt || in.PolicyGeneration == 0 || in.PolicyGeneration > p.Generation || in.Node == "" || in.Address == "" || in.Replica == 0 || in.Configuration == 0 || in.CancelMarker == 0 || in.CancelMarker == in.Replica || !p.Reserved[in.CancelMarker] {
		return errors.New("server: invalid metadata promotion intent")
	}
	if in.Phase != metadataPromotionPending && in.Phase != metadataPromotionCancelling {
		return errors.New("server: invalid metadata promotion phase")
	}
	if in.Phase == metadataPromotionPending && (p.Mode != metadataVoterFill || in.PolicyGeneration != p.Generation) {
		return errors.New("server: pending promotion outlives its policy authorization")
	}
	bound := record.MetadataIdentities[in.Node]
	if bound == 0 && record.Groups["session"] != nil {
		bound = record.Groups["session"].Replicas[in.Node]
	}
	if bound != in.Replica {
		return errors.New("server: metadata promotion identity is not durably bound")
	}
	return nil
}

// raftCeiling必须来自真实成员及Removed集合；记录中的接纳/保留绑定则与
// 分配结果同一次CAS提交，因此并发接纳与取消不会占用相同身份。
func nextMetadataCancellationMarker(record shardLayoutsRecord, policy metadataVoterPolicyRecord, raftCeiling uint64) (uint64, error) {
	highest := raftCeiling
	for _, id := range record.MetadataIdentities {
		highest = max(highest, id)
	}
	if initial := record.Groups["session"]; initial != nil {
		for _, id := range initial.Replicas {
			highest = max(highest, id)
		}
	}
	for id := range policy.Reserved {
		highest = max(highest, id)
	}
	if highest == ^uint64(0) {
		return 0, errors.New("server: metadata replica identities exhausted")
	}
	return highest + 1, nil
}

func changeMetadataVoterMode(p metadataVoterPolicyRecord, mode string, expected uint64) (metadataVoterPolicyRecord, error) {
	if mode != metadataVoterManual && mode != metadataVoterFill {
		return p, errInvalidPlacement
	}
	if p.Generation != expected {
		return p, errPlacementBusy
	}
	if p.Mode == mode {
		return p, cluster.ErrPlacementUnchanged
	}
	if p.Generation == ^uint64(0) {
		return p, errors.New("server: metadata voter policy generation exhausted")
	}
	p.Generation++
	p.Mode = mode
	if p.Intent != nil {
		intent := *p.Intent
		// 任一策略变化均使旧授权进入取消；重新启用也不能恢复旧pending。
		intent.Phase = metadataPromotionCancelling
		p.Intent = &intent
	}
	return p, nil
}

// 返回值只供同一整记录CAS使用，不能先清空意图再单独提交排空/围栏。
// 配置号必须严格推进；缺失配置或回退不能被解释为旧请求已失效。
func finishMetadataPromotionCancellation(p metadataVoterPolicyRecord, attempt, currentConfiguration uint64) (metadataVoterPolicyRecord, error) {
	if p.Intent == nil || p.Intent.Attempt != attempt || p.Intent.Phase != metadataPromotionCancelling {
		return p, errPlacementBusy
	}
	if currentConfiguration <= p.Intent.Configuration {
		return p, errors.New("server: metadata cancellation has no committed configuration barrier")
	}
	p.Intent = nil
	return p, nil
}

func cancelMetadataPromotion(p metadataVoterPolicyRecord, node cluster.NodeID, attempt uint64) (metadataVoterPolicyRecord, error) {
	if p.Intent == nil || p.Intent.Node != node || p.Intent.Attempt != attempt {
		return p, errPlacementBusy
	}
	intent := *p.Intent
	intent.Phase = metadataPromotionCancelling
	p.Intent = &intent
	return p, nil
}
