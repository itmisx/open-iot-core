package server

import (
	"context"
	"encoding/json"
	"time"
)

// 每轮至多提交一个意图或一个成员变更。跨轮状态只来自复制记录和
// 真实Raft成员表；本地成功/超时不能成为下一轮的授权来源。
func (s *Server) reconcileMetadataVoters(ctx context.Context) (string, error) {
	raw, record, err := s.readPlacementRecord(ctx)
	if err != nil {
		return "waiting-metadata", err
	}
	policy := metadataVoterPolicy(record)
	if policy.Intent == nil && policy.Mode != metadataVoterFill {
		return "manual", nil
	}
	snapshot, err := s.repl.ReadMetadataMembership(ctx)
	if err != nil {
		return "waiting-membership", err
	}
	if policy.Intent != nil {
		intent := *policy.Intent
		outcome, err := observeMetadataPromotion(intent, snapshot)
		if err != nil {
			return "waiting-recovery", err
		}
		if outcome != metadataPromotionUnresolved {
			// 此处仅放弃/完成内部尝试；外部动作仍绑定其原始记录，不能
			// 在本次释放后沿用旧授权。外部最终CAS失败须交还请求者。
			policy.Intent = nil
			record.MetadataVoterPolicy = &policy
			after, err := json.Marshal(record)
			if err != nil {
				return "waiting-recovery", err
			}
			return string(outcome), s.commitPlacementIntent(ctx, raw, after)
		}
		if intent.Phase == metadataPromotionPending {
			ineligible := policy.Mode != metadataVoterFill || record.ExcludedNodes[intent.Node] || record.FencedNodes[intent.Node] != 0 || placementPolicy(record).Draining[intent.Node]
			if ineligible {
				after, err := planCancelMetadataPromotion(raw, intent.Node, intent.Attempt)
				if err != nil {
					return "waiting-cancellation", err
				}
				return "cancelling", s.commitPlacementIntent(ctx, raw, after)
			}
			// 准备是只读探测。失败后先持久化取消，后续配置屏障阻止迟到
			// 原请求，再允许选择另一候选；这里不直接清意图或换配置号。
			member, err := metadataIntentMember(intent, snapshot)
			if err != nil {
				return "waiting-recovery", err
			}
			probe, cancel := context.WithTimeout(ctx, metadataCandidateProbeTimeout)
			err = s.repl.PrepareMetadataPromotion(probe, member)
			cancel()
			if err != nil {
				after, planErr := planCancelMetadataPromotion(raw, intent.Node, intent.Attempt)
				if planErr != nil {
					return "waiting-cancellation", planErr
				}
				if commitErr := s.commitPlacementIntent(ctx, raw, after); commitErr != nil {
					return "waiting-cancellation", commitErr
				}
				return "cancelling", err
			}
		}
		_, err = s.advanceMetadataPromotion(ctx, raw, record, snapshot)
		if intent.Phase == metadataPromotionCancelling {
			return "cancelling", err
		}
		return "promoting", err
	}
	if _, available, err := metadataVoterCandidate(record, snapshot.Members); err != nil {
		return "waiting-candidate", err
	} else if !available {
		return "stable", nil
	}
	// 不能靠过去的协商为重启/降级节点授权；每个新尝试都重新协商准备。
	prepared, err := s.confirmPolicyCapabilities(ctx, raw, record, metadataVoterCapability)
	if err != nil {
		return "waiting-capabilities", err
	}
	if err := json.Unmarshal(prepared, &record); err != nil {
		return "waiting-metadata", err
	}
	snapshot, err = s.repl.ReadMetadataMembership(ctx)
	if err != nil {
		return "waiting-membership", err
	}
	candidate, found, err := preparedMetadataVoterCandidate(ctx, record, snapshot.Members, s.repl.PrepareMetadataPromotion)
	if err != nil {
		return "waiting-candidate", err
	}
	if !found {
		return "stable", nil
	}
	after, err := planMetadataPromotionIntent(prepared, snapshot, candidate)
	if err != nil {
		return "waiting-intent", err
	}
	if err := s.commitPlacementIntent(ctx, prepared, after); err != nil {
		return "waiting-intent", err
	}
	return "prepared", nil
}

type metadataVoterObservation struct {
	Phase      string `json:"phase"`
	Error      string `json:"error,omitempty"`
	ObservedAt int64  `json:"observedAt"`
}

func (s *Server) runMetadataVoters(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if s.repl == nil || !s.repl.IsLeader() {
				continue
			}
			step, cancel := context.WithTimeout(ctx, 15*time.Second)
			phase, err := s.reconcileMetadataVoters(step)
			cancel()
			observation := &metadataVoterObservation{Phase: phase, ObservedAt: time.Now().UnixMilli()}
			if err != nil {
				observation.Error = err.Error()
			}
			s.metadataVoterObservation.Store(observation)
		}
	}
}
