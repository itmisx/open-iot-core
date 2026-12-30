package server

import (
	"errors"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 仅选择下一名候选；不证明追平，也不授权晋升。调用方仍须持久化意图，
// 在目标执行元数据屏障，并用最新配置号绑定容量校验与实际晋升。
func metadataVoterCandidate(record shardLayoutsRecord, members []cluster.Member) (cluster.Member, bool, error) {
	var candidate cluster.Member
	limit := record.MetadataVoterLimit
	if limit == 0 {
		return candidate, false, errors.New("server: automatic voter selection requires a bounded voter limit")
	}
	seen := map[cluster.NodeID]bool{}
	addresses := map[string]bool{}
	voters := uint64(0)
	for _, member := range members {
		if member.ID == "" || member.Addr == "" || seen[member.ID] || addresses[member.Addr] {
			return cluster.Member{}, false, errors.New("server: invalid authoritative voter membership")
		}
		seen[member.ID], addresses[member.Addr] = true, true
		if !member.NonVoting {
			// 围栏或失联不等于已从Raft移除，仍占用真实投票名额。
			voters++
			continue
		}
		if record.ExcludedNodes[member.ID] || record.FencedNodes[member.ID] != 0 || placementPolicy(record).Draining[member.ID] {
			continue
		}
		if candidate.ID == "" || member.ID < candidate.ID {
			candidate = member
		}
	}
	if voters == 0 {
		return cluster.Member{}, false, errors.New("server: automatic voter selection cannot bootstrap a lost quorum")
	}
	if voters >= limit || candidate.ID == "" {
		return cluster.Member{}, false, nil
	}
	return candidate, true, nil
}
