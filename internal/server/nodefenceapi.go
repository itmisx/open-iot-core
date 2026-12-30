package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sort"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

var errInvalidNodeFence = errors.New("server: invalid node fence request")

func (s *Server) requestNodeFence(ctx context.Context, id cluster.NodeID, expected uint64) (uint64, bool, error) {
	return s.requestNodeFenceReplacement(ctx, id, expected, "", nil)
}

func (s *Server) requestNodeFenceReplacement(ctx context.Context, id cluster.NodeID, expected uint64, replacement cluster.NodeID, generations map[string]uint64) (uint64, bool, error) {
	if replacement == id || (replacement == "" && generations != nil) || (replacement != "" && len(generations) == 0) {
		return 0, false, errInvalidNodeFence
	}
	if id == "" {
		return 0, false, errInvalidNodeFence
	}
	if s.repl == nil || !s.repl.IsLeader() {
		return 0, false, cluster.ErrNotLeader
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return 0, false, err
	}
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return 0, false, err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return 0, false, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return 0, false, err
	}
	if generation := record.FencedNodes[id]; generation != 0 {
		if replacement != "" && record.FenceReplacements[id] != replacement {
			return 0, false, errPlacementBusy
		}
		return generation, false, nil
	}
	if expected != record.FenceGeneration {
		return 0, false, errPlacementBusy
	}
	// A departing source may fail during evacuation. Its existing target can
	// continue unchanged when no target shard retains that identity.
	for _, state := range record.States {
		for _, replicas := range state.Target {
			if _, retained := replicas[id]; retained && replacement == "" {
				return 0, false, errPlacementBusy
			}
		}
	}
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return 0, false, err
	}
	known := false
	replacementAddress := ""
	for _, member := range members {
		known = known || member.ID == id
		if member.ID == replacement {
			replacementAddress = member.Addr
		}
	}
	if !known || (replacement != "" && replacementAddress == "") {
		return 0, false, cluster.ErrNotMember
	}
	after, err := planAdmittedNodeFenceRecord(raw, id)
	if err != nil {
		return 0, false, err
	}
	if replacement != "" {
		after, err = planFenceReplacementRecord(after, id, replacement, replacementAddress, generations)
		if err != nil {
			return 0, false, err
		}
	}
	var next shardLayoutsRecord
	if err := json.Unmarshal(after, &next); err != nil {
		return 0, false, err
	}
	participants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return 0, false, err
	}
	// Candidate omission is used only for a read-only capability probe. It is
	// not authority to modify replicas or install a source fence before commit.
	for _, name := range []string{"session", "shadow"} {
		state, ok := record.States[name]
		if !ok {
			continue
		}
		group, capability := s.shards, sessionSourceFenceCapability
		if name == "shadow" {
			group, capability = s.shadowShards.Load(), shadowSourceFenceCapability
		}
		if group == nil {
			return 0, false, errors.New("server: fence group unavailable")
		}
		agreement, err := group.NegotiateSourceFenceCapabilities(ctx, state, participants, next.FencedNodes)
		if err != nil {
			return 0, false, err
		}
		if err := agreement.ValidateSourceFenceFor(state, next.FencedNodes); err != nil {
			return 0, false, err
		}
		if replacement != "" && !slices.Contains(agreement.Common, cluster.PlacementReplanCapability) {
			return 0, false, errors.New("server: survivor lacks placement replacement capability")
		}
		for _, required := range []string{serviceLeaseCapability, serviceFenceCapability, capability, fencedRetirementCapability, cluster.FencedPlacementRecoveryCapability, cluster.MigrationSourceFenceCapability} {
			if !slices.Contains(agreement.Common, required) {
				return 0, false, errors.New("server: survivor lacks fence/recovery capability")
			}
		}
	}
	currentParticipants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return 0, false, err
	}
	if !slices.Equal(participants, currentParticipants) {
		return 0, false, errPlacementBusy
	}
	if err := s.commitMetadataNodeAction(ctx, raw, after, id); err != nil {
		return 0, false, err
	}
	return next.FencedNodes[id], true, nil
}

func (a *adminServer) handleRequestNodeFence(w http.ResponseWriter, r *http.Request) {
	if slices.Contains(a.s.ready.NotReady(), compMeta) {
		writeAPIError(w, 503, "元数据尚未就绪", "")
		return
	}
	var in struct {
		NodeID      cluster.NodeID    `json:"nodeId"`
		Expected    *uint64           `json:"expectedFenceGeneration"`
		Replacement cluster.NodeID    `json:"replacementNodeId,omitempty"`
		Generations map[string]uint64 `json:"expectedPlacementGenerations,omitempty"`
	}
	if !decodeBody(w, r, &in) {
		return
	}
	if in.Expected == nil || in.NodeID == "" {
		writeAPIError(w, 400, "必须提供 nodeId 和 expectedFenceGeneration", "")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	generation, changed, err := a.s.requestNodeFenceReplacement(ctx, in.NodeID, *in.Expected, in.Replacement, in.Generations)
	switch {
	case errors.Is(err, errInvalidNodeFence):
		writeAPIError(w, 400, err.Error(), "")
	case errors.Is(err, errPlacementBusy), errors.Is(err, cluster.ErrNotMember), errors.Is(err, cluster.ErrPlacementUnchanged):
		writeAPIError(w, 409, err.Error(), "先查询围栏和放置状态；目标仍保留故障节点时须指定可用替换节点及各组代数")
	case err != nil:
		writeAPIError(w, 503, "暂时无法提交节点围栏", "向元数据 leader 提交；结果不确定时先查询，勿推断已完成隔离")
	default:
		code, status := http.StatusOK, "unchanged"
		if changed {
			code, status = http.StatusAccepted, "accepted"
			if in.Replacement == "" {
				a.audit(r, "FenceClusterNode", string(in.NodeID))
			} else {
				a.audit(r, "FenceAndReplaceClusterNode", string(in.NodeID)+"->"+string(in.Replacement))
			}
		}
		w.Header().Set("Location", "/api/admin/v1/cluster/fences")
		response := map[string]any{"status": status, "nodeId": in.NodeID, "generation": generation, "statusUrl": "/api/admin/v1/cluster/fences"}
		if in.Replacement != "" {
			response["replacementNodeId"] = in.Replacement
			response["placementStatusUrl"] = "/api/admin/v1/cluster/placement"
		}
		writeJSON(w, code, response)
	}
}

type nodeFenceStatus struct {
	NodeID     cluster.NodeID `json:"nodeId"`
	Generation uint64         `json:"generation"`
	Phase      string         `json:"phase"`
}

func (a *adminServer) handleNodeFenceStatus(w http.ResponseWriter, r *http.Request) {
	if slices.Contains(a.s.ready.NotReady(), compMeta) || a.s.repl == nil {
		writeAPIError(w, 503, "元数据尚未就绪", "")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := a.s.repl.Barrier(5 * time.Second); err != nil {
		writeAPIError(w, 503, "无法确认围栏状态", "")
		return
	}
	raw, err := a.s.kv.Get(shardLayoutKey)
	if err != nil {
		writeAPIError(w, 503, "无法读取围栏状态", "")
		return
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		writeAPIError(w, 503, "围栏状态无效", "")
		return
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		writeAPIError(w, 503, "围栏状态无效", "")
		return
	}
	members, err := a.s.repl.ReadMembers(ctx)
	if err != nil {
		writeAPIError(w, 503, "无法确认成员状态", "")
		return
	}
	present := map[cluster.NodeID]bool{}
	for _, member := range members {
		present[member.ID] = true
	}
	nodes := make([]nodeFenceStatus, 0, len(record.FencedNodes))
	for id, generation := range record.FencedNodes {
		phase := "data-evacuated"
		for _, state := range record.States {
			for _, replicas := range state.Current {
				if _, ok := replicas[id]; ok {
					phase = "fence-recorded"
				}
			}
		}
		for _, state := range record.States {
			if state.Target != nil {
				phase = "migrating"
			}
		}
		if record.ExcludedNodes[id] {
			phase = "retiring"
			if !present[id] {
				phase = "removed"
			}
		}
		nodes = append(nodes, nodeFenceStatus{NodeID: id, Generation: generation, Phase: phase})
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].NodeID < nodes[j].NodeID })
	writeJSON(w, 200, map[string]any{"fenceGeneration": record.FenceGeneration, "nodes": nodes})
}
