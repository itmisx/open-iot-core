package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func (a *adminServer) handlePlacementPolicy(w http.ResponseWriter, r *http.Request) {
	if slices.Contains(a.s.ready.NotReady(), compMeta) || a.s.repl == nil {
		writeAPIError(w, 503, "元数据尚未就绪", "")
		return
	}
	if r.Method == http.MethodGet {
		raw, err := a.s.kv.Get(shardLayoutKey)
		if err != nil {
			writeAPIError(w, 503, "策略暂不可用", "")
			return
		}
		if _, err := decodeShardLayouts(raw); err != nil {
			writeAPIError(w, 503, "策略暂不可用", "")
			return
		}
		var record shardLayoutsRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			writeAPIError(w, 503, "策略暂不可用", "")
			return
		}
		writeJSON(w, 200, map[string]any{"policy": placementPolicy(record), "observation": a.s.automaticObservation.Load(), "placementStatusUrl": "/api/admin/v1/cluster/placement", "retirementStatusUrl": "/api/admin/v1/cluster/retirements"})
		return
	}
	var in struct {
		Mode     string  `json:"mode"`
		Expected *uint64 `json:"expectedPolicyGeneration"`
	}
	if !decodeBody(w, r, &in) {
		return
	}
	if in.Expected == nil || (in.Mode != placementModeManual && in.Mode != placementModeMembers) {
		writeAPIError(w, 400, "必须提供 manual/members 模式和 expectedPolicyGeneration", "")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	err := a.s.requestPlacementPolicy(ctx, in.Mode, *in.Expected)
	a.writePlacementPolicyResult(w, r, err, "SetPlacementPolicy", in.Mode)
}

func (a *adminServer) handlePlacementDrain(w http.ResponseWriter, r *http.Request) {
	if slices.Contains(a.s.ready.NotReady(), compMeta) || a.s.repl == nil {
		writeAPIError(w, 503, "元数据尚未就绪", "")
		return
	}
	var in struct {
		NodeID   cluster.NodeID `json:"nodeId"`
		Expected *uint64        `json:"expectedPolicyGeneration"`
	}
	if !decodeBody(w, r, &in) {
		return
	}
	if in.Expected == nil || in.NodeID == "" {
		writeAPIError(w, 400, "必须提供 nodeId 和 expectedPolicyGeneration", "")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	err := a.s.requestPlacementDrain(ctx, in.NodeID, *in.Expected)
	a.writePlacementPolicyResult(w, r, err, "DrainPlacementNode", string(in.NodeID))
}

func (a *adminServer) writePlacementPolicyResult(w http.ResponseWriter, r *http.Request, err error, action, resource string) {
	switch {
	case errors.Is(err, errInvalidPlacement):
		writeAPIError(w, 400, err.Error(), "")
	case errors.Is(err, errPlacementBusy), errors.Is(err, cluster.ErrNotMember), errors.Is(err, errAutomaticCapacity):
		writeAPIError(w, 409, err.Error(), "查询策略代数、成员和放置状态后重试")
	case errors.Is(err, cluster.ErrPlacementUnchanged):
		writeJSON(w, 200, map[string]any{"status": "unchanged", "statusUrl": "/api/admin/v1/cluster/placement-policy"})
	case err != nil:
		// 503 的文案对运维只说「暂时无法提交」，而真实原因（能力协商、读屏障
		// 还是提案超时）只有这一层知道。不记下来，下一次就只能靠复现去猜。
		a.s.log.Warn("放置策略提交失败", "动作", action, "对象", resource, "错误", err)
		writeAPIError(w, 503, "策略暂时无法提交", "向元数据 leader 提交；结果不确定时先查询策略与放置状态")
	default:
		a.audit(r, action, resource)
		w.Header().Set("Location", "/api/admin/v1/cluster/placement-policy")
		writeJSON(w, 202, map[string]any{"status": "accepted", "statusUrl": "/api/admin/v1/cluster/placement-policy"})
	}
}
