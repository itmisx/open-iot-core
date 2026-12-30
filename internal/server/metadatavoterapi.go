package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func (a *adminServer) handleMetadataVoterPolicy(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	if r.Method == http.MethodGet {
		_, record, err := a.s.readPlacementRecord(ctx)
		if err != nil {
			writeAPIError(w, 503, "投票策略暂不可用", "请向元数据leader查询")
			return
		}
		writeJSON(w, 200, map[string]any{"policy": metadataVoterPolicy(record), "observation": a.s.metadataVoterObservation.Load()})
		return
	}
	var in struct {
		Mode     string  `json:"mode"`
		Expected *uint64 `json:"expectedPolicyGeneration"`
	}
	if !decodeBody(w, r, &in) {
		return
	}
	if in.Expected == nil || (in.Mode != metadataVoterManual && in.Mode != metadataVoterFill) {
		writeAPIError(w, 400, "必须提供manual/fill和expectedPolicyGeneration", "")
		return
	}
	err := a.s.requestMetadataVoterPolicy(ctx, in.Mode, *in.Expected)
	switch {
	case errors.Is(err, cluster.ErrPlacementUnchanged):
		writeJSON(w, 200, map[string]string{"status": "unchanged"})
	case errors.Is(err, errPlacementBusy):
		writeAPIError(w, 409, "策略或布局已变化", "查询后重新提交")
	case err != nil:
		writeAPIError(w, 503, "投票策略暂无法提交", "向元数据leader提交；结果不确定时先查询")
	default:
		a.audit(r, "SetMetadataVoterPolicy", in.Mode)
		w.Header().Set("Location", "/api/admin/v1/cluster/metadata-voter-policy")
		writeJSON(w, 202, map[string]string{"status": "accepted"})
	}
}
