package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

type nodeRetirementStatus struct {
	NodeID cluster.NodeID `json:"nodeId"`
	Phase  string         `json:"phase"`
}

// 完成状态由两份复制事实推导，不依赖协调者内存：已排除身份不能重新
// 接纳；只有线性一致的非空成员表确认其消失，才可标记 removed。
func (s *Server) retirementStatus(ctx context.Context) ([]nodeRetirementStatus, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.repl == nil {
		return nil, errors.New("server: 单机模式没有节点退役")
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return nil, err
	}
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return nil, err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return nil, err
	}
	if len(members) == 0 {
		return nil, errors.New("server: 无法确认退役成员状态")
	}
	present := make(map[cluster.NodeID]bool, len(members))
	for _, member := range members {
		present[member.ID] = true
	}
	out := make([]nodeRetirementStatus, 0, len(record.ExcludedNodes))
	for id := range record.ExcludedNodes {
		phase := "removed"
		if present[id] {
			phase = "pending"
		}
		out = append(out, nodeRetirementStatus{NodeID: id, Phase: phase})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out, nil
}

func (a *adminServer) handleRetirementStatus(w http.ResponseWriter, r *http.Request) {
	// 管理监听可能先于复制装配，元数据就绪锁发布 repl 指针。
	for _, name := range a.s.ready.NotReady() {
		if name == compMeta {
			writeAPIError(w, http.StatusServiceUnavailable, "元数据尚未就绪", "稍后重试")
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	nodes, err := a.s.retirementStatus(ctx)
	if err != nil {
		writeAPIError(w, http.StatusServiceUnavailable, "节点退役状态暂不可用", "稍后重试；不可据此判断退役完成")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}
