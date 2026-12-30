package server

import (
	"errors"
	"net/http"
	"strings"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func (a *adminServer) handleRequestPlacement(w http.ResponseWriter, r *http.Request) {
	// 管理监听先于复制组装配；元数据就绪的锁也发布了 repl 指针。
	// 此处不能要求全部数据分片就绪，否则新节点无法接收首次放置意图。
	for _, name := range a.s.ready.NotReady() {
		if name == compMeta {
			writeAPIError(w, http.StatusServiceUnavailable, "元数据尚未就绪", "等待元数据恢复后向 leader 提交")
			return
		}
	}
	var in struct {
		Nodes []cluster.NodeID `json:"nodes"`
	}
	if !decodeBody(w, r, &in) {
		return
	}
	err := a.s.requestPlacement(r.Context(), in.Nodes)
	switch {
	case errors.Is(err, cluster.ErrPlacementUnchanged):
		writeJSON(w, http.StatusOK, map[string]any{"status": "unchanged", "statusUrl": "/api/admin/v1/cluster/placement"})
	case errors.Is(err, errPlacementBusy), errors.Is(err, cluster.ErrNotMember):
		writeAPIError(w, http.StatusConflict, err.Error(), "查询当前放置状态，等待现有操作完成或先接纳目标节点")
	case errors.Is(err, errInvalidPlacement):
		writeAPIError(w, http.StatusBadRequest, err.Error(), "")
	case err != nil:
		writeAPIError(w, http.StatusServiceUnavailable, "暂时无法提交放置目标", "向元数据 leader 提交；结果不确定时先查询放置状态")
	default:
		nodes := make([]string, len(in.Nodes))
		for i, id := range in.Nodes {
			nodes[i] = string(id)
		}
		a.audit(r, "RequestPlacement", strings.Join(nodes, ","))
		w.Header().Set("Location", "/api/admin/v1/cluster/placement")
		writeJSON(w, http.StatusAccepted, map[string]any{"status": "accepted", "statusUrl": "/api/admin/v1/cluster/placement"})
	}
}
