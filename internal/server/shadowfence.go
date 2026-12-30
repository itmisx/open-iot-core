package server

import (
	"encoding/json"
	"errors"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/store"
)

// 只用于元数据日志：围栏和影子变更共享日志顺序及事务，迟到提案因此不能
// 越过已提交围栏。分片日志不能读取元数据的本地副本作此判定。
// 旧日志没有 serviceOrigin，仍须可重放；混合版本服务不在支持范围内。
func stampShadowServiceOrigin(raw []byte, origin string) ([]byte, error) {
	if origin == "" {
		return nil, errors.New("server: 影子服务来源为空")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, errors.New("server: 影子命令不是对象")
	}
	fields["serviceOrigin"], _ = json.Marshal(origin)
	return json.Marshal(fields)
}

func checkShadowServiceOrigin(tx meta.Transaction, raw []byte) error {
	var envelope struct {
		Origin json.RawMessage `json:"serviceOrigin"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return err
	}
	legacy := len(envelope.Origin) == 0
	var origin string
	if !legacy {
		if err := json.Unmarshal(envelope.Origin, &origin); err != nil {
			return err
		}
		if origin == "" {
			return errors.New("server: 影子围栏服务来源为空")
		}
	}
	if tx == nil {
		if legacy {
			return nil
		}
		return errors.New("server: 影子围栏缺少来源或原子事务")
	}
	recordRaw, err := tx.Get(shardLayoutKey)
	if legacy && errors.Is(err, store.ErrNotFound) {
		return nil // 动态布局创建前的历史日志。
	}
	if err != nil {
		return err
	}
	// 仅投影围栏字段，不为每次影子写入分配整份分片放置/协商报告。
	var fences struct {
		Version    int                       `json:"version"`
		Generation uint64                    `json:"fence_generation"`
		Nodes      map[cluster.NodeID]uint64 `json:"fenced_nodes"`
		Excluded   map[cluster.NodeID]bool   `json:"excluded_nodes"`
	}
	if err := json.Unmarshal(recordRaw, &fences); err != nil {
		return err
	}
	if fences.Version < 1 || fences.Version > 3 {
		return errors.New("server: 影子围栏布局版本无效")
	}
	for id, excluded := range fences.Excluded {
		if id == "" || !excluded {
			return errors.New("server: 影子围栏排除记录无效")
		}
	}
	record := shardLayoutsRecord{Version: fences.Version, FenceGeneration: fences.Generation, FencedNodes: fences.Nodes, ExcludedNodes: fences.Excluded}
	if err := validateNodeFences(record); err != nil {
		return err
	}
	if legacy {
		if len(record.FencedNodes) != 0 || len(record.ExcludedNodes) != 0 {
			return errShadowServiceUnavailable
		}
		return nil
	}
	id := cluster.NodeID(origin)
	if record.FencedNodes[id] != 0 || record.ExcludedNodes[id] {
		return errShadowServiceUnavailable
	}
	return nil
}
