package server

import (
	"encoding/json"
	"errors"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 围栏与数据退役分开：旧副本仍可存在并继续复制，但该节点不再取得服务许可。
// 版本 3 使旧的布局读取器失败关闭；管理写入口先检查存活参与者能力。
func validateNodeFences(record shardLayoutsRecord) error {
	for source, replacement := range record.FenceReplacements {
		if record.Version < 3 || source == "" || replacement == "" || source == replacement || record.FencedNodes[source] == 0 {
			return errors.New("server: 无效的围栏替换回执")
		}
	}
	if record.Version < 3 {
		if record.FenceGeneration != 0 || len(record.FencedNodes) != 0 {
			return errors.New("server: 旧布局版本不能携带服务围栏")
		}
		return nil
	}
	if record.Version >= 4 && record.FenceGeneration == 0 && len(record.FencedNodes) == 0 {
		return nil
	}
	if record.FenceGeneration == 0 || uint64(len(record.FencedNodes)) != record.FenceGeneration {
		return errors.New("server: 服务围栏缺少代数或节点")
	}
	seen := map[uint64]bool{}
	for id, generation := range record.FencedNodes {
		if id == "" || generation == 0 || generation > record.FenceGeneration || seen[generation] {
			return errors.New("server: 无效的节点服务围栏身份")
		}
		seen[generation] = true
	}
	if !seen[record.FenceGeneration] {
		return errors.New("server: 服务围栏高水位缺少对应身份")
	}
	return nil
}

// 只生成候选记录，管理入口在能力确认后使用整条布局 CAS；不自动判定故障。
// 身份永久封禁；不能通过取消一次迁移或重新接纳把它复活。
func planNodeFenceRecord(raw []byte, id cluster.NodeID) ([]byte, error) {
	return planNodeFence(raw, id, false)
}

// Caller has confirmed current metadata membership by a quorum read.
func planAdmittedNodeFenceRecord(raw []byte, id cluster.NodeID) ([]byte, error) {
	return planNodeFence(raw, id, true)
}

func planNodeFence(raw []byte, id cluster.NodeID, admitted bool) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	if record.Version < 2 || id == "" {
		return nil, errors.New("server: 围栏要求动态布局与有效节点身份")
	}
	if record.FencedNodes[id] != 0 || (record.ExcludedNodes[id] && !admitted) {
		return nil, cluster.ErrPlacementUnchanged
	}
	known := admitted
	for _, state := range record.States {
		for _, layout := range []map[uint64]map[cluster.NodeID]cluster.PlacementReplica{state.Current, state.Target, state.Abandoned} {
			for _, replicas := range layout {
				_, ok := replicas[id]
				known = known || ok
			}
		}
	}
	if !known {
		return nil, cluster.ErrNotMember
	}
	if record.FenceGeneration == ^uint64(0) {
		return nil, errors.New("server: 服务围栏代数已耗尽")
	}
	if record.FencedNodes == nil {
		record.FencedNodes = map[cluster.NodeID]uint64{}
	}
	record.Version = max(record.Version, 3)
	record.FenceGeneration++
	record.FencedNodes[id] = record.FenceGeneration
	return json.Marshal(record)
}
