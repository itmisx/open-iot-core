package server

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 围栏与替换目标在同一候选记录中生成，只有调用方的整条 CAS 可以使其生效。
func planFenceReplacementRecord(raw []byte, source, replacement cluster.NodeID, address string, expected map[string]uint64) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	if source == replacement || source == "" || replacement == "" || address == "" || record.FencedNodes[source] == 0 || record.FencedNodes[replacement] != 0 || record.ExcludedNodes[replacement] {
		return nil, errPlacementBusy
	}
	if len(expected) != len(record.States) {
		return nil, errPlacementBusy
	}
	for name, state := range record.States {
		if expected[name] != state.Generation {
			return nil, errPlacementBusy
		}
	}
	changed := false
	for name, state := range record.States {
		next, err := state.ReplaceNode(source, replacement, address)
		if errors.Is(err, cluster.ErrPlacementUnchanged) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errPlacementBusy, err)
		}
		record.States[name] = next
		delete(record.Agreements, name)
		delete(record.RecoveryAgreements, name)
		delete(record.FenceAgreements, name)
		changed = true
	}
	if !changed {
		return nil, errPlacementBusy
	}
	if record.FenceReplacements == nil {
		record.FenceReplacements = map[cluster.NodeID]cluster.NodeID{}
	}
	record.FenceReplacements[source] = replacement
	after, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	if _, err := decodeShardLayouts(after); err != nil {
		return nil, err
	}
	return after, nil
}
