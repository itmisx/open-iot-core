package server

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

const placementModeManual = "manual"
const placementModeMembers = "members"

// Policy and placement share one CAS record. Draining is an intent, not proof
// that data has moved or permission to remove metadata membership.
type placementPolicyRecord struct {
	Generation uint64                  `json:"generation"`
	Mode       string                  `json:"mode"`
	Draining   map[cluster.NodeID]bool `json:"draining,omitempty"`
}

var errAutomaticCapacity = errors.New("server: automatic placement has fewer eligible members than the fixed replication factor")

func validatePlacementPolicy(record shardLayoutsRecord) error {
	p := record.PlacementPolicy
	if record.Version < 4 {
		if p != nil {
			return errors.New("server: placement policy requires record version 4")
		}
		return nil
	}
	if p == nil || p.Generation == 0 || (p.Mode != placementModeManual && p.Mode != placementModeMembers) {
		return errors.New("server: invalid placement policy")
	}
	for node, draining := range p.Draining {
		if node == "" || !draining {
			return errors.New("server: invalid draining identity")
		}
	}
	if p.Mode == placementModeMembers {
		for _, layout := range record.Groups {
			if layout == nil || layout.RF == 0 {
				return errors.New("server: automatic placement requires fixed nonzero replication factors")
			}
		}
	}
	return nil
}

func placementPolicy(record shardLayoutsRecord) placementPolicyRecord {
	if record.PlacementPolicy == nil {
		return placementPolicyRecord{Mode: placementModeManual}
	}
	return *record.PlacementPolicy
}

// These planners construct candidates only. The caller must authorize the
// participants and commit against the entire original record.
func planPlacementPolicy(raw []byte, mode string, expected uint64) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	if mode != placementModeManual && mode != placementModeMembers {
		return nil, fmt.Errorf("%w: unknown placement mode", errInvalidPlacement)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	if record.Version < 2 {
		return nil, errInvalidPlacement
	}
	p := placementPolicy(record)
	if p.Generation != expected {
		return nil, errPlacementBusy
	}
	if p.Mode == mode {
		return nil, cluster.ErrPlacementUnchanged
	}
	if p.Generation == ^uint64(0) {
		return nil, errors.New("server: placement policy generation exhausted")
	}
	p.Generation++
	p.Mode = mode
	record.Version, record.PlacementPolicy = max(4, record.Version), &p
	if err := validatePlacementPolicy(record); err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidPlacement, err)
	}
	return json.Marshal(record)
}

func automaticPlacementCandidates(record shardLayoutsRecord, members []cluster.Member) (map[cluster.NodeID]string, error) {
	candidates := map[cluster.NodeID]string{}
	seen := map[cluster.NodeID]bool{}
	p := placementPolicy(record)
	for _, member := range members {
		if member.ID == "" || member.Addr == "" || seen[member.ID] {
			return nil, errors.New("server: invalid authoritative member snapshot")
		}
		seen[member.ID] = true
		if p.Draining[member.ID] || record.ExcludedNodes[member.ID] || record.FencedNodes[member.ID] != 0 {
			continue
		}
		candidates[member.ID] = member.Addr
	}
	for _, layout := range record.Groups {
		if layout.RF == 0 || len(candidates) < int(layout.RF) {
			return nil, errAutomaticCapacity
		}
	}
	return candidates, nil
}

func planAutomaticPlacement(raw []byte, members []cluster.Member) ([]byte, error) {
	return planAutomaticPlacementWith(raw, members, planPlacementRecord)
}

func planAutomaticDataAccessPlacement(raw []byte, members []cluster.Member) ([]byte, error) {
	return planAutomaticPlacementWith(raw, members, planDataAccessPlacement)
}

func planAutomaticPlacementWith(raw []byte, members []cluster.Member, plan func([]byte, map[cluster.NodeID]string) ([]byte, error)) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	if placementPolicy(record).Mode != placementModeMembers {
		return nil, cluster.ErrPlacementUnchanged
	}
	for _, state := range record.States {
		if state.Target != nil {
			return nil, errPlacementBusy
		}
	}
	candidates, err := automaticPlacementCandidates(record, members)
	if err != nil {
		return nil, err
	}
	return plan(raw, candidates)
}

func planPlacementDrain(raw []byte, members []cluster.Member, id cluster.NodeID, expected uint64) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	p := placementPolicy(record)
	if p.Mode != placementModeMembers || p.Generation != expected {
		return nil, errPlacementBusy
	}
	if p.Draining[id] {
		return nil, cluster.ErrPlacementUnchanged
	}
	found := false
	for _, member := range members {
		found = found || member.ID == id
	}
	if id == "" || !found || record.ExcludedNodes[id] {
		return nil, cluster.ErrNotMember
	}
	if p.Generation == ^uint64(0) {
		return nil, errors.New("server: placement policy generation exhausted")
	}
	if p.Draining == nil {
		p.Draining = map[cluster.NodeID]bool{}
	}
	p.Draining[id] = true
	p.Generation++
	record.PlacementPolicy = &p
	// Refuse a drain that would silently lower RF, even while another target is
	// in flight. Existing targets are preserved and completed before replanning.
	if _, err := automaticPlacementCandidates(record, members); err != nil {
		return nil, err
	}
	return json.Marshal(record)
}
