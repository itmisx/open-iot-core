package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func TestRecoveryAgreementBindsFencesLayoutAndAllSurvivors(t *testing.T) {
	state := cluster.PlacementState{Version: 1, Generation: 1, Base: 16, Count: 1,
		Current: map[uint64]map[cluster.NodeID]cluster.PlacementReplica{16: {"a": {ID: 1, Address: "a:1"}, "b": {ID: 2, Address: "b:1"}, "c": {ID: 3, Address: "c:1"}}}, HighWater: map[uint64]uint64{16: 3}}
	next, err := state.PlanMembers(3, map[cluster.NodeID]string{"b": "b:1", "c": "c:1", "d": "d:1"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(next)
	digest := sha256.Sum256(raw)
	capabilities := []string{sessionSourceFenceCapability, "placement-identity-v2", "placement-routing-v2", cluster.SourceFencePreparationCapability, cluster.MigrationSourceFenceCapability, cluster.FencedPlacementRecoveryCapability, fencedRetirementCapability}
	slices.Sort(capabilities)
	participants := []cluster.NodeID{"a", "b", "c", "d", "observer"}
	agreement := cluster.PlacementAgreement{Participants: participants, Generation: next.Generation, Digest: hex.EncodeToString(digest[:]), Common: capabilities, Members: map[cluster.NodeID]cluster.PlacementCapabilityReport{}}
	for _, node := range participants[1:] {
		agreement.Members[node] = cluster.PlacementCapabilityReport{Node: node, Generation: next.Generation, Digest: agreement.Digest, Supported: capabilities}
	}
	record := shardLayoutsRecord{FencedNodes: map[cluster.NodeID]uint64{"a": 1}, States: map[string]cluster.PlacementState{"session": next}, RecoveryAgreements: map[string]placementRecoveryAgreement{"session": {Agreement: agreement, Fences: map[cluster.NodeID]uint64{"a": 1}}}}
	if err := validateRecoveryAgreement(record, "session", participants); err != nil {
		t.Fatal(err)
	}
	if agreement.ValidateFor(next) == nil {
		t.Fatal("recovery evidence accepted as normal agreement")
	}
	for _, mutation := range []string{"fence", "missing-peer", "participants", "capability", "layout", "missing-authority"} {
		t.Run(mutation, func(t *testing.T) {
			raw, _ := json.Marshal(record)
			var bad shardLayoutsRecord
			_ = json.Unmarshal(raw, &bad)
			evidence := bad.RecoveryAgreements["session"]
			switch mutation {
			case "fence":
				bad.FencedNodes["a"] = 2
			case "missing-peer":
				delete(evidence.Agreement.Members, "observer")
			case "participants":
				evidence.Agreement.Participants = participants[:4]
			case "capability":
				evidence.Agreement.Common = nil
			case "layout":
				bad.States["session"] = state
			case "missing-authority":
				bad.FencedNodes = nil
			}
			bad.RecoveryAgreements["session"] = evidence
			if validateRecoveryAgreement(bad, "session", participants) == nil {
				t.Fatal("invalid recovery evidence accepted")
			}
		})
	}
}
