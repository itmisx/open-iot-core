package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/itmisx/open-iot-core/internal/cluster"
	"testing"
)

func TestDataAccessGuardNeedsAllGroupEvidence(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	record.MetadataVoterLimit = 0
	participants := []cluster.NodeID{"a", "b", "c"}
	record.Agreements = map[string]cluster.PlacementAgreement{}
	for name, state := range record.States {
		encoded, _ := json.Marshal(state)
		sum := sha256.Sum256(encoded)
		digest := hex.EncodeToString(sum[:])
		common := []string{dataAccessCapability, "placement-identity-v2", "placement-routing-v2"}
		agreement := cluster.PlacementAgreement{Participants: participants, Generation: state.Generation, Digest: digest, Common: common, Members: map[cluster.NodeID]cluster.PlacementCapabilityReport{}}
		for _, id := range participants {
			agreement.Members[id] = cluster.PlacementCapabilityReport{Node: id, Generation: state.Generation, Digest: digest, Supported: common}
		}
		record.Agreements[name] = agreement
	}
	if err := validatePolicyGuardAgreements(record, participants, dataAccessCapability); err != nil {
		t.Fatal(err)
	}
	original, _ := json.Marshal(record)
	for _, mutate := range []func(*shardLayoutsRecord){
		func(r *shardLayoutsRecord) { delete(r.Agreements, "shadow") },
		func(r *shardLayoutsRecord) { a := r.Agreements["session"]; a.Generation++; r.Agreements["session"] = a },
		func(r *shardLayoutsRecord) {
			a := r.Agreements["shadow"]
			a.Participants = []cluster.NodeID{"a", "b"}
			r.Agreements["shadow"] = a
		},
		func(r *shardLayoutsRecord) {
			a := r.Agreements["shadow"]
			a.Common = a.Common[1:]
			for id, report := range a.Members {
				report.Supported = report.Supported[1:]
				a.Members[id] = report
			}
			r.Agreements["shadow"] = a
		},
		func(r *shardLayoutsRecord) { r.FencedNodes = map[cluster.NodeID]uint64{"c": 1} },
	} {
		var invalid shardLayoutsRecord
		if err := json.Unmarshal(original, &invalid); err != nil {
			t.Fatal(err)
		}
		mutate(&invalid)
		if err := validatePolicyGuardAgreements(invalid, participants, dataAccessCapability); err == nil {
			t.Fatal("不完整或过期的全组证据被接受")
		}
	}
	if err := validatePolicyGuardAgreements(record, []cluster.NodeID{"a", "b", "c", "d"}, dataAccessCapability); err == nil {
		t.Fatal("新成员未经协商即授权守卫")
	}
}
