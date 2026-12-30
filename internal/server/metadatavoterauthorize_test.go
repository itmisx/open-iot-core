package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/itmisx/open-iot-core/internal/config"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func TestMetadataVoterGuardNeedsAllGroupEvidence(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	record.MetadataVoterLimit = 3
	participants := []cluster.NodeID{"a", "b", "c"}
	record.Agreements = map[string]cluster.PlacementAgreement{}
	for name, state := range record.States {
		encoded, _ := json.Marshal(state)
		sum := sha256.Sum256(encoded)
		digest := hex.EncodeToString(sum[:])
		common := []string{metadataVoterCapability, "placement-identity-v2", "placement-routing-v2"}
		agreement := cluster.PlacementAgreement{Participants: participants, Generation: state.Generation, Digest: digest, Common: common, Members: map[cluster.NodeID]cluster.PlacementCapabilityReport{}}
		for _, id := range participants {
			agreement.Members[id] = cluster.PlacementCapabilityReport{Node: id, Generation: state.Generation, Digest: digest, Supported: common}
		}
		record.Agreements[name] = agreement
	}
	if err := validateMetadataVoterAgreements(record, participants); err != nil {
		t.Fatal(err)
	}
	original, _ := json.Marshal(record)
	for _, mutate := range []func(*shardLayoutsRecord){
		func(r *shardLayoutsRecord) { delete(r.Agreements, "shadow") },
		func(r *shardLayoutsRecord) { r.MetadataVoterLimit = 0 },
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
		if err := validateMetadataVoterAgreements(invalid, participants); err == nil {
			t.Fatal("不完整或过期的全组证据被接受")
		}
	}
	if err := validateMetadataVoterAgreements(record, []cluster.NodeID{"a", "b", "c", "d"}); err == nil {
		t.Fatal("新成员未经协商即授权守卫")
	}
}

func TestMetadataVoterGuardRejectsLiveIncompleteCapability(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.MetadataVoterLimit = 3 })
	r.start()
	raw, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	record := policyRecord(t, raw)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if phase, err := r.s.reconcileMetadataVoters(ctx); err != nil || phase != "manual" {
		t.Fatal(phase, err)
	}
	agreement, err := r.s.shards.NegotiatePlacementCapabilities(ctx, record.States["session"])
	if err != nil {
		t.Fatal(err)
	}
	agreement.Common = slices.DeleteFunc(agreement.Common, func(c string) bool { return c == metadataVoterCapability })
	for id, report := range agreement.Members {
		report.Supported = slices.DeleteFunc(report.Supported, func(c string) bool { return c == metadataVoterCapability })
		agreement.Members[id] = report
	}
	after, err := planPlacementAgreement(raw, "session", agreement)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(ctx, raw, after); err != nil {
		t.Fatal(err)
	}
	if err := r.s.shards.PrepareMetadataVoterAgreement(ctx, record.States["session"], agreement, nil); err == nil {
		t.Fatal("持久证据缺少补位能力仍接受守卫请求")
	}
	files, err := filepath.Glob(filepath.Join(r.s.replDir, "*layout*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("缺少本地布局守卫")
	}
	for _, path := range files {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var guard struct{ Version int }
		if err := json.Unmarshal(data, &guard); err != nil {
			t.Fatal(err)
		}
		if guard.Version >= 4 {
			t.Fatal("拒绝后写入补位守卫", path)
		}
	}
}
