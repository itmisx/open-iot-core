package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/store"
)

func policyFixture(t *testing.T) (*Server, []byte, []cluster.Member) {
	t.Helper()
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	s.cfg.Cluster.Replication.SessionReplicationFactor = 3
	s.cfg.Cluster.Replication.ShadowShards = 2
	s.cfg.Cluster.Replication.ShadowReplicationFactor = 3
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	raw, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	return s, raw, []cluster.Member{{ID: "a", Addr: "a:1"}, {ID: "b", Addr: "b:1"}, {ID: "c", Addr: "c:1"}, {ID: "d", Addr: "d:1", NonVoting: true}}
}

func policyRecord(t *testing.T, raw []byte) shardLayoutsRecord {
	t.Helper()
	if _, err := decodeShardLayouts(raw); err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatal(err)
	}
	return record
}

func TestPlacementPolicyAtomicVersionAndMemberPlanning(t *testing.T) {
	s, before, members := policyFixture(t)
	original := policyRecord(t, before)
	if p := placementPolicy(original); p.Generation != 0 || p.Mode != placementModeManual {
		t.Fatal(p)
	}
	if _, err := planAutomaticPlacement(before, members); !errors.Is(err, cluster.ErrPlacementUnchanged) {
		t.Fatal(err)
	}
	enabled, err := planPlacementPolicy(before, placementModeMembers, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, enabled); err != nil {
		t.Fatal(err)
	}
	plan, err := planAutomaticPlacement(enabled, members)
	if err != nil {
		t.Fatal(err)
	}
	record := policyRecord(t, plan)
	if record.Version != 4 || record.PlacementPolicy.Generation != 1 {
		t.Fatal(record)
	}
	for name, state := range record.States {
		if !reflect.DeepEqual(state.Current, original.States[name].Current) || state.Generation != 2 {
			t.Fatal("changed serving layout", name)
		}
		found := false
		for _, replicas := range state.Target {
			if len(replicas) != 3 {
				t.Fatal("RF changed")
			}
			found = found || replicas["d"].ID != 0
		}
		if !found {
			t.Fatal("non-voter did not receive data", name)
		}
	}
	if _, err := planAutomaticPlacement(plan, members); !errors.Is(err, errPlacementBusy) {
		t.Fatal("overwrote in-flight target", err)
	}
	manual, err := planPlacementPolicy(enabled, placementModeManual, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), enabled, manual); err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), enabled, plan); !errors.Is(err, errPlacementBusy) {
		t.Fatal("automatic plan overwrote policy change", err)
	}
	actual, _ := s.kv.Get(shardLayoutKey)
	if !bytes.Equal(actual, manual) {
		t.Fatal("partial CAS")
	}
	fenced, err := planNodeFenceRecord(manual, "a")
	if err != nil {
		t.Fatal(err)
	}
	if got := policyRecord(t, fenced); got.Version != 4 || got.PlacementPolicy.Mode != placementModeManual || got.PlacementPolicy.Generation != 2 {
		t.Fatal("fence lost policy or downgraded version", got)
	}
}

func TestPlacementPolicyDrainPreservesInflightAndCapacity(t *testing.T) {
	_, before, members := policyFixture(t)
	enabled, err := planPlacementPolicy(before, placementModeMembers, 0)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := planAutomaticPlacement(enabled, members)
	if err != nil {
		t.Fatal(err)
	}
	drained, err := planPlacementDrain(plan, members, "a", 1)
	if err != nil {
		t.Fatal(err)
	}
	prior, next := policyRecord(t, plan), policyRecord(t, drained)
	if !reflect.DeepEqual(prior.States, next.States) || next.PlacementPolicy.Generation != 2 || !next.PlacementPolicy.Draining["a"] {
		t.Fatal("drain changed in-flight target")
	}
	if _, err := planPlacementDrain(drained, members, "b", 2); !errors.Is(err, errAutomaticCapacity) {
		t.Fatal("drain reduced RF", err)
	}
	if _, err := planPlacementDrain(drained, members, "a", 2); !errors.Is(err, cluster.ErrPlacementUnchanged) {
		t.Fatal(err)
	}
	if _, err := planPlacementDrain(drained, members, "z", 2); !errors.Is(err, cluster.ErrNotMember) {
		t.Fatal(err)
	}
	// An unstarted target remains in flight; policy changes cannot shortcut it.
	if _, err := planAutomaticPlacement(drained, members); !errors.Is(err, errPlacementBusy) {
		t.Fatal(err)
	}
	stableDrain, err := planPlacementDrain(enabled, members, "a", 1)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := planAutomaticPlacement(stableDrain, members)
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range policyRecord(t, replacement).States {
		for _, target := range state.Target {
			if target["a"].ID != 0 || len(target) != 3 {
				t.Fatal("draining node reselected or RF reduced", target)
			}
		}
	}
	if _, err := planPlacementRecord(stableDrain, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1"}); err == nil {
		t.Fatal("manual candidate reselected draining node")
	}
	manual, err := planPlacementPolicy(drained, placementModeManual, 2)
	if err != nil {
		t.Fatal(err)
	}
	got := policyRecord(t, manual)
	if got.Version != 4 || !got.PlacementPolicy.Draining["a"] || !reflect.DeepEqual(got.States, next.States) {
		t.Fatal("mode switch erased drain/target")
	}
}

func TestPlacementPolicyRejectsInvalidAndInsufficientSnapshots(t *testing.T) {
	_, before, members := policyFixture(t)
	for _, mode := range []string{"", "automatic"} {
		if _, err := planPlacementPolicy(before, mode, 0); !errors.Is(err, errInvalidPlacement) {
			t.Fatal(mode, err)
		}
	}
	if _, err := planPlacementPolicy(before, placementModeMembers, 9); !errors.Is(err, errPlacementBusy) {
		t.Fatal(err)
	}
	enabled, err := planPlacementPolicy(before, placementModeMembers, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := planAutomaticPlacement(enabled, members[:2]); !errors.Is(err, errAutomaticCapacity) {
		t.Fatal(err)
	}
	bad := append(append([]cluster.Member{}, members...), members[0])
	if _, err := planAutomaticPlacement(enabled, bad); err == nil {
		t.Fatal("duplicate member accepted")
	}
	bad = append([]cluster.Member{}, members...)
	bad[0].Addr = ""
	if _, err := planAutomaticPlacement(enabled, bad); err == nil {
		t.Fatal("missing address accepted")
	}
	for _, mutate := range []func(*shardLayoutsRecord){
		func(r *shardLayoutsRecord) { r.Version = 2 },
		func(r *shardLayoutsRecord) { r.PlacementPolicy = nil },
		func(r *shardLayoutsRecord) { r.PlacementPolicy.Generation = 0 },
		func(r *shardLayoutsRecord) { r.PlacementPolicy.Mode = "unknown" },
		func(r *shardLayoutsRecord) { r.PlacementPolicy.Draining = map[cluster.NodeID]bool{"a": false} },
		func(r *shardLayoutsRecord) { r.PlacementPolicy.Draining = map[cluster.NodeID]bool{"": true} },
	} {
		r := policyRecord(t, enabled)
		mutate(&r)
		raw, _ := json.Marshal(r)
		if _, err := decodeShardLayouts(raw); err == nil {
			t.Fatal("corrupt policy accepted", string(raw))
		}
	}
}

func TestPlacementPolicyRequiresBoundedReplication(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	raw, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := planPlacementPolicy(raw, placementModeMembers, 0); !errors.Is(err, errInvalidPlacement) {
		t.Fatal("unbounded RF accepted for automatic policy", err)
	}
}
