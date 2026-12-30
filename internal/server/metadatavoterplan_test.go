package server

import (
	"reflect"
	"slices"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func TestMetadataVoterCandidateStableAndBounded(t *testing.T) {
	record := shardLayoutsRecord{MetadataVoterLimit: 3}
	members := []cluster.Member{
		{ID: "z", Addr: "z:1"}, {ID: "y", Addr: "y:1"},
		{ID: "b", Addr: "b:1", NonVoting: true}, {ID: "a", Addr: "a:1", NonVoting: true},
	}
	before := slices.Clone(members)
	for range len(members) {
		candidate, found, err := metadataVoterCandidate(record, members)
		if err != nil || !found || candidate.ID != "a" || !candidate.NonVoting {
			t.Fatal(candidate, found, err)
		}
		members = append(members[1:], members[0])
	}
	if !reflect.DeepEqual(before, members) {
		t.Fatal("selection changed the membership snapshot")
	}
	members[3].NonVoting = false
	if candidate, found, err := metadataVoterCandidate(record, members); err != nil || found || candidate.ID != "" {
		t.Fatal("new learner displaced an existing voter", candidate, found, err)
	}
	// 永久围栏不会立即释放Raft中的投票名额。
	record.FencedNodes = map[cluster.NodeID]uint64{"z": 1}
	if _, found, err := metadataVoterCandidate(record, members); err != nil || found {
		t.Fatal("fenced voter incorrectly freed a slot", found, err)
	}
}

func TestMetadataVoterCandidateExclusionsAndInvalidSnapshots(t *testing.T) {
	members := []cluster.Member{{ID: "v", Addr: "v:1"}}
	for _, id := range []cluster.NodeID{"a", "b", "c", "d"} {
		members = append(members, cluster.Member{ID: id, Addr: string(id) + ":1", NonVoting: true})
	}
	record := shardLayoutsRecord{MetadataVoterLimit: 3,
		FencedNodes: map[cluster.NodeID]uint64{"a": 1}, ExcludedNodes: map[cluster.NodeID]bool{"b": true},
		PlacementPolicy: &placementPolicyRecord{Mode: placementModeMembers, Generation: 1, Draining: map[cluster.NodeID]bool{"c": true}},
	}
	candidate, found, err := metadataVoterCandidate(record, members)
	if err != nil || !found || candidate.ID != "d" {
		t.Fatal(candidate, found, err)
	}
	record.PlacementPolicy.Draining["d"] = true
	if _, found, err := metadataVoterCandidate(record, members); err != nil || found {
		t.Fatal("excluded learner selected", found, err)
	}
	for name, snapshot := range map[string][]cluster.Member{
		"empty":             nil,
		"no-voter":          {{ID: "a", Addr: "a:1", NonVoting: true}},
		"empty-id":          {{Addr: "a:1"}},
		"empty-address":     {{ID: "a"}},
		"duplicate-id":      {{ID: "a", Addr: "a:1"}, {ID: "a", Addr: "b:1", NonVoting: true}},
		"duplicate-address": {{ID: "a", Addr: "a:1"}, {ID: "b", Addr: "a:1", NonVoting: true}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, found, err := metadataVoterCandidate(record, snapshot); err == nil || found {
				t.Fatal("invalid membership accepted", found, err)
			}
		})
	}
	record.MetadataVoterLimit = 0
	if _, found, err := metadataVoterCandidate(record, members); err == nil || found {
		t.Fatal("unbounded policy accepted", found, err)
	}
}
