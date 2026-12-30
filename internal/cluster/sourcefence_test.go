package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestSourceFenceControlRejectsMalformedFields(t *testing.T) {
	for name, req := range map[string]replicaControlRequest{
		"missing migration source":   {Protocol: placementControlProtocol, Operation: "migration-source-fence", Generation: 1, Digest: strings.Repeat("0", 64), FenceGeneration: 1},
		"missing preparation source": {Protocol: placementControlProtocol, Operation: "prepare-source-fence", Generation: 1, Digest: strings.Repeat("0", 64), FenceGeneration: 1},
		"missing ingress source":     {Protocol: placementControlProtocol, Operation: "ingress-fence", Generation: 1, Digest: strings.Repeat("0", 64), FenceGeneration: 1},
		"missing source":             {Protocol: placementControlProtocol, Operation: "source-fence", Generation: 1, Digest: strings.Repeat("0", 64), FenceGeneration: 1},
		"missing generation":         {Protocol: placementControlProtocol, Operation: "source-fence", Generation: 1, Digest: strings.Repeat("0", 64), Source: "a"},
		"replica override":           {Protocol: placementControlProtocol, Operation: "source-fence", Generation: 1, Digest: strings.Repeat("0", 64), Source: "a", FenceGeneration: 1, Replica: 2},
		"unrelated operation":        {Protocol: placementControlProtocol, Operation: "capabilities", Generation: 1, Digest: strings.Repeat("0", 64), Source: "a", FenceGeneration: 1},
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			if err := (&ShardGroup{}).handleReplicaControl(context.Background(), 16, raw); err == nil || !strings.Contains(err.Error(), "source fence") {
				t.Fatal(err)
			}
		})
	}
}

func TestSourceFenceConfirmationNeedsActualLeader(t *testing.T) {
	state := routingTestState()
	digest, err := placementDigest(state)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	group := &ShardGroup{base: state.Base, count: state.Count, transport: &TLSGroup{id: "a"}, replicaOptions: &ShardOptions{
		PlacementSource:    func(context.Context) (PlacementState, error) { return state, nil },
		ConfirmSourceFence: func(context.Context, uint64, NodeID, uint64) error { called = true; return nil },
	}}
	raw, err := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: "source-fence", Generation: state.Generation, Digest: digest, Source: "b", FenceGeneration: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := group.handleReplicaControl(context.Background(), 16, raw); !errors.Is(err, ErrNotLeader) || called {
		t.Fatal("unhosted replica confirmed", called, err)
	}
	group.replicaOptions.ConfirmSourceFence = nil
	if err := group.handleReplicaControl(context.Background(), 16, raw); err == nil {
		t.Fatal("missing verifier accepted")
	}
}

func TestMigrationFenceQueriesBothLayoutsAndRejectsRetainedSource(t *testing.T) {
	state, err := routingTestState().PlanMembers(2, map[NodeID]string{"b": "b:1", "c": "c:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := validateMigrationFenceTarget(state, "a"); err != nil {
		t.Fatal(err)
	}
	if got := sourceFenceCandidates(state, 16, "a", true); !slices.Equal(got, []NodeID{"b", "c"}) {
		t.Fatal(got)
	}
	if got := sourceFenceCandidates(state, 16, "a", false); !slices.Equal(got, []NodeID{"b"}) {
		t.Fatal(got)
	}
	if validateMigrationFenceTarget(state, "b") == nil {
		t.Fatal("retained source accepted")
	}
	if validateMigrationFenceTarget(routingTestState(), "a") == nil {
		t.Fatal("stable layout accepted")
	}
	digest, _ := placementDigest(state)
	called := false
	group := &ShardGroup{base: state.Base, count: state.Count, transport: &TLSGroup{id: "c"}, replicaOptions: &ShardOptions{
		PlacementSource:    func(context.Context) (PlacementState, error) { return state, nil },
		ConfirmSourceFence: func(context.Context, uint64, NodeID, uint64) error { called = true; return nil },
	}}
	for _, source := range []NodeID{"a", "b"} {
		raw, _ := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: "migration-source-fence", Generation: state.Generation, Digest: digest, Source: string(source), FenceGeneration: 1})
		err := group.handleReplicaControl(context.Background(), state.Base, raw)
		if err == nil || called {
			t.Fatal("nonleader or retained source accepted", source, err)
		}
	}
}
