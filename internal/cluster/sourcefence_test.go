package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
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

func TestSourceFenceAgreementCannotAuthorizeMigration(t *testing.T) {
	state := routingTestState()
	digest, _ := placementDigest(state)
	fenced := map[NodeID]uint64{"a": 1}
	query := func(_ context.Context, node NodeID) (PlacementCapabilityReport, error) {
		if node == "a" {
			t.Fatal("queried fenced source")
		}
		return PlacementCapabilityReport{Node: node, Generation: state.Generation, Digest: digest, Supported: append(placementCapabilities(), SourceFencePreparationCapability)}, nil
	}
	agreement, err := negotiatePlacementReportsExcluding(context.Background(), state, []NodeID{"a", "b", "observer"}, fenced, query)
	if err != nil {
		t.Fatal(err)
	}
	if err := agreement.ValidateSourceFenceFor(state, fenced); err != nil {
		t.Fatal(err)
	}
	if agreement.ValidateFor(state) == nil {
		t.Fatal("survivor evidence authorized ordinary migration")
	}
	if agreement.ValidateSourceFenceFor(state, nil) == nil {
		t.Fatal("omission without fence accepted")
	}
	delete(agreement.Members, "observer")
	if agreement.ValidateSourceFenceFor(state, fenced) == nil {
		t.Fatal("missing healthy access participant accepted")
	}
	unavailable := errors.New("healthy participant unavailable")
	_, err = negotiatePlacementReportsExcluding(context.Background(), state, []NodeID{"a", "b", "observer"}, fenced, func(ctx context.Context, node NodeID) (PlacementCapabilityReport, error) {
		if node == "observer" {
			return PlacementCapabilityReport{}, unavailable
		}
		return query(ctx, node)
	})
	if !errors.Is(err, unavailable) {
		t.Fatal("unavailable healthy node skipped", err)
	}
}

func TestSourceFencePreparationRequiresHostAuthority(t *testing.T) {
	state := routingTestState()
	digest, _ := placementDigest(state)
	denied := errors.New("uncommitted fence")
	group := &ShardGroup{base: state.Base, count: state.Count, transport: &TLSGroup{id: "b"}, replicaOptions: &ShardOptions{
		PlacementSource:     func(context.Context) (PlacementState, error) { return state, nil },
		ConfirmIngressFence: func(context.Context, NodeID, uint64) error { return denied },
	}}
	raw, _ := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: "prepare-source-fence", Generation: state.Generation, Digest: digest, Source: "a", FenceGeneration: 1})
	if err := group.handleReplicaControl(context.Background(), state.Base, raw); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	group.replicaOptions.ConfirmIngressFence = nil
	if err := group.handleReplicaControl(context.Background(), state.Base, raw); err == nil {
		t.Fatal("missing host verifier accepted")
	}
}

func TestDataAccessGuardRequiresAuthorizationAndNeverDowngrades(t *testing.T) {
	dir := t.TempDir()
	state := testPlacementState(t)
	layout := &ShardLayout{Count: 2, Replicas: map[NodeID]uint64{"a": 1, "b": 9}}
	want := makeSessionLayout(layout.Count, layout.RF, layout.Replicas)
	if err := ensureSessionLayout(dir, want, false); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, sessionLayoutName)
	before, _ := os.ReadFile(path)
	group := &ShardGroup{base: 16, count: 2, transport: &TLSGroup{dir: dir, id: "a"}, replicaOptions: &ShardOptions{Layout: layout, PlacementSource: func(context.Context) (PlacementState, error) { return state, nil }}}
	digest, err := placementDigest(state)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: "prepare-data-access", Generation: state.Generation, Digest: digest})
	invoke := func() error { return group.handleReplicaControl(context.Background(), 16, raw) }
	if err := invoke(); err == nil {
		t.Fatal("缺少授权仍升级守卫")
	}
	denied := errors.New("not authorized")
	group.replicaOptions.PrepareDataAccessAuthorize = func(context.Context, PlacementState) error { return denied }
	if err := invoke(); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	unchanged, _ := os.ReadFile(path)
	if string(before) != string(unchanged) {
		t.Fatal("拒绝请求改变守卫")
	}
	group.replicaOptions.PrepareDataAccessAuthorize = func(context.Context, PlacementState) error { return nil }
	if err := invoke(); err != nil {
		t.Fatal(err)
	}
	if err := group.prepareLayoutVersion(2); err != nil {
		t.Fatal(err)
	}
	if err := group.prepareLayoutVersion(3); err != nil {
		t.Fatal(err)
	}
	if err := group.prepareLayoutVersion(4); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	var guard sessionLayoutRecord
	if err := json.Unmarshal(data, &guard); err != nil || guard.Version != 5 {
		t.Fatal("守卫未保持v5", guard, err)
	}
	if err := ensureSessionLayout(dir, want, true); err != nil {
		t.Fatal("新版无法原盘读取", err)
	}
	for _, unsupported := range []int{0, 6} {
		if err := group.prepareLayoutVersion(unsupported); err == nil {
			t.Fatal("接受不支持的守卫版本")
		}
	}
	group.lifecycleClosed = true
	if err := invoke(); !errors.Is(err, ErrClosed) {
		t.Fatal("关闭后接受守卫准备", err)
	}
}
