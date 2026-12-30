package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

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
