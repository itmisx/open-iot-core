package cluster

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sort"
)

const SourceFencePreparationCapability = "survivor-source-fence-prepare-v1"

// This agreement is deliberately NOT valid for ordinary migration: only
// permanent fenced identities are omitted, solely to install source fences.
func (s *ShardGroup) NegotiateSourceFenceCapabilities(ctx context.Context, state PlacementState, participants []NodeID, fenced map[NodeID]uint64) (PlacementAgreement, error) {
	if s.transport == nil || len(fenced) == 0 {
		return PlacementAgreement{}, errors.New("cluster: missing source fence authority")
	}
	return negotiatePlacementReportsExcluding(ctx, state, participants, fenced, func(ctx context.Context, node NodeID) (PlacementCapabilityReport, error) {
		return s.queryPlacementCapability(ctx, state, node)
	})
}

func (a PlacementAgreement) ValidateSourceFenceFor(state PlacementState, fenced map[NodeID]uint64) error {
	expected, err := negotiatePlacementReportsExcluding(context.Background(), state, a.Participants, fenced, func(_ context.Context, node NodeID) (PlacementCapabilityReport, error) { return a.Members[node], nil })
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(a, expected) || !slices.Contains(a.Common, SourceFencePreparationCapability) {
		return errors.New("cluster: invalid source fence preparation agreement")
	}
	return nil
}

func (s *ShardGroup) PrepareSourceFenceAgreement(ctx context.Context, state PlacementState, fenced map[NodeID]uint64, agreement PlacementAgreement) error {
	if err := agreement.ValidateSourceFenceFor(state, fenced); err != nil {
		return err
	}
	digest, err := placementDigest(state)
	if err != nil {
		return err
	}
	sources := make([]NodeID, 0, len(fenced))
	for node, generation := range fenced {
		if node == "" || generation == 0 {
			return errors.New("cluster: invalid permanent fence")
		}
		sources = append(sources, node)
	}
	if len(sources) == 0 {
		return errors.New("cluster: no authorized source fence")
	}
	sort.Slice(sources, func(i, j int) bool { return sources[i] < sources[j] })
	nodes := make([]NodeID, 0, len(agreement.Members))
	for node := range agreement.Members {
		nodes = append(nodes, node)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
	for _, node := range nodes {
		for _, source := range sources {
			_, err := s.transport.exchangeReplicaControlRequest(ctx, node, state, state.Base, replicaControlRequest{Protocol: placementControlProtocol, Operation: "prepare-source-fence", Generation: state.Generation, Digest: digest, Source: string(source), FenceGeneration: fenced[source]})
			if err != nil {
				return err
			}
		}
	}
	return nil
}
