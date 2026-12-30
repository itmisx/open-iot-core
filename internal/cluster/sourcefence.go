package cluster

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

// SourceFenceConfirmation is a fresh leader observation, not a durable permit to
// skip old replicas. Future retirement must also bind the full metadata intent.
type SourceFenceConfirmation struct {
	Shard      uint64
	Leader     NodeID
	Source     NodeID
	Generation uint64
	Digest     string
}

func (s *ShardGroup) ConfirmSourceFences(ctx context.Context, state PlacementState, source NodeID, generation uint64) ([]SourceFenceConfirmation, error) {
	return s.confirmSourceFences(ctx, state, source, generation, false)
}

const MigrationSourceFenceCapability = "migration-source-fence-confirm-v1"

// ConfirmMigrationSourceFences observes the actual leader in either layout.
// It does not authorize membership changes, routing omissions, or retirement.
func (s *ShardGroup) ConfirmMigrationSourceFences(ctx context.Context, state PlacementState, source NodeID, generation uint64) ([]SourceFenceConfirmation, error) {
	return s.confirmSourceFences(ctx, state, source, generation, true)
}

func (s *ShardGroup) confirmSourceFences(ctx context.Context, state PlacementState, source NodeID, generation uint64, migration bool) ([]SourceFenceConfirmation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	digest, err := placementDigest(state)
	if err != nil {
		return nil, err
	}
	if (!migration && state.Target != nil) || source == "" || generation == 0 || s.transport == nil || state.Base != s.shardBase() || state.Count != s.count {
		return nil, errors.New("cluster: invalid source fence confirmation target")
	}
	operation := "source-fence"
	if migration {
		if err := validateMigrationFenceTarget(state, source); err != nil {
			return nil, err
		}
		operation = "migration-source-fence"
	}
	out := make([]SourceFenceConfirmation, 0, state.Count)
	for shard := state.Base; shard < state.Base+state.Count; shard++ {
		nodes := sourceFenceCandidates(state, shard, source, migration)
		var last error
		confirmed := false
		for _, node := range nodes {
			_, err := s.transport.exchangeReplicaControlRequest(ctx, node, state, shard, replicaControlRequest{
				Protocol: placementControlProtocol, Operation: operation, Generation: state.Generation, Digest: digest,
				Source: string(source), FenceGeneration: generation,
			})
			if err != nil {
				last = err
				continue
			}
			out = append(out, SourceFenceConfirmation{Shard: shard, Leader: node, Source: source, Generation: generation, Digest: digest})
			confirmed = true
			break
		}
		if !confirmed {
			return nil, fmt.Errorf("cluster: shard %d fence unconfirmed: %w", shard, last)
		}
	}
	return out, nil
}

// ConfirmIngressFences queries each listed receiving node; none are inferred
// from other nodes' responses. The caller supplies authoritative participants.
func (s *ShardGroup) ConfirmIngressFences(ctx context.Context, state PlacementState, nodes []NodeID, source NodeID, generation uint64) error {
	digest, err := placementDigest(state)
	if err != nil {
		return err
	}
	if s.transport == nil || source == "" || generation == 0 || len(nodes) == 0 || state.Base != s.shardBase() || state.Count != s.count {
		return errors.New("cluster: invalid ingress fence confirmation")
	}
	for i, node := range nodes {
		if node == "" || node == source || (i > 0 && nodes[i-1] >= node) {
			return errors.New("cluster: invalid ingress fence participants")
		}
	}
	for _, node := range nodes {
		if _, err := s.transport.exchangeReplicaControlRequest(ctx, node, state, state.Base, replicaControlRequest{
			Protocol: placementControlProtocol, Operation: "ingress-fence", Generation: state.Generation, Digest: digest, Source: string(source), FenceGeneration: generation,
		}); err != nil {
			return fmt.Errorf("cluster: ingress fence at %s unconfirmed: %w", node, err)
		}
	}
	return nil
}

func validateMigrationFenceTarget(state PlacementState, source NodeID) error {
	if state.Target == nil {
		return errors.New("cluster: migration fence requires a target")
	}
	for _, replicas := range state.Target {
		if _, present := replicas[source]; present {
			return errors.New("cluster: migration target retains fenced source")
		}
	}
	return nil
}

func sourceFenceCandidates(state PlacementState, shard uint64, source NodeID, migration bool) []NodeID {
	seen := map[NodeID]bool{}
	for node := range state.Current[shard] {
		seen[node] = true
	}
	if migration {
		for node := range state.Abandoned[shard] {
			seen[node] = true
		}
		for node := range state.Target[shard] {
			seen[node] = true
		}
	}
	// The source cannot provide a healthy-leader acknowledgement, and an offline
	// source must not consume the entire request deadline before healthy peers.
	delete(seen, source)
	nodes := make([]NodeID, 0, len(seen))
	for node := range seen {
		nodes = append(nodes, node)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
	return nodes
}
