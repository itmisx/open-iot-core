package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// PlacementSource already performed the metadata barrier. The durable source
// generation is checked again here; a stored data fence alone is not authority.
func (s *Server) confirmLocalSourceFence(ctx context.Context, shard uint64, source cluster.NodeID, generation uint64, installed func(uint64, string) (uint64, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return err
	}
	if record.FencedNodes[source] != generation || record.FencedNodes[cluster.NodeID(s.mf.NodeID)] != 0 || record.ExcludedNodes[cluster.NodeID(s.mf.NodeID)] {
		return errors.New("server: source fence confirmation lacks current authority or healthy leader")
	}
	actual, err := installed(shard, string(source))
	if err != nil {
		return err
	}
	if actual < generation {
		return errors.New("server: source fence not yet installed")
	}
	return nil
}

// confirmSourceFences brackets all per-group leader reads with the same complete
// metadata intent. No partial result is returned on failure or layout changes.
func (s *Server) confirmSourceFences(ctx context.Context, source cluster.NodeID) (map[string][]cluster.SourceFenceConfirmation, error) {
	if source == "" || s.repl == nil {
		return nil, errors.New("server: invalid fence confirmation source")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return nil, err
	}
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return nil, err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	generation := record.FencedNodes[source]
	if generation == 0 {
		return nil, errors.New("server: source has no authorized fence")
	}
	participants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return nil, err
	}
	receivers := make([]cluster.NodeID, 0, len(participants))
	for _, node := range participants {
		if node != source {
			receivers = append(receivers, node)
		}
	}
	out := make(map[string][]cluster.SourceFenceConfirmation)
	for _, name := range []string{"session", "shadow"} {
		state, ok := record.States[name]
		if !ok {
			continue
		}
		group := s.shards
		if name == "shadow" {
			group = s.shadowShards.Load()
		}
		if group == nil {
			return nil, errors.New("server: missing source fence group")
		}
		confirmed, err := group.ConfirmSourceFences(ctx, state, source, generation)
		if err != nil {
			return nil, err
		}
		if err := group.ConfirmIngressFences(ctx, state, receivers, source, generation); err != nil {
			return nil, err
		}
		out[name] = confirmed
	}
	if len(out) == 0 {
		return nil, errors.New("server: no source fence groups")
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return nil, err
	}
	current, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return nil, err
	}
	currentParticipants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(participants, currentParticipants) {
		return nil, errors.New("server: ingress participants changed during confirmation")
	}
	if !bytes.Equal(raw, current) {
		return nil, errors.New("server: source fence intent changed during confirmation")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Server) confirmLocalIngressFence(ctx context.Context, source cluster.NodeID, generation uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.meshFence == nil {
		return errors.New("server: missing mesh fence gate")
	}
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return err
	}
	if source == "" || generation == 0 || record.FencedNodes[source] != generation {
		return errors.New("server: ingress fence lacks current authority")
	}
	s.installMeshFence(record)
	return ctx.Err()
}
