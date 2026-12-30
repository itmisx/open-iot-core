package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"sort"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

type placementRecoveryAgreement struct {
	Agreement cluster.PlacementAgreement `json:"agreement"`
	Fences    map[cluster.NodeID]uint64  `json:"fences"`
}

func validateRecoveryAgreement(record shardLayoutsRecord, name string, participants []cluster.NodeID) error {
	recovery, ok := record.RecoveryAgreements[name]
	if !ok || len(record.FencedNodes) == 0 || !maps.Equal(recovery.Fences, record.FencedNodes) {
		return errors.New("server: missing current recovery authority")
	}
	state := record.States[name]
	if state.Target == nil {
		return errors.New("server: recovery needs migration target")
	}
	for _, replicas := range state.Target {
		for node := range replicas {
			if record.FencedNodes[node] != 0 {
				return errors.New("server: recovery target retains fenced node")
			}
		}
	}
	if !slices.Equal(participants, recovery.Agreement.Participants) {
		return errors.New("server: recovery participants changed")
	}
	if err := recovery.Agreement.ValidateSourceFenceFor(state, record.FencedNodes); err != nil {
		return err
	}
	dataCapability := sessionSourceFenceCapability
	if name == "shadow" {
		dataCapability = shadowSourceFenceCapability
	}
	for _, capability := range []string{dataCapability, cluster.FencedPlacementRecoveryCapability, cluster.MigrationSourceFenceCapability, fencedRetirementCapability} {
		if !slices.Contains(recovery.Agreement.Common, capability) {
			return errors.New("server: incomplete recovery capabilities")
		}
	}
	return nil
}

func (s *Server) confirmPlacementRecovery(ctx context.Context, raw []byte, record shardLayoutsRecord, name string, group *cluster.ShardGroup) error {
	participants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return err
	}
	agreement, err := group.NegotiateSourceFenceCapabilities(ctx, record.States[name], participants, record.FencedNodes)
	if err != nil {
		return err
	}
	candidate := placementRecoveryAgreement{Agreement: agreement, Fences: maps.Clone(record.FencedNodes)}
	saved := record.RecoveryAgreements[name]
	if record.RecoveryAgreements == nil {
		record.RecoveryAgreements = map[string]placementRecoveryAgreement{}
	}
	record.RecoveryAgreements[name] = candidate
	if err := validateRecoveryAgreement(record, name, participants); err != nil {
		return err
	}
	if err := group.PrepareSourceFenceAgreement(ctx, record.States[name], record.FencedNodes, agreement); err != nil {
		return err
	}
	if err := s.observeRecoveryFences(ctx, raw, record, name, group, participants); err != nil {
		return err
	}
	if reflect.DeepEqual(saved, candidate) {
		return nil
	}
	if !s.repl.IsLeader() {
		return cluster.ErrNotLeader
	}
	after, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if err := s.commitPlacementIntent(ctx, raw, after); err != nil {
		return err
	}
	return errors.New("server: recovery agreement saved; reread required")
}

// Every use re-observes data and receiving fences; the stored agreement is not
// permanent permission to omit peers after a restart or layout change.
func (s *Server) placementRecoveryOmissions(ctx context.Context, name string, expected cluster.PlacementState) (map[cluster.NodeID]uint64, error) {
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
	if len(record.FencedNodes) == 0 {
		return nil, nil
	}
	if !reflect.DeepEqual(record.States[name], expected) {
		return nil, errPlacementBusy
	}
	participants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return nil, err
	}
	if err := validateRecoveryAgreement(record, name, participants); err != nil {
		return nil, err
	}
	group := s.shards
	if name == "shadow" {
		group = s.shadowShards.Load()
	}
	if group == nil {
		return nil, errors.New("server: recovery group unavailable")
	}
	fresh, err := group.NegotiateSourceFenceCapabilities(ctx, expected, participants, record.FencedNodes)
	if err != nil {
		return nil, err
	}
	if !reflect.DeepEqual(fresh, record.RecoveryAgreements[name].Agreement) {
		return nil, errors.New("server: recovery capabilities changed")
	}
	if err := s.observeRecoveryFences(ctx, raw, record, name, group, participants); err != nil {
		return nil, err
	}
	return maps.Clone(record.FencedNodes), nil
}

func (s *Server) observeRecoveryFences(ctx context.Context, raw []byte, record shardLayoutsRecord, name string, group *cluster.ShardGroup, participants []cluster.NodeID) error {
	// Source lease expiry and fresh receiver fencing address different windows.
	s.retirementMu.Lock()
	elapsed := true
	for source, generation := range record.FencedNodes {
		elapsed = s.fenceGrace.elapsed(source, generation, time.Now()) && elapsed
	}
	s.retirementMu.Unlock()
	if !elapsed {
		return errFenceGracePending
	}
	receivers := make([]cluster.NodeID, 0, len(participants))
	// Include data-only participants as well as metadata/access members.
	for node := range record.RecoveryAgreements[name].Agreement.Members {
		receivers = append(receivers, node)
	}
	sort.Slice(receivers, func(i, j int) bool { return receivers[i] < receivers[j] })
	for source, generation := range record.FencedNodes {
		if _, err := group.ConfirmMigrationSourceFences(ctx, record.States[name], source, generation); err != nil {
			return err
		}
		if err := group.ConfirmIngressFences(ctx, record.States[name], receivers, source, generation); err != nil {
			return err
		}
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return err
	}
	current, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return err
	}
	if !bytes.Equal(raw, current) {
		return errPlacementBusy
	}
	currentParticipants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return err
	}
	if !slices.Equal(participants, currentParticipants) {
		return errors.New("server: recovery participants changed")
	}
	return ctx.Err()
}
