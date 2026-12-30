package server

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

const automaticPlacementCapability = "membership-placement-policy-v4"
const automaticPlacementSettle = 3 * time.Second

type automaticPlacementObservation struct {
	Phase      string `json:"phase"`
	Error      string `json:"error,omitempty"`
	ObservedAt int64  `json:"observedAt"`
}

func (s *Server) observeAutomaticPlacement(phase string, err error) {
	observation := &automaticPlacementObservation{Phase: phase, ObservedAt: time.Now().UnixMilli()}
	if err != nil {
		observation.Error = err.Error()
	}
	s.automaticObservation.Store(observation)
}

func (s *Server) readPlacementRecord(ctx context.Context) ([]byte, shardLayoutsRecord, error) {
	var record shardLayoutsRecord
	if s.repl == nil {
		return nil, record, errInvalidPlacement
	}
	if !s.repl.IsLeader() {
		return nil, record, cluster.ErrNotLeader
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return nil, record, err
	}
	if err := ctx.Err(); err != nil {
		return nil, record, err
	}
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return nil, record, err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, record, err
	}
	err = json.Unmarshal(raw, &record)
	return raw, record, err
}

// Every healthy control/data participant must understand policy version 4.
// Only already committed permanent fences may omit a participant.
func (s *Server) confirmAutomaticPlacementCapabilities(ctx context.Context, raw []byte, record shardLayoutsRecord) ([]byte, error) {
	return s.confirmPolicyCapabilities(ctx, raw, record, automaticPlacementCapability)
}

func (s *Server) confirmPolicyCapabilities(ctx context.Context, raw []byte, record shardLayoutsRecord, required string) ([]byte, error) {
	if required != automaticPlacementCapability && required != metadataVoterCapability && required != dataAccessCapability {
		return nil, errors.New("server: unknown policy capability")
	}
	participants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return nil, err
	}
	agreements := map[string]cluster.PlacementAgreement{}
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
			return nil, errors.New("server: placement group not ready")
		}
		var agreement cluster.PlacementAgreement
		if len(record.FencedNodes) > 0 {
			agreement, err = group.NegotiateSourceFenceCapabilities(ctx, state, participants, record.FencedNodes)
			if err == nil {
				err = agreement.ValidateSourceFenceFor(state, record.FencedNodes)
			}
		} else {
			agreement, err = group.NegotiatePlacementCapabilities(ctx, state)
			if err == nil {
				err = agreement.ValidateFor(state)
			}
		}
		if err != nil {
			return nil, err
		}
		if !slices.Contains(agreement.Common, required) {
			return nil, errors.New("server: participant lacks required policy capability")
		}
		agreements[name] = agreement
	}

	current, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(participants, current) {
		return nil, errPlacementBusy
	}
	// 全组协商成功后才原子保存证据；离线参与者不能留下部分授权。
	changed := false
	for name, agreement := range agreements {
		saved := record.Agreements
		if len(record.FencedNodes) > 0 {
			if record.FenceAgreements == nil {
				record.FenceAgreements = map[string]cluster.PlacementAgreement{}
			}
			saved = record.FenceAgreements
		} else if saved == nil {
			record.Agreements = map[string]cluster.PlacementAgreement{}
			saved = record.Agreements
		}
		changed = changed || !reflect.DeepEqual(saved[name], agreement)
		saved[name] = agreement
	}
	if changed {
		after, err := json.Marshal(record)
		if err != nil {
			return nil, err
		}
		if err := s.commitPlacementIntent(ctx, raw, after); err != nil {
			return nil, err
		}
		raw = after
	}
	// 最早的旧版不读取复制布局，因此策略提交前必须落本地降级守卫。
	// prepare 仍走接收端授权，不能绕过刚持久化的能力证据。
	for _, name := range []string{"session", "shadow"} {
		agreement, ok := agreements[name]
		if !ok {
			continue
		}
		group := s.shards
		if name == "shadow" {
			group = s.shadowShards.Load()
		}
		if required == dataAccessCapability {
			err = group.PrepareDataAccessAgreement(ctx, record.States[name], agreement, record.FencedNodes)
		} else if required == metadataVoterCapability {
			err = group.PrepareMetadataVoterAgreement(ctx, record.States[name], agreement, record.FencedNodes)
		} else if len(record.FencedNodes) > 0 {
			err = group.PrepareSourceFenceAgreement(ctx, record.States[name], record.FencedNodes, agreement)
		} else {
			err = group.PreparePlacementAgreement(ctx, record.States[name], agreement)
		}
		if err != nil {
			return nil, err
		}
	}
	current, err = s.placementServiceParticipants(ctx)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(participants, current) {
		return nil, errPlacementBusy
	}
	return raw, nil
}

func (s *Server) requestPlacementPolicy(ctx context.Context, mode string, expected uint64) error {
	raw, record, err := s.readPlacementRecord(ctx)
	if err != nil {
		return err
	}
	after, err := planPlacementPolicy(raw, mode, expected)
	if err != nil {
		return err
	}
	raw, err = s.confirmAutomaticPlacementCapabilities(ctx, raw, record)
	if err != nil {
		return err
	}
	after, err = planPlacementPolicy(raw, mode, expected)
	if err != nil {
		return err
	}
	return s.commitPlacementIntent(ctx, raw, after)
}

func (s *Server) requestPlacementDrain(ctx context.Context, id cluster.NodeID, expected uint64) error {
	raw, record, err := s.readPlacementRecord(ctx)
	if err != nil {
		return err
	}
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return err
	}
	after, err := planPlacementDrain(raw, members, id, expected)
	if err != nil {
		return err
	}
	raw, err = s.confirmAutomaticPlacementCapabilities(ctx, raw, record)
	if err != nil {
		return err
	}
	raw, cancelled, err := s.prepareMetadataNodeCancellation(ctx, raw, id)
	if err != nil {
		return err
	}
	if cancelled != nil {
		snapshot, err := s.repl.ReadMetadataMembership(ctx)
		if err != nil {
			return err
		}
		after, err := planMetadataCancellationCompletion(raw, cancelled.Attempt, snapshot, func(candidate []byte) ([]byte, error) {
			return planPlacementDrain(candidate, snapshot.Members, id, expected)
		})
		if err != nil {
			return err
		}
		return s.commitPlacementIntent(ctx, raw, after)
	}
	members, err = s.repl.ReadMembers(ctx)
	if err != nil {
		return err
	}
	after, err = planPlacementDrain(raw, members, id, expected)
	if err != nil {
		return err
	}
	return s.commitPlacementIntent(ctx, raw, after)
}

// Separate from replica migration and retirement: a slow capability probe must
// not stop an already committed migration or wait behind a draining socket.
func (s *Server) runAutomaticPlacement(ctx context.Context) {
	// 只借用「布局一变就醒」：迁移刚落定或策略刚改时不必再等一个周期。
	// 本循环没有要逐步推进的工作，其余时候保持空闲间隔。
	var pacer controlPacer
	readLayout := func() ([]byte, error) { return s.kv.Get(shardLayoutKey) }
	var observed string
	var since time.Time
	for {
		if !pacer.wait(ctx, readLayout) {
			return
		}
		raw, err := readLayout()
		if err == nil {
			pacer.begin(raw)
		}
		pacer.end(false)
		if !s.repl.IsLeader() {
			observed = ""
			s.observeAutomaticPlacement("standby", nil)
			continue
		}
		// Manual clusters retain the previous idle path without quorum traffic.
		var record shardLayoutsRecord
		if err != nil || json.Unmarshal(raw, &record) != nil {
			continue
		}
		if placementPolicy(record).Mode != placementModeMembers {
			observed = ""
			s.observeAutomaticPlacement("manual", nil)
			continue
		}
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		phase, err := s.advanceAutomaticPlacement(attempt, &observed, &since)
		cancel()
		s.observeAutomaticPlacement(phase, err)
	}
}

func (s *Server) advanceAutomaticPlacement(ctx context.Context, observed *string, since *time.Time) (string, error) {
	raw, record, err := s.readPlacementRecord(ctx)
	if err != nil {
		*observed = ""
		return "waiting", err
	}
	if placementPolicy(record).Mode != placementModeMembers {
		*observed = ""
		return "manual", nil
	}
	for _, state := range record.States {
		if state.Target != nil {
			*observed = ""
			return "migrating", nil
		}
	}
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		*observed = ""
		return "waiting", err
	}
	candidates, err := automaticPlacementCandidates(record, members)
	if err != nil {
		*observed = ""
		return "blocked", err
	}
	fingerprint, _ := json.Marshal(struct {
		Policy  placementPolicyRecord
		Members map[cluster.NodeID]string
	}{placementPolicy(record), candidates})
	if *observed != string(fingerprint) {
		*observed = string(fingerprint)
		*since = time.Now()
		return "settling", nil
	}
	if time.Since(*since) < automaticPlacementSettle {
		return "settling", nil
	}
	after, err := planAutomaticDataAccessPlacement(raw, members)
	if errors.Is(err, cluster.ErrPlacementUnchanged) {
		return "settled", nil
	}
	if err != nil {
		return "blocked", err
	}
	raw, err = s.confirmPolicyCapabilities(ctx, raw, record, dataAccessCapability)
	if err != nil {
		return "capabilities", err
	}
	current, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return "waiting", err
	}
	latest, err := automaticPlacementCandidates(record, current)
	if err != nil {
		return "blocked", err
	}
	if !reflect.DeepEqual(candidates, latest) {
		*observed = ""
		return "settling", errPlacementBusy
	}
	after, err = planAutomaticDataAccessPlacement(raw, current)
	if err != nil {
		return "waiting", err
	}
	if err := s.commitPlacementIntent(ctx, raw, after); err != nil {
		return "waiting", err
	}
	*observed = ""
	s.emitAudit("cluster", "", "PUT", "/cluster/placement", "AutomaticPlacement", "")
	var committed shardLayoutsRecord
	if err := json.Unmarshal(after, &committed); err != nil {
		return "waiting", err
	}
	for _, state := range committed.States {
		if state.Target != nil {
			return "migrating", nil
		}
	}
	return "settled", nil
}
