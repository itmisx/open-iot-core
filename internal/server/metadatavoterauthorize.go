package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

const metadataVoterCapability = "metadata-vacancy-fill-v5"

// 守卫准备发生在v5策略CAS之前，故授权来自已复制的全组能力证据，
// 不能要求策略已经启用，也不能只检查当前这一组。
func validateMetadataVoterAgreements(record shardLayoutsRecord, participants []cluster.NodeID) error {
	if record.MetadataVoterLimit == 0 || len(record.States) == 0 {
		return errors.New("server: metadata voter guard requires bounded placement")
	}
	return validatePolicyGuardAgreements(record, participants, metadataVoterCapability)
}

func validatePolicyGuardAgreements(record shardLayoutsRecord, participants []cluster.NodeID, capability string) error {
	if len(record.States) == 0 {
		return errors.New("server: policy guard requires placement")
	}
	agreements := record.Agreements
	if len(record.FencedNodes) > 0 {
		agreements = record.FenceAgreements
	}
	for name, state := range record.States {
		agreement, ok := agreements[name]
		if !ok || !slices.Equal(agreement.Participants, participants) {
			return errors.New("server: metadata voter guard lacks current complete agreements")
		}
		var err error
		if len(record.FencedNodes) > 0 {
			err = agreement.ValidateSourceFenceFor(state, record.FencedNodes)
		} else {
			err = agreement.ValidateFor(state)
		}
		if err != nil {
			return err
		}
		if !slices.Contains(agreement.Common, capability) {
			return errors.New("server: participant lacks metadata voter capability")
		}
	}
	return nil
}

func (s *Server) authorizeMetadataVoterGuard(ctx context.Context, name string, expected cluster.PlacementState) error {
	return s.authorizePolicyGuard(ctx, name, expected, metadataVoterCapability)
}

func (s *Server) authorizePolicyGuard(ctx context.Context, name string, expected cluster.PlacementState, capability string) error {
	if s.repl == nil {
		return errors.New("server: metadata voter guard requires metadata group")
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return err
	}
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
	if record.ExcludedNodes[cluster.NodeID(s.mf.NodeID)] || record.FencedNodes[cluster.NodeID(s.mf.NodeID)] != 0 {
		return errors.New("server: retired node cannot prepare metadata voter guard")
	}
	if !reflect.DeepEqual(record.States[name], expected) {
		return errPlacementBusy
	}
	participants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return err
	}
	if capability == metadataVoterCapability && record.MetadataVoterLimit == 0 {
		return errors.New("server: metadata voter guard requires bounded placement")
	}
	if err := validatePolicyGuardAgreements(record, participants, capability); err != nil {
		return err
	}
	after, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return err
	}
	if !bytes.Equal(raw, after) {
		return errPlacementBusy
	}
	return ctx.Err()
}
