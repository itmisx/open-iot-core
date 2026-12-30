package server

import (
	"context"
	"encoding/json"
	"errors"
)

func metadataVoterPolicy(record shardLayoutsRecord) metadataVoterPolicyRecord {
	if record.MetadataVoterPolicy == nil {
		return metadataVoterPolicyRecord{Mode: metadataVoterManual}
	}
	return *record.MetadataVoterPolicy
}

// 只规划整记录的新值；能力协商、守卫准备及CAS在管理入口完成。
func planMetadataVoterPolicy(raw []byte, mode string, expected uint64) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	if record.Version < 2 || record.MetadataVoterLimit == 0 {
		return nil, errors.New("server: automatic metadata voters require bounded identity layout")
	}
	policy, err := changeMetadataVoterMode(metadataVoterPolicy(record), mode, expected)
	if err != nil {
		return nil, err
	}
	record.MetadataVoterPolicy = &policy
	record.Version = max(5, record.Version)
	if record.PlacementPolicy == nil {
		record.PlacementPolicy = &placementPolicyRecord{Generation: 1, Mode: placementModeManual}
	}
	next, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	if _, err := decodeShardLayouts(next); err != nil {
		return nil, err
	}
	return next, nil
}

// 策略授权必须绑定全组协商后的记录，不能沿用准备守卫之前的旧CAS值。
func (s *Server) requestMetadataVoterPolicy(ctx context.Context, mode string, expected uint64) error {
	raw, record, err := s.readPlacementRecord(ctx)
	if err != nil {
		return err
	}
	if _, err := planMetadataVoterPolicy(raw, mode, expected); err != nil {
		return err
	}
	prepared, err := s.confirmPolicyCapabilities(ctx, raw, record, metadataVoterCapability)
	if err != nil {
		return err
	}
	after, err := planMetadataVoterPolicy(prepared, mode, expected)
	if err != nil {
		return err
	}
	return s.commitPlacementIntent(ctx, prepared, after)
}
