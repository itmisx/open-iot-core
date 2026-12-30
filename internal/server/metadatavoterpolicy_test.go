package server

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
)

func TestMetadataVoterPolicyVersionAndDataPolicyPreservation(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	record.MetadataVoterLimit = 3
	bounded, _ := json.Marshal(record)
	enabled, err := planMetadataVoterPolicy(bounded, metadataVoterFill, 0)
	if err != nil {
		t.Fatal(err)
	}
	next := policyRecord(t, enabled)
	if next.Version != 5 || next.MetadataVoterPolicy.Mode != metadataVoterFill || next.MetadataVoterPolicy.Generation != 1 || !reflect.DeepEqual(record.States, next.States) {
		t.Fatal("策略升级改变数据布局或缺失版本")
	}
	next.MetadataVoterPolicy.Reserved = map[uint64]bool{10: true}
	reserved, _ := json.Marshal(next)
	changed, err := planPlacementPolicy(reserved, placementModeMembers, 1)
	if err != nil {
		t.Fatal(err)
	}
	after := policyRecord(t, changed)
	if after.Version != 5 || !reflect.DeepEqual(after.MetadataVoterPolicy, next.MetadataVoterPolicy) {
		t.Fatal("数据策略切换降版或丢失投票策略")
	}
	for _, mutate := range []func(*shardLayoutsRecord){
		func(r *shardLayoutsRecord) { r.Version = 4 },
		func(r *shardLayoutsRecord) { r.MetadataVoterPolicy = nil },
		func(r *shardLayoutsRecord) { r.MetadataVoterLimit = 0 },
	} {
		invalid := after
		mutate(&invalid)
		bad, _ := json.Marshal(invalid)
		if _, err := decodeShardLayouts(bad); err == nil {
			t.Fatal("无效v5记录被接受")
		}
	}
}

func TestMetadataCancellationReservationConflictsWithAdmissionCAS(t *testing.T) {
	for _, reservationFirst := range []bool{true, false} {
		s, raw, _ := policyFixture(t)
		record := policyRecord(t, raw)
		record.MetadataVoterLimit = 3
		bounded, _ := json.Marshal(record)
		enabled, err := planMetadataVoterPolicy(bounded, metadataVoterFill, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.commitPlacementIntent(context.Background(), raw, enabled); err != nil {
			t.Fatal(err)
		}
		current := policyRecord(t, enabled)
		marker, err := nextMetadataCancellationMarker(current, *current.MetadataVoterPolicy, 9)
		if err != nil || marker != 10 {
			t.Fatal(marker, err)
		}
		current.MetadataVoterPolicy.Reserved = map[uint64]bool{marker: true}
		reserved, _ := json.Marshal(current)
		admission, err := planMetadataIdentityBindings(enabled, nil, "new", marker)
		if err != nil {
			t.Fatal(err)
		}
		first, second := reserved, admission
		if !reservationFirst {
			first, second = admission, reserved
		}
		if err := s.commitPlacementIntent(context.Background(), enabled, first); err != nil {
			t.Fatal(err)
		}
		if err := s.commitPlacementIntent(context.Background(), enabled, second); err == nil {
			t.Fatal("同一副本号的两项CAS均成功")
		}
		if reservationFirst {
			if _, err := planMetadataIdentityBindings(reserved, nil, "new", marker); err == nil {
				t.Fatal("接纳占用了取消保留身份")
			}
		} else {
			actual := policyRecord(t, admission)
			next, err := nextMetadataCancellationMarker(actual, *actual.MetadataVoterPolicy, 9)
			if err != nil || next <= marker {
				t.Fatal("新的取消规划复用已接纳身份", next, err)
			}
		}
	}
}
