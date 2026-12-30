package server

import (
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func TestMetadataCancellationMarkerCoversAllReservations(t *testing.T) {
	record := shardLayoutsRecord{MetadataIdentities: map[cluster.NodeID]uint64{"accepted": 11}}
	policy := metadataVoterPolicyRecord{Reserved: map[uint64]bool{17: true}}
	for _, test := range []struct{ raft, want uint64 }{{3, 18}, {23, 24}} {
		got, err := nextMetadataCancellationMarker(record, policy, test.raft)
		if err != nil || got != test.want {
			t.Fatalf("marker=%d err=%v", got, err)
		}
	}
	for _, source := range []string{"raft", "binding", "reservation"} {
		rec := shardLayoutsRecord{MetadataIdentities: map[cluster.NodeID]uint64{}}
		p := metadataVoterPolicyRecord{Reserved: map[uint64]bool{}}
		ceiling := uint64(0)
		switch source {
		case "raft":
			ceiling = ^uint64(0)
		case "binding":
			rec.MetadataIdentities["old"] = ^uint64(0)
		case "reservation":
			p.Reserved[^uint64(0)] = true
		}
		if _, err := nextMetadataCancellationMarker(rec, p, ceiling); err == nil {
			t.Fatal("溢出身份来源未拒绝", source)
		}
	}
}

func TestMetadataVoterPolicyCannotReviveCancelledIntent(t *testing.T) {
	record := shardLayoutsRecord{MetadataVoterLimit: 3, MetadataIdentities: map[cluster.NodeID]uint64{"b": 2}}
	original := metadataVoterPolicyRecord{Generation: 1, Mode: metadataVoterFill, Attempt: 1, Reserved: map[uint64]bool{3: true}, Intent: &metadataPromotionIntent{Attempt: 1, PolicyGeneration: 1, Node: "b", Address: "b:1234", Replica: 2, Configuration: 8, CancelMarker: 3, Phase: metadataPromotionPending}}
	if err := validateMetadataVoterPolicy(original, record); err != nil {
		t.Fatal(err)
	}
	disabled, err := changeMetadataVoterMode(original, metadataVoterManual, 1)
	if err != nil {
		t.Fatal(err)
	}
	enabled, err := changeMetadataVoterMode(disabled, metadataVoterFill, 2)
	if err != nil {
		t.Fatal(err)
	}
	if original.Intent.Phase != metadataPromotionPending || enabled.Intent.Phase != metadataPromotionCancelling || enabled.Intent.Configuration != 8 || enabled.Intent.Attempt != 1 {
		t.Fatal("模式变化复活或改写了原尝试")
	}
	if err := validateMetadataVoterPolicy(enabled, record); err != nil {
		t.Fatal(err)
	}
	if _, err := changeMetadataVoterMode(enabled, metadataVoterManual, 1); err == nil {
		t.Fatal("旧策略代数被接受")
	}
	for _, mutate := range []func(*metadataVoterPolicyRecord){
		func(p *metadataVoterPolicyRecord) { p.Reserved = map[uint64]bool{2: true, 3: true} },
		func(p *metadataVoterPolicyRecord) { p.Intent.CancelMarker = 4 },
		func(p *metadataVoterPolicyRecord) { p.Intent.Replica = 7 },
		func(p *metadataVoterPolicyRecord) { p.Intent.Phase = metadataPromotionPending },
		func(p *metadataVoterPolicyRecord) { p.Intent.Configuration = 0 },
		func(p *metadataVoterPolicyRecord) { p.Intent.Attempt++ },
		func(p *metadataVoterPolicyRecord) { p.Intent.PolicyGeneration = p.Generation + 1 },
	} {
		invalid := enabled
		intent := *enabled.Intent
		invalid.Intent = &intent
		mutate(&invalid)
		if err := validateMetadataVoterPolicy(invalid, record); err == nil {
			t.Fatal("无效保留身份或意图被接受")
		}
	}
}

func TestMetadataCancellationReleaseRequiresAdvancedConfiguration(t *testing.T) {
	original := metadataVoterPolicyRecord{Generation: 1, Mode: metadataVoterFill, Attempt: 7, Reserved: map[uint64]bool{9: true}, Intent: &metadataPromotionIntent{Attempt: 7, PolicyGeneration: 1, Node: "b", Address: "b:1234", Replica: 2, Configuration: 20, CancelMarker: 9, Phase: metadataPromotionPending}}
	if _, err := finishMetadataPromotionCancellation(original, 7, 21); err == nil {
		t.Fatal("未取消的意图被释放")
	}
	for _, request := range []struct {
		node    cluster.NodeID
		attempt uint64
	}{{"c", 7}, {"b", 6}} {
		if _, err := cancelMetadataPromotion(original, request.node, request.attempt); err == nil {
			t.Fatal("旧身份/尝试授权被接受")
		}
	}
	cancelling, err := cancelMetadataPromotion(original, "b", 7)
	if err != nil {
		t.Fatal(err)
	}
	if original.Intent.Phase != metadataPromotionPending {
		t.Fatal("取消修改了CAS前记录")
	}
	for _, configuration := range []uint64{0, 19, 20} {
		if _, err := finishMetadataPromotionCancellation(cancelling, 7, configuration); err == nil {
			t.Fatal("没有配置推进证据仍清除意图", configuration)
		}
	}
	if _, err := finishMetadataPromotionCancellation(cancelling, 6, 21); err == nil {
		t.Fatal("旧尝试清除了当前意图")
	}
	done, err := finishMetadataPromotionCancellation(cancelling, 7, 21)
	if err != nil || done.Intent != nil || done.Attempt != 7 || !done.Reserved[9] || cancelling.Intent == nil {
		t.Fatalf("释放意图丢失墓碑或修改旧值: %+v %v", done, err)
	}
}
