package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/store"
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

func TestMetadataVoterCandidateStableAndBounded(t *testing.T) {
	record := shardLayoutsRecord{MetadataVoterLimit: 3}
	members := []cluster.Member{
		{ID: "z", Addr: "z:1"}, {ID: "y", Addr: "y:1"},
		{ID: "b", Addr: "b:1", NonVoting: true}, {ID: "a", Addr: "a:1", NonVoting: true},
	}
	before := slices.Clone(members)
	for range len(members) {
		candidate, found, err := metadataVoterCandidate(record, members)
		if err != nil || !found || candidate.ID != "a" || !candidate.NonVoting {
			t.Fatal(candidate, found, err)
		}
		members = append(members[1:], members[0])
	}
	if !reflect.DeepEqual(before, members) {
		t.Fatal("selection changed the membership snapshot")
	}
	members[3].NonVoting = false
	if candidate, found, err := metadataVoterCandidate(record, members); err != nil || found || candidate.ID != "" {
		t.Fatal("new learner displaced an existing voter", candidate, found, err)
	}
	// 永久围栏不会立即释放Raft中的投票名额。
	record.FencedNodes = map[cluster.NodeID]uint64{"z": 1}
	if _, found, err := metadataVoterCandidate(record, members); err != nil || found {
		t.Fatal("fenced voter incorrectly freed a slot", found, err)
	}
}

func TestMetadataVoterCandidateExclusionsAndInvalidSnapshots(t *testing.T) {
	members := []cluster.Member{{ID: "v", Addr: "v:1"}}
	for _, id := range []cluster.NodeID{"a", "b", "c", "d"} {
		members = append(members, cluster.Member{ID: id, Addr: string(id) + ":1", NonVoting: true})
	}
	record := shardLayoutsRecord{MetadataVoterLimit: 3,
		FencedNodes: map[cluster.NodeID]uint64{"a": 1}, ExcludedNodes: map[cluster.NodeID]bool{"b": true},
		PlacementPolicy: &placementPolicyRecord{Mode: placementModeMembers, Generation: 1, Draining: map[cluster.NodeID]bool{"c": true}},
	}
	candidate, found, err := metadataVoterCandidate(record, members)
	if err != nil || !found || candidate.ID != "d" {
		t.Fatal(candidate, found, err)
	}
	record.PlacementPolicy.Draining["d"] = true
	if _, found, err := metadataVoterCandidate(record, members); err != nil || found {
		t.Fatal("excluded learner selected", found, err)
	}
	for name, snapshot := range map[string][]cluster.Member{
		"empty":             nil,
		"no-voter":          {{ID: "a", Addr: "a:1", NonVoting: true}},
		"empty-id":          {{Addr: "a:1"}},
		"empty-address":     {{ID: "a"}},
		"duplicate-id":      {{ID: "a", Addr: "a:1"}, {ID: "a", Addr: "b:1", NonVoting: true}},
		"duplicate-address": {{ID: "a", Addr: "a:1"}, {ID: "b", Addr: "a:1", NonVoting: true}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, found, err := metadataVoterCandidate(record, snapshot); err == nil || found {
				t.Fatal("invalid membership accepted", found, err)
			}
		})
	}
	record.MetadataVoterLimit = 0
	if _, found, err := metadataVoterCandidate(record, members); err == nil || found {
		t.Fatal("unbounded policy accepted", found, err)
	}
}

func TestMetadataVoterSkipsUnreadyLearnerWithoutRemovingVoters(t *testing.T) {
	record := shardLayoutsRecord{MetadataVoterLimit: 3}
	members := []cluster.Member{{ID: "v", Addr: "v:1"}, {ID: "z", Addr: "z:1", NonVoting: true}, {ID: "a", Addr: "a:1", NonVoting: true}}
	before := append([]cluster.Member(nil), members...)
	var calls []cluster.NodeID
	unavailable := errors.New("candidate unavailable")
	candidate, found, err := preparedMetadataVoterCandidate(context.Background(), record, members, func(_ context.Context, m cluster.Member) error {
		calls = append(calls, m.ID)
		if m.ID == "a" {
			return unavailable
		}
		return nil
	})
	if err != nil || !found || candidate.ID != "z" || !reflect.DeepEqual(calls, []cluster.NodeID{"a", "z"}) || !reflect.DeepEqual(before, members) {
		t.Fatal(candidate, found, err, calls)
	}
	record.MetadataVoterLimit = 1
	if _, found, err := preparedMetadataVoterCandidate(context.Background(), record, members, func(context.Context, cluster.Member) error { t.Fatal("满额时探测候选"); return nil }); err != nil || found {
		t.Fatal(found, err)
	}
	record.MetadataVoterLimit = 3
	if _, found, err := preparedMetadataVoterCandidate(context.Background(), record, members, func(context.Context, cluster.Member) error { return unavailable }); found || !errors.Is(err, unavailable) {
		t.Fatal("全部不可达时隐藏失败", found, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if _, found, err := preparedMetadataVoterCandidate(ctx, record, members, func(context.Context, cluster.Member) error { cancel(); return unavailable }); found || !errors.Is(err, context.Canceled) {
		t.Fatal(found, err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	if _, found, err := preparedMetadataVoterCandidate(ctx2, record, members, func(context.Context, cluster.Member) error { cancel2(); return nil }); found || !errors.Is(err, context.Canceled) {
		t.Fatal("已取消调用仍发布候选", found, err)
	}

}

func TestMetadataVoterCandidateHasIndividualProbeBudget(t *testing.T) {
	record := shardLayoutsRecord{MetadataVoterLimit: 3}
	members := []cluster.Member{{ID: "v", Addr: "v:1"}, {ID: "a", Addr: "a:1", NonVoting: true}, {ID: "b", Addr: "b:1", NonVoting: true}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	candidate, found, err := preparedMetadataVoterCandidate(ctx, record, members, func(probe context.Context, m cluster.Member) error {
		deadline, ok := probe.Deadline()
		if !ok || time.Until(deadline) > time.Second {
			t.Fatal("单候选没有独立预算")
		}
		if m.ID == "a" {
			<-probe.Done()
			return probe.Err()
		}
		return nil
	})
	if err != nil || !found || candidate.ID != "b" || ctx.Err() != nil {
		t.Fatal(candidate, found, err)
	}
}

func TestMetadataPromotionIntentUsesRealCredentialsAndAtomicReservation(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.MetadataVoterLimit = 3 })
	r.start()
	if err := r.s.AddClusterNonVotingMember("b", freeAddr(t), 2); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	snapshot, err := r.s.repl.ReadMetadataMembership(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var candidate cluster.Member
	for _, m := range snapshot.Members {
		if m.ID == "b" {
			candidate = m
		}
	}
	raw, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	enabled, err := planMetadataVoterPolicy(raw, metadataVoterFill, 0)
	if err != nil {
		t.Fatal(err)
	}
	// 内存夹具执行CAS，避免绕过尚未接线的生产能力/守卫启用流程。
	fixture, fixtureRaw, _ := policyFixture(t)
	if err := fixture.commitPlacementIntent(ctx, fixtureRaw, enabled); err != nil {
		t.Fatal(err)
	}
	planned, err := planMetadataPromotionIntent(enabled, snapshot, candidate)
	if err != nil {
		t.Fatal(err)
	}
	record := policyRecord(t, planned)
	intent := record.MetadataVoterPolicy.Intent
	if intent == nil || !record.MetadataVoterPolicy.Reserved[intent.CancelMarker] || intent.Configuration != snapshot.Configuration {
		t.Fatal("意图没有固定配置和取消身份")
	}
	if got, err := metadataIntentMember(*intent, snapshot); err != nil || got != candidate {
		t.Fatal(got, err)
	}
	if outcome, err := observeMetadataPromotion(*intent, snapshot); err != nil || outcome != metadataPromotionUnresolved {
		t.Fatal(outcome, err)
	}
	cancellingRaw, err := planCancelMetadataPromotion(planned, intent.Node, intent.Attempt)
	if err != nil {
		t.Fatal(err)
	}
	cancellingRecord := policyRecord(t, cancellingRaw)
	if _, err := r.s.advanceMetadataPromotion(ctx, cancellingRaw, cancellingRecord, snapshot); err == nil {
		t.Fatal("未持久化的取消意图执行了屏障")
	}
	still, err := r.s.repl.ReadMetadataMembership(ctx)
	if err != nil || still.Configuration != snapshot.Configuration {
		t.Fatal("授权拒绝后配置改变", err)
	}
	if _, err := planCancelMetadataPromotion(planned, intent.Node, intent.Attempt+1); err == nil {
		t.Fatal("旧尝试取消了当前意图")
	}
	if err := r.s.repl.InvalidateMetadataPromotion(ctx, intent.CancelMarker, intent.Configuration, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	advanced, err := r.s.repl.ReadMetadataMembership(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if outcome, err := observeMetadataPromotion(*intent, advanced); err != nil || outcome != metadataPromotionInvalidated {
		t.Fatal(outcome, err)
	}
	// 即使配置号更大，也不能将重用身份或变化地址认作原尝试成功。
	wrong := *intent
	wrong.Address = "other:1"
	if _, err := observeMetadataPromotion(wrong, advanced); err == nil {
		t.Fatal("恢复接受不同地址的身份")
	}
	if _, err := planMetadataPromotionIntent(planned, snapshot, candidate); err == nil {
		t.Fatal("覆盖了在途尝试")
	}
	admission, err := planMetadataIdentityBindings(enabled, nil, "c", intent.CancelMarker)
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.commitPlacementIntent(ctx, enabled, planned); err != nil {
		t.Fatal(err)
	}
	if err := fixture.commitPlacementIntent(ctx, enabled, admission); err == nil {
		t.Fatal("接纳与晋升保留同号均成功")
	}
	disabled, err := planMetadataVoterPolicy(planned, metadataVoterManual, 1)
	if err != nil {
		t.Fatal(err)
	}
	var restored shardLayoutsRecord
	if err := json.Unmarshal(disabled, &restored); err != nil {
		t.Fatal(err)
	}
	if restored.MetadataVoterPolicy.Intent.Phase != metadataPromotionCancelling || restored.MetadataVoterPolicy.Intent.Configuration != intent.Configuration {
		t.Fatal("关闭策略丢失取消依据")
	}
	completed, err := planMetadataCancellationCompletion(disabled, intent.Attempt, advanced, func(candidate []byte) ([]byte, error) {
		return planAdmittedNodeFenceRecord(candidate, intent.Node)
	})
	if err != nil {
		t.Fatal(err)
	}
	fencePlan, err := planAdmittedNodeFenceRecord(disabled, intent.Node)
	if err != nil {
		t.Fatal(err)
	}
	merged, err := planMetadataCancellationCompletion(disabled, intent.Attempt, advanced, func(candidate []byte) ([]byte, error) {
		return mergeMetadataCancellationAction(candidate, fencePlan, intent.Node)
	})
	if err != nil {
		t.Fatal(err)
	}
	if string(merged) != string(completed) {
		t.Fatal("合并最终动作改变了原围栏计划")
	}
	if _, err := planMetadataCancellationCompletion(disabled, intent.Attempt, advanced, func(candidate []byte) ([]byte, error) {
		return mergeMetadataCancellationAction(candidate, disabled, intent.Node)
	}); err == nil {
		t.Fatal("无排除动作却释放了外部取消意图")
	}
	final := policyRecord(t, completed)
	if final.MetadataVoterPolicy.Intent != nil || final.FencedNodes[intent.Node] == 0 || !final.MetadataVoterPolicy.Reserved[intent.CancelMarker] {
		t.Fatal("取消与围栏未组成同一最终记录")
	}
	if _, err := planMetadataCancellationCompletion(disabled, intent.Attempt, snapshot, func(b []byte) ([]byte, error) { return b, nil }); err == nil {
		t.Fatal("旧配置下完成取消")
	}
	if _, err := planMetadataCancellationCompletion(disabled, intent.Attempt, advanced, nil); err == nil {
		t.Fatal("未指定最终动作仍释放意图")
	}
	if err := fixture.commitPlacementIntent(ctx, planned, disabled); err != nil {
		t.Fatal(err)
	}
	if err := fixture.commitPlacementIntent(ctx, disabled, completed); err != nil {
		t.Fatal(err)
	}
	if err := fixture.commitPlacementIntent(ctx, disabled, planned); err == nil {
		t.Fatal("迟到原请求覆盖最终围栏")
	}
	stale := snapshot
	stale.Configuration++
	if _, err := metadataIntentMember(*intent, stale); err == nil {
		t.Fatal("旧意图使用了新配置")
	}
	forged := cluster.Member{ID: candidate.ID, Addr: candidate.Addr, NonVoting: true}
	if _, err := planMetadataPromotionIntent(enabled, snapshot, forged); err == nil {
		t.Fatal("JSON式重建凭据被接受")
	}
}

func TestMetadataVoterGuardNeedsAllGroupEvidence(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	record.MetadataVoterLimit = 3
	participants := []cluster.NodeID{"a", "b", "c"}
	record.Agreements = map[string]cluster.PlacementAgreement{}
	for name, state := range record.States {
		encoded, _ := json.Marshal(state)
		sum := sha256.Sum256(encoded)
		digest := hex.EncodeToString(sum[:])
		common := []string{metadataVoterCapability, "placement-identity-v2", "placement-routing-v2"}
		agreement := cluster.PlacementAgreement{Participants: participants, Generation: state.Generation, Digest: digest, Common: common, Members: map[cluster.NodeID]cluster.PlacementCapabilityReport{}}
		for _, id := range participants {
			agreement.Members[id] = cluster.PlacementCapabilityReport{Node: id, Generation: state.Generation, Digest: digest, Supported: common}
		}
		record.Agreements[name] = agreement
	}
	if err := validateMetadataVoterAgreements(record, participants); err != nil {
		t.Fatal(err)
	}
	original, _ := json.Marshal(record)
	for _, mutate := range []func(*shardLayoutsRecord){
		func(r *shardLayoutsRecord) { delete(r.Agreements, "shadow") },
		func(r *shardLayoutsRecord) { r.MetadataVoterLimit = 0 },
		func(r *shardLayoutsRecord) { a := r.Agreements["session"]; a.Generation++; r.Agreements["session"] = a },
		func(r *shardLayoutsRecord) {
			a := r.Agreements["shadow"]
			a.Participants = []cluster.NodeID{"a", "b"}
			r.Agreements["shadow"] = a
		},
		func(r *shardLayoutsRecord) {
			a := r.Agreements["shadow"]
			a.Common = a.Common[1:]
			for id, report := range a.Members {
				report.Supported = report.Supported[1:]
				a.Members[id] = report
			}
			r.Agreements["shadow"] = a
		},
		func(r *shardLayoutsRecord) { r.FencedNodes = map[cluster.NodeID]uint64{"c": 1} },
	} {
		var invalid shardLayoutsRecord
		if err := json.Unmarshal(original, &invalid); err != nil {
			t.Fatal(err)
		}
		mutate(&invalid)
		if err := validateMetadataVoterAgreements(invalid, participants); err == nil {
			t.Fatal("不完整或过期的全组证据被接受")
		}
	}
	if err := validateMetadataVoterAgreements(record, []cluster.NodeID{"a", "b", "c", "d"}); err == nil {
		t.Fatal("新成员未经协商即授权守卫")
	}
}

func TestMetadataVoterGuardRejectsLiveIncompleteCapability(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.MetadataVoterLimit = 3 })
	r.start()
	raw, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	record := policyRecord(t, raw)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if phase, err := r.s.reconcileMetadataVoters(ctx); err != nil || phase != "manual" {
		t.Fatal(phase, err)
	}
	agreement, err := r.s.shards.NegotiatePlacementCapabilities(ctx, record.States["session"])
	if err != nil {
		t.Fatal(err)
	}
	agreement.Common = slices.DeleteFunc(agreement.Common, func(c string) bool { return c == metadataVoterCapability })
	for id, report := range agreement.Members {
		report.Supported = slices.DeleteFunc(report.Supported, func(c string) bool { return c == metadataVoterCapability })
		agreement.Members[id] = report
	}
	after, err := planPlacementAgreement(raw, "session", agreement)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(ctx, raw, after); err != nil {
		t.Fatal(err)
	}
	if err := r.s.shards.PrepareMetadataVoterAgreement(ctx, record.States["session"], agreement, nil); err == nil {
		t.Fatal("持久证据缺少补位能力仍接受守卫请求")
	}
	files, err := filepath.Glob(filepath.Join(r.s.replDir, "*layout*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("缺少本地布局守卫")
	}
	for _, path := range files {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var guard struct{ Version int }
		if err := json.Unmarshal(data, &guard); err != nil {
			t.Fatal(err)
		}
		if guard.Version >= 4 {
			t.Fatal("拒绝后写入补位守卫", path)
		}
	}
}

func TestMetadataVoterPolicyAPIValidationAndRoles(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.MetadataVoterLimit = 3 })
	r.start()
	path := "/api/admin/v1/cluster/metadata-voter-policy"
	for _, body := range []string{`{}`, `{"mode":"fill"}`, `{"mode":"bad","expectedPolicyGeneration":0}`, `{"mode":"fill","expectedPolicyGeneration":0,"unknown":true}`} {
		if code, raw := r.adminReq(t, "PUT", path, body); code != 400 {
			t.Fatal(code, string(raw))
		}
	}
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"fill","expectedPolicyGeneration":2}`); code != 409 {
		t.Fatal(code, string(raw))
	}
	for _, role := range []string{roleReader, roleOperator} {
		code, raw := r.adminReq(t, "PUT", "/api/admin/v1/users/voter-"+role, map[string]string{"role": role})
		var user struct {
			Token string `json:"token"`
		}
		if code != 200 || json.Unmarshal(raw, &user) != nil || user.Token == "" {
			t.Fatal(code, string(raw))
		}
		if code, raw := r.adminReqToken(t, "GET", path, nil, user.Token); code != 200 {
			t.Fatal(code, string(raw))
		}
		want := 403
		if role == roleOperator {
			want = 202
		}
		if code, raw := r.adminReqToken(t, "PUT", path, `{"mode":"fill","expectedPolicyGeneration":0}`, user.Token); code != want {
			t.Fatal(role, code, string(raw))
		}
	}
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"fill","expectedPolicyGeneration":1}`); code != 200 {
		t.Fatal(code, string(raw))
	}
	raw, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	record := policyRecord(t, raw)
	if record.Version != 5 || record.MetadataVoterPolicy.Mode != metadataVoterFill || record.MetadataVoterPolicy.Generation != 1 {
		t.Fatal(record.MetadataVoterPolicy)
	}
}

func TestMetadataIdentityReservationIsDurableAndDoesNotGrantPlacement(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	before, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planMetadataIdentityBindings(before, nil, "d", 4)
	if err != nil {
		t.Fatal(err)
	}
	var previous, next shardLayoutsRecord
	_ = json.Unmarshal(before, &previous)
	_ = json.Unmarshal(after, &next)
	if next.MetadataIdentities["d"] != 4 || !reflect.DeepEqual(previous.States, next.States) || !reflect.DeepEqual(previous.Groups, next.Groups) {
		t.Fatal("identity reservation changed data placement")
	}
	if err := kv.Set(shardLayoutKey, after, true); err != nil {
		t.Fatal(err)
	}
	blank := &Server{kv: kv}
	if id, err := blank.resolveMetadataIdentity(context.Background(), 4); err != nil || id != "d" {
		t.Fatal(id, err)
	}
	if id, err := blank.resolveMetadataIdentity(context.Background(), 99); err != nil || id != "" {
		t.Fatal("unknown identity invented", id, err)
	}
	for _, pair := range []struct {
		id      cluster.NodeID
		replica uint64
	}{{"d", 5}, {"e", 4}, {"a", 4}, {"", 5}, {"e", 0}} {
		if _, err := planMetadataIdentityBindings(after, nil, pair.id, pair.replica); err == nil {
			t.Fatal("identity conflict accepted", pair)
		}
	}
	again, err := planMetadataIdentityBindings(after, nil, "d", 4)
	if err != nil || string(again) != string(after) {
		t.Fatal("same reservation not idempotent", err)
	}
	next.MetadataIdentities["e"] = 4
	corrupt, _ := json.Marshal(next)
	if _, err := decodeShardLayouts(corrupt); err == nil {
		t.Fatal("duplicate metadata replica accepted")
	}
	if err := kv.Set(shardLayoutKey, corrupt, true); err != nil {
		t.Fatal(err)
	}
	if _, err := blank.resolveMetadataIdentity(context.Background(), 4); err == nil {
		t.Fatal("resolver accepted corrupt authority")
	}
}
