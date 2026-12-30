package server

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
)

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
