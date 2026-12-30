package server

import (
	"context"
	"errors"
	"testing"
	"time"
)

// 从后台生成的真实意图进入生产外部动作，允许CAS竞争但不复用旧授权。
func TestMetadataVoterExternalCancellationDuringPromotion(t *testing.T) {
	for _, action := range []string{"drain", "fence", "exclude"} {
		t.Run(action, func(t *testing.T) {
			_, peers, leader := newAutomaticPlacementClusterWithVoterLimit(t, 5)
			if action == "drain" {
				if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", `{"mode":"members","expectedPolicyGeneration":0}`); code != 202 {
					t.Fatal(code, string(body))
				}
			}
			if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/metadata-voter-policy", `{"mode":"fill","expectedPolicyGeneration":0}`); code != 202 {
				t.Fatal(code, string(body))
			}
			if err := leader().s.AddClusterNonVotingMember("d", peers["d"], 4); err != nil {
				t.Fatal(err)
			}
			read := func() ([]byte, shardLayoutsRecord) {
				t.Helper()
				raw, err := leader().s.kv.Get(shardLayoutKey)
				if err != nil {
					t.Fatal(err)
				}
				return raw, policyRecord(t, raw)
			}
			deadline := time.Now().Add(30 * time.Second)
			var original []byte
			var intent metadataPromotionIntent
			for {
				raw, record := read()
				if p := metadataVoterPolicy(record); p.Intent != nil && p.Intent.Phase == metadataPromotionPending {
					original, intent = raw, *p.Intent
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("未观察到真实pending晋升意图")
				}
				time.Sleep(10 * time.Millisecond)
			}
			if intent.Node != "d" {
				t.Fatal("候选身份不符", intent)
			}
			applied := func(record shardLayoutsRecord) bool {
				switch action {
				case "drain":
					return placementPolicy(record).Draining["d"]
				case "fence":
					return record.FencedNodes["d"] != 0
				default:
					return record.ExcludedNodes["d"]
				}
			}
			deadline = time.Now().Add(30 * time.Second)
			for {
				_, current := read()
				if applied(current) {
					break
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				var err error
				switch action {
				case "drain":
					err = leader().s.requestPlacementDrain(ctx, "d", placementPolicy(current).Generation)
				case "fence":
					_, _, err = leader().s.requestNodeFence(ctx, "d", current.FenceGeneration)
				default:
					err = leader().s.excludePlacementNode(ctx, "d")
				}
				cancel()
				if err != nil && !errors.Is(err, errPlacementBusy) {
					t.Fatal("外部动作失败", err)
				}
				if time.Now().After(deadline) {
					t.Fatal("外部动作未在期限内持久化", err)
				}
				// 只对明确的CAS冲突重新读取状态并提出新请求，不重试未知业务结果。
				time.Sleep(20 * time.Millisecond)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			snapshot, err := leader().s.repl.ReadMetadataMembership(ctx)
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			_, final := read()
			policy := metadataVoterPolicy(final)
			if snapshot.Configuration <= intent.Configuration || !policy.Reserved[intent.CancelMarker] || policy.Intent != nil {
				t.Fatal("最终动作先于取消屏障或遗失永久身份", snapshot.Configuration, policy)
			}
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			err = leader().s.authorizeMetadataPromotion(ctx, original, intent)
			cancel()
			if err == nil {
				t.Fatal("迟到请求复用了旧晋升授权")
			}
			// 观察多个协调周期；围栏/排空/排除不能被新一轮补位重新选中。
			deadline = time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				_, current := read()
				now := metadataVoterPolicy(current)
				if !applied(current) || now.Intent != nil || now.Attempt != policy.Attempt || !now.Reserved[intent.CancelMarker] {
					t.Fatal("外部动作后重新晋升或回收取消身份", current)
				}
				time.Sleep(100 * time.Millisecond)
			}
		})
	}
}
