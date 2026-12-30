package server

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 使用真实Server装配与持久日志，唯独不启动定时协调循环，故障边界可精确指定。
func preparedMetadataStepCluster(t *testing.T) (map[string]*testRig, func() *testRig, []byte, metadataPromotionIntent) {
	t.Helper()
	rigs, peers, leader := newPlacementCluster(t, 5, true)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := leader().s.requestMetadataVoterPolicy(ctx, metadataVoterFill, 0); err != nil {
		t.Fatal(err)
	}
	if err := leader().s.AddClusterNonVotingMember("d", peers["d"], 4); err != nil {
		t.Fatal(err)
	}
	if err := rigs["d"].s.startReplication(ctx); err != nil {
		t.Fatal(err)
	}
	if err := rigs["d"].s.startDataShards(ctx); err != nil {
		t.Fatal(err)
	}
	phase, err := leader().s.reconcileMetadataVoters(ctx)
	if err != nil || phase != "prepared" {
		t.Fatal("未生成真实晋升意图", phase, err)
	}
	raw, err := leader().s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	policy := metadataVoterPolicy(policyRecord(t, raw))
	if policy.Intent == nil || policy.Intent.Phase != metadataPromotionPending {
		t.Fatal(policy)
	}
	return rigs, leader, raw, *policy.Intent
}

func restartMetadataStepNode(t *testing.T, r *testRig) {
	t.Helper()
	var err error
	r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf, Logger: slog.New(slog.NewTextHandler(r.logw, nil))})
	if err != nil {
		t.Fatal(err)
	}
	if err = r.s.startReplicationGroup(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err = r.s.startReplication(ctx); err != nil {
		t.Fatal(err)
	}
	if err = r.s.startDataShards(ctx); err != nil {
		t.Fatal(err)
	}
}

func metadataStepSnapshot(t *testing.T, s *Server) cluster.MetadataMembership {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snapshot, err := s.repl.ReadMetadataMembership(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestMetadataCancellationWaitsForQuorumRecovery(t *testing.T) {
	rigs, leader, _, intent := preparedMetadataStepCluster(t)
	coordinator := leader()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	err := coordinator.s.requestMetadataVoterPolicy(ctx, metadataVoterManual, 1)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	before, err := coordinator.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	pending := metadataVoterPolicy(policyRecord(t, before))
	if pending.Intent == nil || pending.Intent.Phase != metadataPromotionCancelling {
		t.Fatal(pending)
	}
	if snapshot := metadataStepSnapshot(t, coordinator.s); snapshot.Configuration != intent.Configuration {
		t.Fatal("断开多数派前取消已执行")
	}
	var stopped []*testRig
	for _, id := range []string{"a", "b", "c"} {
		if rigs[id] != coordinator {
			if err := rigs[id].s.Close(); err != nil {
				t.Fatal(err)
			}
			stopped = append(stopped, rigs[id])
		}
	}
	if len(stopped) != 2 {
		t.Fatal("没有实际移除多数派")
	}
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	_, err = coordinator.s.reconcileMetadataVoters(ctx)
	cancel()
	if err == nil {
		t.Fatal("失去多数派仍完成取消")
	}
	after, err := coordinator.s.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("失去多数派改写或清除了未决意图", err)
	}
	// 恢复一个原voter足以重新形成3票配置的多数派，无需等待全部节点。
	restartMetadataStepNode(t, stopped[0])
	ctx, cancel = context.WithTimeout(context.Background(), 15*time.Second)
	phase, err := leader().s.reconcileMetadataVoters(ctx)
	cancel()
	if err != nil || phase != "cancelling" {
		t.Fatal(phase, err)
	}
	advanced := metadataStepSnapshot(t, leader().s)
	if advanced.Configuration <= intent.Configuration || advanced.ReplicaCeiling < intent.CancelMarker {
		t.Fatal("取消没有推进配置或保留墓碑", advanced)
	}
	for _, member := range advanced.Members {
		if member.ID == "d" && !member.NonVoting {
			t.Fatal("取消候选被晋升")
		}
	}
	ctx, cancel = context.WithTimeout(context.Background(), 15*time.Second)
	phase, err = leader().s.reconcileMetadataVoters(ctx)
	cancel()
	if err != nil || phase != string(metadataPromotionInvalidated) {
		t.Fatal(phase, err)
	}
	final, err := leader().s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	policy := metadataVoterPolicy(policyRecord(t, final))
	if policy.Intent != nil || policy.Mode != metadataVoterManual || policy.Attempt != intent.Attempt || !policy.Reserved[intent.CancelMarker] {
		t.Fatal("恢复丢失取消依据", policy)
	}
	restartMetadataStepNode(t, stopped[1])
}

// 在调用边界丢弃真实提交的结果；成员变化和恢复读取仍走真实Raft与原盘。
// 这是确定性的结果不可用注入，不声称模拟了TCP层某一个报文的丢失。
func TestMetadataVoterRecoversUnavailableCommittedResult(t *testing.T) {
	for _, cancelling := range []bool{false, true} {
		name := "promotion"
		if cancelling {
			name = "cancellation"
		}
		t.Run(name, func(t *testing.T) {
			rigs, leader, original, intent := preparedMetadataStepCluster(t)
			coordinator := leader()
			if cancelling {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				err := coordinator.s.requestMetadataVoterPolicy(ctx, metadataVoterManual, 1)
				cancel()
				if err != nil {
					t.Fatal(err)
				}
				var errRead error
				original, errRead = coordinator.s.kv.Get(shardLayoutKey)
				if errRead != nil {
					t.Fatal(errRead)
				}
			}
			// 返回给调用方的错误不携带“已经成功”这一信息，恢复不能依赖它猜测结果。
			unavailableResult := func() error {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				phase, err := coordinator.s.reconcileMetadataVoters(ctx)
				want := "promoting"
				if cancelling {
					want = "cancelling"
				}
				if err != nil || phase != want {
					t.Fatal("故障注入前未真实提交", phase, err)
				}
				return context.DeadlineExceeded
			}
			if err := unavailableResult(); err != context.DeadlineExceeded {
				t.Fatal(err)
			}
			committed := metadataStepSnapshot(t, coordinator.s)
			if committed.Configuration <= intent.Configuration {
				t.Fatal("未发生真实成员配置提交")
			}
			still, err := coordinator.s.kv.Get(shardLayoutKey)
			if err != nil || !bytes.Equal(still, original) {
				t.Fatal("结果恢复前意图已改写", err)
			}
			if err := coordinator.s.Close(); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(15 * time.Second)
			for {
				found := false
				for _, r := range rigs {
					if r != coordinator && r.s.repl.IsLeader() && r.s.repl.Barrier(time.Second) == nil {
						found = true
					}
				}
				if found {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("结果不可用后协调者退出未换主")
				}
				time.Sleep(20 * time.Millisecond)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			phase, err := leader().s.reconcileMetadataVoters(ctx)
			cancel()
			want := string(metadataPromotionCommitted)
			if cancelling {
				want = string(metadataPromotionInvalidated)
			}
			if err != nil || phase != want {
				t.Fatal("未从权威配置恢复结果", phase, err)
			}
			recovered := metadataStepSnapshot(t, leader().s)
			if recovered.Configuration != committed.Configuration {
				t.Fatal("未知结果被重新提交", committed.Configuration, recovered.Configuration)
			}
			for _, member := range recovered.Members {
				if member.ID == "d" && member.NonVoting != cancelling {
					t.Fatal("恢复改变已提交角色", member)
				}
			}
			raw, err := leader().s.kv.Get(shardLayoutKey)
			if err != nil {
				t.Fatal(err)
			}
			policy := metadataVoterPolicy(policyRecord(t, raw))
			if policy.Intent != nil || policy.Attempt != intent.Attempt || !policy.Reserved[intent.CancelMarker] {
				t.Fatal("恢复创建新尝试或丢失保留身份", policy)
			}
			restartMetadataStepNode(t, coordinator)
			restored, err := coordinator.s.kv.Get(shardLayoutKey)
			if err != nil || !bytes.Equal(raw, restored) {
				t.Fatal("原协调者原盘恢复改变最终记录", err)
			}
		})
	}
}
