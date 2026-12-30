package server

import (
	"context"
	"github.com/itmisx/open-iot-core/internal/cluster"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/shadow"
)

func TestAutomaticMetadataVoterCoordinatorFailover(t *testing.T) {
	testAutomaticMetadataPromotion(t, false)
}

func TestAutomaticMetadataVoterRecoversCommittedPendingIntent(t *testing.T) {
	testAutomaticMetadataPromotion(t, true)
}

// 两条都在晋升途中停掉协调者，区别只在停的那一刻意图是否已经提交。
func testAutomaticMetadataPromotion(t *testing.T, afterCommit bool) {
	rigs, peers, leader := newAutomaticPlacementClusterWithVoterLimit(t, 5)
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/metadata-voter-policy", `{"mode":"fill","expectedPolicyGeneration":0}`); code != 202 {
		t.Fatal(code, string(body))
	}
	if err := leader().s.AddClusterNonVotingMember("d", peers["d"], 4); err != nil {
		t.Fatal(err)
	}
	var committedAttempt, committedConfiguration uint64
	old := leader()
	deadline := time.Now().Add(30 * time.Second)
	for {
		raw, err := old.s.kv.Get(shardLayoutKey)
		if err != nil {
			t.Fatal(err)
		}
		if intent := policyRecord(t, raw).MetadataVoterPolicy.Intent; intent != nil {
			if !afterCommit {
				break
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			snapshot, readErr := old.s.repl.ReadMetadataMembership(ctx)
			cancel()
			if readErr == nil {
				outcome, observeErr := observeMetadataPromotion(*intent, snapshot)
				if observeErr == nil && outcome == metadataPromotionCommitted {
					committedAttempt, committedConfiguration = intent.Attempt, snapshot.Configuration
					break
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("未观察到目标恢复窗口", "已提交但意图未释放", afterCommit)
		}
		time.Sleep(10 * time.Millisecond)
	}
	old.stop()
	deadline = time.Now().Add(20 * time.Second)
	for {
		found := false
		for _, r := range rigs {
			if r != old && r.s.repl != nil && r.s.repl.IsLeader() {
				found = true
			}
		}
		if found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("协调者退出后未选出新leader")
		}
		time.Sleep(50 * time.Millisecond)
	}
	// 恢复原协调者，使余下成功流程始终保有四票配置的多数派。
	restartMetadataControlPlane(t, old)
	deadline = time.Now().Add(60 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		snapshot, err := leader().s.repl.ReadMetadataMembership(ctx)
		cancel()
		promoted := false
		if err == nil {
			for _, member := range snapshot.Members {
				if member.ID == "d" {
					promoted = !member.NonVoting
				}
			}
		}
		raw, readErr := leader().s.kv.Get(shardLayoutKey)
		if readErr == nil {
			record := policyRecord(t, raw)
			if promoted && record.MetadataVoterPolicy.Intent == nil && record.MetadataVoterPolicy.Attempt > 0 {
				if afterCommit && (record.MetadataVoterPolicy.Attempt != committedAttempt || snapshot.Configuration != committedConfiguration) {
					t.Fatal("已提交恢复重复生成尝试或改变成员配置", record.MetadataVoterPolicy, snapshot.Configuration)
				}
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("自动投票补位未收敛", err, leader().s.metadataVoterObservation.Load())
		}
		time.Sleep(100 * time.Millisecond)
	}
	d := rigs["d"]
	if !d.cfg.Cluster.Replication.MetadataNonVoting {
		t.Fatal("测试必须保留初始non-voter配置")
	}
	d.stop()
	restartMetadataControlPlane(t, d)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	var restored cluster.MetadataMembership
	var err error
	// 重启与均衡可能恰逢换主，只读快照在原5秒总期限内等待，不重放写。
	for {
		attempt, stop := context.WithTimeout(ctx, time.Second)
		restored, err = d.s.repl.ReadMetadataMembership(attempt)
		stop()
		if err == nil || ctx.Err() != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, member := range restored.Members {
		if member.ID == "d" {
			found = !member.NonVoting
		}
	}
	if !found {
		t.Fatal("晋升节点原盘重启丢失投票角色")
	}
	// CLU-211：元数据晋升不授予数据副本，重启不能因此开放设备入口。
	if d.s.Ready() || len(d.s.MQTTAddrs()) != 0 {
		t.Fatal("尚未分配数据副本的节点开放了设备入口")
	}
	// 晋升节点刚原盘重启，元数据就绪早于它的数据组能响应协商；
	// 代数要在等待之后再读，否则用的是等待期间可能已经过期的那一个。
	waitPlacementCapabilitiesReady(t, leader, 15*time.Second)
	raw, err := leader().s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	dataPolicy := placementPolicy(policyRecord(t, raw))
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", map[string]any{"mode": "members", "expectedPolicyGeneration": dataPolicy.Generation}); code != 202 {
		t.Fatal(code, string(body))
	}
	deadline = time.Now().Add(90 * time.Second)
	allServing := func() bool {
		for _, r := range rigs {
			if !r.s.Ready() || len(r.s.MQTTAddrs()) == 0 {
				return false
			}
		}
		raw, err := leader().s.kv.Get(shardLayoutKey)
		if err != nil {
			return false
		}
		for _, state := range policyRecord(t, raw).States {
			if state.Target != nil || state.Generation != 2 {
				return false
			}
		}
		return true
	}
	for !allServing() {
		if time.Now().After(deadline) {
			for id, r := range rigs {
				t.Logf("node=%s notReady=%v mqtt=%v", id, r.s.ready.NotReady(), r.s.MQTTAddrs())
				if raw, err := r.s.kv.Get(shardLayoutKey); err == nil {
					t.Logf("node=%s layout=%s", id, raw)
				}
			}
			t.Fatal("晋升节点重启后数据自动放置未使全部节点设备入口就绪")
		}
		time.Sleep(50 * time.Millisecond)
	}
	// 固定HRW布局将a的两个shadow副本全部迁出；它仍有session副本，
	// 应通过远端路由继续服务，不能因单组本地副本数为零永久不就绪。
	raw, err = rigs["a"].s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, members := range policyRecord(t, raw).States["shadow"].Current {
		if _, exists := members["a"]; exists {
			t.Fatal("未覆盖整组远程访问")
		}
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	_, err = rigs["a"].s.applyForwardedShadow(ctx, "", shadow.Command{Kind: shadow.CmdUpdate, Thing: "after-voter-recovery", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"restored": true}}})
	cancel()
	if err != nil {
		t.Fatal("整组迁出后影子写入失败", err)
	}
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/metadata-voter-policy", `{"mode":"manual","expectedPolicyGeneration":1}`); code != 202 {
		t.Fatal(code, string(body))
	}
	if code, body := leader().adminReq(t, "GET", "/api/admin/v1/cluster/metadata-voter-policy", nil); code != 200 {
		t.Fatal(code, string(body))
	}
}

func TestAutomaticMetadataVotersStayBoundedAtCapacity(t *testing.T) {
	_, peers, leader := newAutomaticPlacementCluster(t)
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/metadata-voter-policy", `{"mode":"fill","expectedPolicyGeneration":0}`); code != 202 {
		t.Fatal(code, string(body))
	}
	if err := leader().s.AddClusterNonVotingMember("d", peers["d"], 4); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		snapshot, err := leader().s.repl.ReadMetadataMembership(ctx)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		voters, learner := 0, false
		for _, member := range snapshot.Members {
			if !member.NonVoting {
				voters++
			}
			if member.ID == "d" {
				learner = member.NonVoting
			}
		}
		raw, err := leader().s.kv.Get(shardLayoutKey)
		if err != nil {
			t.Fatal(err)
		}
		policy := policyRecord(t, raw).MetadataVoterPolicy
		if voters != 3 || !learner || policy.Attempt != 0 || policy.Intent != nil {
			t.Fatal("满额仍产生补位或投票抖动", voters, learner, policy)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// 控制面恢复与最终所有节点设备就绪分别验收，避免恢复协调者时阻塞后续成员收敛。
func restartMetadataControlPlane(t *testing.T, r *testRig) {
	t.Helper()
	var err error
	r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf, Logger: slog.New(slog.NewTextHandler(r.logw, nil))})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel, r.done = cancel, make(chan error, 1)
	go func() { r.done <- r.s.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for slices.Contains(r.s.ready.NotReady(), compMeta) {
		if time.Now().After(deadline) {
			t.Fatal("元数据未在10秒内恢复", r.s.ready.NotReady())
		}
		select {
		case err := <-r.done:
			t.Fatal("控制面恢复退出", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
}
