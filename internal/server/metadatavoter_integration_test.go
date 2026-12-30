package server

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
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
	// 收敛之后两条的状态相同，晋升节点原盘重启、数据放置与切回 manual
	// 由换主那条验收，不再跑第二遍（TST-395）。
	if afterCommit {
		return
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
