package server

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/session"
	"github.com/itmisx/open-iot-core/internal/shadow"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestSessionSourceFenceRealLogAndRestart(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	ctx := context.Background()
	original := &session.State{ClientID: "session-fence", Epoch: 1, ExpiryInterval: 3600}
	if err := r.s.sessions.Save(ctx, original); err != nil {
		t.Fatal(err)
	}
	message := session.QueuedMsg{Topic: "preserved", QoS: 1, Payload: []byte("before-fence")}
	if err := r.s.sessions.AppendQueued(original.ClientID, message); err != nil {
		t.Fatal(err)
	}
	fence, err := store.EncodeSessionSourceFence("a", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.shards.ProposeShard(16, fence); err != nil {
		t.Fatal(err)
	}
	// The local leader must not replace an existing healthy owner after the
	// source fence applies, including after restoring the original disk.
	check := func() {
		t.Helper()
		healthy, err := r.s.owners.Claim(ctx, "ownership-fence", "b")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.s.owners.Claim(ctx, "ownership-fence", "a"); err == nil {
			t.Fatal("fenced origin acquired ownership")
		}
		node, epoch, found := r.s.owners.Lookup(ctx, "ownership-fence")
		if !found || node != "b" || epoch != healthy {
			t.Fatal("rejected claim changed owner", node, epoch, found)
		}
		changed := original.Clone()
		changed.ExpiryInterval = 42
		if err := r.s.sessions.Save(ctx, changed); !errors.Is(err, cluster.ErrStaleEpoch) {
			t.Fatal("旧来源保存未拒绝", err)
		}
		if err := r.s.sessions.AppendQueued(original.ClientID, message); !errors.Is(err, cluster.ErrStaleEpoch) {
			t.Fatal("旧来源入队未拒绝", err)
		}
		if _, err := r.s.sessions.TakeQueued(original.ClientID); !errors.Is(err, cluster.ErrStaleEpoch) {
			t.Fatal("旧来源取队未拒绝", err)
		}
		st, found, err := r.s.sessions.Load(ctx, original.ClientID)
		if err != nil || !found || st.ExpiryInterval != original.ExpiryInterval || len(st.Queued) != 1 || string(st.Queued[0].Payload) != "before-fence" {
			t.Fatal("被拒操作改变了已有队列", st, found, err)
		}
	}
	check()
	r.stop()
	r.start()
	check()
}

func TestSessionFenceReconcileInstallsAndRestartsWithoutLogChurn(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) {
		clusterConfig(t, c, "a")
		c.Cluster.Replication.SessionShards = 2
	})
	r.start()
	if err := r.s.reconcileSessionSourceFences(context.Background()); err != nil {
		t.Fatal(err)
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planNodeFenceRecord(before, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	wait := func() {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			ready := true
			for shard := uint64(16); shard < uint64(16)+2; shard++ {
				generation, err := r.s.sessionLocal.SessionSourceFenceGeneration(shard, "a")
				if err != nil {
					t.Fatal(err)
				}
				ready = ready && generation == 1
			}
			if ready {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("后台未安装全部会话数据围栏")
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
	wait()
	current, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(current, &record); err != nil {
		t.Fatal(err)
	}
	if len(record.Agreements["session"].Common) == 0 {
		t.Fatal("未保存能力证据")
	}
	assertNoChurn := func() {
		t.Helper()
		// Automatic installation has already been observed. Stop and join all
		// background producers before measuring this manual reconciliation:
		// startup Expire also advances the session applied index after restart.
		r.s.bgStop()
		if err := r.s.stopDeviceServing(); err != nil {
			t.Fatal(err)
		}
		if err := r.s.admin.stop(); err != nil {
			t.Fatal(err)
		}
		r.s.wg.Wait()
		// 停机只是不再等过期清理的结果（CLU-326），已发起的那一条仍可能稍后
		// 落进测量区间。取消之后不会再发起新的，所以这样的写入至多一条：第一次
		// 量到增长时再量一次，仍增长就只能是重复安装写的。
		grew := func() bool {
			index := func() [2]uint64 {
				return [2]uint64{r.s.sessionLocal.SessionAppliedIndex(16), r.s.sessionLocal.SessionAppliedIndex(17)}
			}
			before := index()
			if err := r.s.reconcileSessionSourceFences(context.Background()); err != nil {
				t.Fatal(err)
			}
			after := index()
			if after != before {
				t.Log("测量期间日志增长", before, after)
			}
			return after != before
		}
		if grew() && grew() {
			t.Fatal("重复安装写入新日志")
		}
	}
	assertNoChurn()
	r.stop()
	r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf})
	if err != nil {
		t.Fatal(err)
	}
	restartCtx, restartCancel := context.WithCancel(context.Background())
	r.cancel, r.done = restartCancel, make(chan error, 1)
	go func() { r.done <- r.s.Run(restartCtx) }()
	deadline := time.Now().Add(15 * time.Second)
	for {
		// MQTTAddrs 的设备锁同步发布启动完成后的 shards 指针。
		if len(r.s.MQTTAddrs()) > 0 && r.s.shards != nil && r.s.shards.Ready() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("围栏节点控制面未恢复")
		}
		time.Sleep(25 * time.Millisecond)
	}
	wait()
	assertNoChurn()
	err = r.s.sessions.Save(context.Background(), &session.State{ClientID: "after-reconcile", Epoch: 1, ExpiryInterval: 3600})
	if !errors.Is(err, cluster.ErrStaleEpoch) {
		t.Fatal("自动围栏未拒绝旧来源", err)
	}
	if _, found, err := r.s.sessions.Load(context.Background(), "after-reconcile"); err != nil || found {
		t.Fatal("被拒绝写入产生了会话", found, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.s.reconcileSessionSourceFences(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

type fencedShadowTestLog func(context.Context, string, []byte) error

func (f fencedShadowTestLog) AppendShadow(ctx context.Context, id string, raw []byte) error {
	return f(ctx, id, raw)
}

func TestDelayedMetadataShadowRejectedAtFenceTransaction(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	s.shadows = store.NewShadowStore(kv)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	rs, err := shadow.NewReplicatedStore(s.shadows, fencedShadowTestLog(func(ctx context.Context, id string, raw []byte) error {
		guarded, err := stampShadowServiceOrigin(raw, "a")
		if err != nil {
			return err
		}
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		var post func()
		err = kv.InTx(true, func(tx store.Tx) error {
			var applyErr error
			post, applyErr = s.applyShadowCommandTx(id, guarded, tx)
			return applyErr
		})
		if err == nil {
			post()
		}
		return err
	}), "a")
	if err != nil {
		t.Fatal(err)
	}
	s.shadowRepl = rs
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := rs.Apply(ctx, shadow.Command{Kind: shadow.CmdUpdate, Thing: "delayed", Patch: shadow.Object{"reported": shadow.Object{"value": 1}}, NowSec: 1})
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	before, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planNodeFenceRecord(before, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(ctx, before, after); err != nil {
		t.Fatal(err)
	}
	// 让请求继续；不能用入口检查、请求取消或墙上时钟替代事务围栏。
	unblock()
	if err := <-result; !errors.Is(err, errShadowServiceUnavailable) {
		t.Fatal("迟到请求未收到确定性 503", err)
	}
	if _, found := s.shadows.Get("delayed", ""); found {
		t.Fatal("围栏后的迟到写入生效")
	}
}

func TestMetadataShadowFenceRealRaftOrdering(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	cmd := shadow.Command{Kind: shadow.CmdUpdate, Thing: "fence-order", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"value": 1}}}
	if _, err := r.s.shadowRepl.Apply(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planNodeFenceRecord(before, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	// 直接走复制入口，故意绕过许可入口检查，代表早已进入系统的旧请求。
	if _, err := r.s.shadowRepl.Apply(context.Background(), cmd); !errors.Is(err, errShadowServiceUnavailable) {
		t.Fatal("旧来源写入未拒绝", err)
	}
	doc, found := r.s.shadows.Get("fence-order", "")
	if !found || doc.Version != 1 {
		t.Fatal("拒绝仍改变文档版本", doc)
	}
	if err := r.s.repl.Barrier(5 * time.Second); err != nil {
		t.Fatal("业务拒绝误停复制组", err)
	}
	// 同一日志上的未围栏来源仍可写；raw 保持数字字面量。
	raw, err := shadow.EncodeCommand(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.replStore.Apply(context.Background(), meta.Command{ID: "legacy-after-metadata-fence", Kind: meta.CmdNop, Shadow: raw}); err != nil {
		t.Fatal(err)
	}
	doc, found = r.s.shadows.Get("fence-order", "")
	if !found || doc.Version != 1 {
		t.Fatal("元数据无来源写入绕过围栏", doc)
	}
	guarded, err := stampShadowServiceOrigin(raw, "b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.replStore.Apply(context.Background(), meta.Command{ID: "unfenced-source", Kind: meta.CmdNop, Shadow: guarded}); err != nil {
		t.Fatal(err)
	}
	doc, found = r.s.shadows.Get("fence-order", "")
	if !found || doc.Version != 2 {
		t.Fatal("误拒绝其他来源", doc)
	}
}

func TestShadowOriginEncodingAndLegacyReplay(t *testing.T) {
	raw := []byte(`{"v":1,"patch":{"reported":{"large":9007199254740993}},"serviceOrigin":"spoof"}`)
	stamped, err := stampShadowServiceOrigin(raw, "real")
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(stamped, &fields); err != nil {
		t.Fatal(err)
	}
	if string(fields["serviceOrigin"]) != `"real"` || string(fields["patch"]) != `{"reported":{"large":9007199254740993}}` {
		t.Fatal(string(stamped))
	}
	for _, raw := range []string{"null", "[]", "bad"} {
		if _, err := stampShadowServiceOrigin([]byte(raw), "a"); err == nil {
			t.Fatal(raw)
		}
	}
	if _, err := stampShadowServiceOrigin([]byte(`{}`), ""); err == nil {
		t.Fatal("空来源")
	}
	if err := checkShadowServiceOrigin(nil, []byte(`{"v":1}`)); err != nil {
		t.Fatal("历史日志不可重放", err)
	}
	if err := checkShadowServiceOrigin(nil, stamped); err == nil {
		t.Fatal("无事务也执行新来源")
	}
}

func TestShadowOriginFenceRecordValidation(t *testing.T) {
	for _, tc := range []struct {
		name, layout, origin string
		denied               bool
	}{
		{"allowed", `{"version":2}`, `"a"`, false},
		{"fenced", `{"version":3,"fence_generation":1,"fenced_nodes":{"a":1}}`, `"a"`, true},
		{"other", `{"version":3,"fence_generation":1,"fenced_nodes":{"a":1}}`, `"b"`, false},
		{"excluded", `{"version":2,"excluded_nodes":{"a":true}}`, `"a"`, true},
		{"broken", `broken`, `"a"`, true},
		{"missing-version", `{}`, `"a"`, true},
		{"invalid-fence", `{"version":3,"fence_generation":2,"fenced_nodes":{"a":1}}`, `"a"`, true},
		{"invalid-exclusion", `{"version":2,"excluded_nodes":{"a":false}}`, `"a"`, true},
		{"empty-origin", `{"version":2}`, `""`, true},
		{"null-origin", `{"version":2}`, `null`, true},
		{"numeric-origin", `{"version":2}`, `1`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := store.NewMemKV()
			defer kv.Close()
			err := kv.InTx(true, func(tx store.Tx) error {
				if err := tx.Set(shardLayoutKey, []byte(tc.layout)); err != nil {
					return err
				}
				return checkShadowServiceOrigin(tx, []byte(`{"serviceOrigin":`+tc.origin+`}`))
			})
			if (err != nil) != tc.denied {
				t.Fatal("围栏结果错误", err)
			}
		})
	}
}

func TestLegacyMetadataShadowRequiresNoFence(t *testing.T) {
	for _, tc := range []struct {
		layout string
		denied bool
	}{
		{"", false},
		{`{"version":2}`, false},
		{`{"version":3,"fence_generation":1,"fenced_nodes":{"a":1}}`, true},
		{`{"version":2,"excluded_nodes":{"a":true}}`, true},
	} {
		kv := store.NewMemKV()
		err := kv.InTx(true, func(tx store.Tx) error {
			if tc.layout != "" {
				if err := tx.Set(shardLayoutKey, []byte(tc.layout)); err != nil {
					return err
				}
			}
			return checkShadowServiceOrigin(tx, []byte(`{"v":1}`))
		})
		if (err != nil) != tc.denied {
			t.Fatal(tc.layout, err)
		}
		kv.Close()
	}
}

func TestShadowFenceReconcileInstallsAndRestartsWithoutLogChurn(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) {
		clusterConfig(t, c, "a")
		c.Cluster.Replication.SessionShards = 1
		c.Cluster.Replication.ShadowShards = 2
	})
	r.start()
	if err := r.s.reconcileShadowSourceFences(context.Background()); err != nil {
		t.Fatal(err)
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planNodeFenceRecord(before, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	wait := func() {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			ready := true
			for shard := shadowShardBase; shard < shadowShardBase+2; shard++ {
				generation, err := r.s.shadows.ShadowSourceFenceGeneration(shard, "a")
				if err != nil {
					t.Fatal(err)
				}
				ready = ready && generation == 1
			}
			if ready {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("后台未安装全部影子围栏")
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
	wait()
	current, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(current, &record); err != nil {
		t.Fatal(err)
	}
	if len(record.Agreements["shadow"].Common) == 0 {
		t.Fatal("未保存能力证据")
	}
	assertNoChurn := func() {
		t.Helper()
		indices := []uint64{r.s.shadows.ShadowAppliedIndex(shadowShardBase), r.s.shadows.ShadowAppliedIndex(shadowShardBase + 1)}
		if err := r.s.reconcileShadowSourceFences(context.Background()); err != nil {
			t.Fatal(err)
		}
		for i, old := range indices {
			if got := r.s.shadows.ShadowAppliedIndex(shadowShardBase + uint64(i)); got != old {
				t.Fatal("重复安装写入新日志", old, got)
			}
		}
	}
	assertNoChurn()
	r.stop()
	r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf})
	if err != nil {
		t.Fatal(err)
	}
	restartCtx, restartCancel := context.WithCancel(context.Background())
	r.cancel, r.done = restartCancel, make(chan error, 1)
	go func() { r.done <- r.s.Run(restartCtx) }()
	deadline := time.Now().Add(15 * time.Second)
	for {
		group := r.s.shadowShards.Load()
		if group != nil && group.Ready() && len(r.s.MQTTAddrs()) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("围栏节点控制面未恢复")
		}
		time.Sleep(25 * time.Millisecond)
	}
	wait()
	assertNoChurn()
	_, err = r.s.shadowRepl.Apply(context.Background(), shadow.Command{Kind: shadow.CmdUpdate, Thing: "after-reconcile", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"value": 1}}})
	var domain *shadow.Error
	if !errors.As(err, &domain) || domain.Code != 503 {
		t.Fatal("自动安装的围栏未拒绝旧来源", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.s.reconcileShadowSourceFences(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestShadowShardFenceRealLogAndRestart(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) {
		clusterConfig(t, c, "a")
		c.Cluster.Replication.SessionShards = 1
		c.Cluster.Replication.ShadowShards = 1
	})
	r.start()
	cmd := shadow.Command{Kind: shadow.CmdUpdate, Thing: "shard-fence", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"value": 1}}}
	if _, err := r.s.shadowRepl.Apply(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	// 直接注入真实分片日志以测试存储协议，不代表已开放协调者围栏操作。
	raw, err := json.Marshal(shadowShardEnvelope{ID: "fence-a-1", Fence: &store.ShadowSourceFence{Source: "a", Generation: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.shadowShards.Load().ProposeShard(shadowShardBase, raw); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		_, err := r.s.shadowRepl.Apply(context.Background(), cmd)
		var domain *shadow.Error
		if !errors.As(err, &domain) || domain.Code != 503 {
			t.Fatal("分片围栏未拒绝", err)
		}
		doc, found := r.s.shadows.Get("shard-fence", "")
		if !found || doc.Version != 1 {
			t.Fatal(doc)
		}
	}
	check()
	r.stop()
	r.start()
	check()
	rawCommand, err := shadow.EncodeCommand(cmd)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := json.Marshal(shadowShardEnvelope{ID: "legacy-after-fence", Raw: rawCommand})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.shadowShards.Load().ProposeShard(shadowShardBase, legacy); err != nil {
		t.Fatal(err)
	}
	doc, found := r.s.shadows.Get("shard-fence", "")
	if !found || doc.Version != 1 {
		t.Fatal("无来源提案绕过原盘恢复后的围栏", doc)
	}
	forged, err := stampShadowServiceOrigin(rawCommand, "b")
	if err != nil {
		t.Fatal(err)
	}
	response, err := r.s.handleShadowWriteRPC("a", forged)
	if err != nil {
		t.Fatal(err)
	}
	denied, err := decodeShadowRPCResponse(response)
	if err != nil || denied.Domain == nil || denied.Domain.Code != 503 {
		t.Fatal("载荷伪造来源绕过分片围栏", denied, err)
	}
	forged, err = stampShadowServiceOrigin(rawCommand, "a")
	if err != nil {
		t.Fatal(err)
	}
	response, err = r.s.handleShadowWriteRPC("b", forged)
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := decodeShadowRPCResponse(response)
	if err != nil || accepted.Domain != nil || accepted.Result == nil || accepted.Result.Version != 2 {
		t.Fatal("转发节点丢失认证来源", accepted, err)
	}

}

func TestShadowShardFenceMergePreservesOrder(t *testing.T) {
	fence, _ := json.Marshal(shadowShardEnvelope{ID: "fence", Fence: &store.ShadowSourceFence{Source: "a", Generation: 1}})
	write, _ := json.Marshal(shadowShardEnvelope{ID: "write", Source: "a", Raw: json.RawMessage(`{"v":1}`)})
	merged, _, n, err := mergeShadowShardProposals([][]byte{fence, write})
	if err != nil || n != 2 {
		t.Fatal(n, err)
	}
	decoded, err := decodeShadowShardEnvelopes(merged)
	if err != nil || len(decoded) != 2 || decoded[0].Fence == nil || decoded[0].Fence.Source != "a" || decoded[1].Source != "a" || decoded[1].ID != "write" {
		t.Fatal(decoded, err)
	}
	for _, bad := range []string{
		`{"id":"x","fence":{"source":"a","generation":0}}`,
		`{"id":"x","fence":{"source":"a","generation":1},"raw":{"v":1}}`,
		`{"id":"x","fence":{"source":"a","generation":1},"source":"a"}`,
		`{"fence":{"source":"a","generation":1},"batch":[{"id":"x","raw":{"v":1}}]}`,
	} {
		if _, err := decodeShadowShardEnvelopes([]byte(bad)); err == nil {
			t.Fatal("apply 接受非法围栏", bad)
		}
		if _, _, _, err := mergeShadowShardProposals([][]byte{[]byte(bad)}); err == nil {
			t.Fatal("merge 接受非法围栏", bad)
		}
	}
}
