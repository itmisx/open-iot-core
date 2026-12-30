package server

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/session"
)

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
		indices := []uint64{r.s.sessionLocal.SessionAppliedIndex(uint64(16)), r.s.sessionLocal.SessionAppliedIndex(uint64(16) + 1)}
		if err := r.s.reconcileSessionSourceFences(context.Background()); err != nil {
			t.Fatal(err)
		}
		for i, old := range indices {
			if got := r.s.sessionLocal.SessionAppliedIndex(uint64(16) + uint64(i)); got != old {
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
