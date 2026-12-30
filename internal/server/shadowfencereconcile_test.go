package server

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/shadow"
)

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
