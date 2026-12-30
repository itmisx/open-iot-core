package server

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestNodeFencePreservesReplicasAndConflictsWithStalePlacement(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	before, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planNodeFenceRecord(before, "a")
	if err != nil {
		t.Fatal(err)
	}
	var old, next shardLayoutsRecord
	_ = json.Unmarshal(before, &old)
	_ = json.Unmarshal(after, &next)
	if next.Version != 3 || next.FencedNodes["a"] != 1 || !reflect.DeepEqual(old.States, next.States) || len(next.ExcludedNodes) != 0 {
		t.Fatal(next)
	}
	if _, err := decodeShardLayouts(after); err != nil {
		t.Fatal(err)
	}
	if _, err := planNodeFenceRecord(after, "a"); !errors.Is(err, cluster.ErrPlacementUnchanged) {
		t.Fatal(err)
	}
	if _, err := planNodeFenceRecord(after, "unknown"); !errors.Is(err, cluster.ErrNotMember) {
		t.Fatal(err)
	}
	twice, err := planNodeFenceRecord(after, "b")
	if err != nil {
		t.Fatal(err)
	}
	_ = json.Unmarshal(twice, &next)
	if next.FencedNodes["a"] != 1 || next.FencedNodes["b"] != 2 {
		t.Fatal(next)
	}
	if _, err := planPlacementRecord(after, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1"}); err == nil {
		t.Fatal("围栏节点被重新放置")
	}
	stale, err := planPlacementRecord(before, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1", "d": "d:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, stale); !errors.Is(err, errPlacementBusy) {
		t.Fatal("旧目标覆盖围栏", err)
	}
	for _, edit := range []func(*shardLayoutsRecord){
		func(r *shardLayoutsRecord) { r.Version = 2 },
		func(r *shardLayoutsRecord) { r.FencedNodes["b"] = 1 },
		func(r *shardLayoutsRecord) { delete(r.FencedNodes, "a") },
		func(r *shardLayoutsRecord) { r.FencedNodes["b"] = 3 },
	} {
		var r shardLayoutsRecord
		_ = json.Unmarshal(twice, &r)
		edit(&r)
		raw, _ := json.Marshal(r)
		if _, err := decodeShardLayouts(raw); err == nil {
			t.Fatal("无效围栏记录被接受", string(raw))
		}
	}
}

func TestNodeFenceRevokesQuorumRenewalAndSurvivesRestart(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	if !r.s.deviceServiceAllowed() {
		t.Fatal("初始许可未取得")
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planNodeFenceRecord(before, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err = r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	_ = r.s.renewServicePermission(5 * time.Second)
	if r.s.deviceServiceAllowed() {
		t.Fatal("持久围栏仍可续约")
	}
	if err = r.s.repl.Barrier(5 * time.Second); err != nil {
		t.Fatal("误停复制通道", err)
	}
	if code, raw := r.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil); code != 200 {
		t.Fatal(code, string(raw))
	}
	r.stop()
	r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.done = make(chan error, 1)
	go func() { r.done <- r.s.Run(ctx) }()
	deadline := time.Now().Add(15 * time.Second)
	for len(r.s.MQTTAddrs()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("围栏节点未保留运行控制面", r.s.ready.NotReady())
		}
		time.Sleep(25 * time.Millisecond)
	}
	if r.s.deviceServiceAllowed() {
		t.Fatal("原盘重启复活了围栏节点")
	}
	if err = r.s.repl.Barrier(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	_ = r.s.renewServicePermission(5 * time.Second)
	if r.s.deviceServiceAllowed() {
		t.Fatal("重启后多数派确认覆盖了围栏")
	}
}
