package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/itmisx/open-iot-core/internal/config"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestPlacementAgreementCASAndTargetInvalidation(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	before, _ := kv.Get(shardLayoutKey)
	var record shardLayoutsRecord
	_ = json.Unmarshal(before, &record)
	state := record.States["session"]
	encoded, _ := json.Marshal(state)
	sum := sha256.Sum256(encoded)
	digest := hex.EncodeToString(sum[:])
	common := []string{"placement-identity-v2", "placement-routing-v2"}
	agreement := cluster.PlacementAgreement{Generation: state.Generation, Digest: digest, Common: common, Members: map[cluster.NodeID]cluster.PlacementCapabilityReport{}}
	for _, members := range state.Current {
		for id := range members {
			agreement.Members[id] = cluster.PlacementCapabilityReport{Node: id, Generation: state.Generation, Digest: digest, Supported: common}
		}
	}
	after, err := planPlacementAgreement(before, "session", agreement)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	// 模拟另一协调者仍持有未协商的布局；不得覆盖已复制证据。
	stale, err := planPlacementRecord(before, map[cluster.NodeID]string{"a": "a:1", "b": "b:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, stale); err == nil {
		t.Fatal("过期协调者覆盖能力记录")
	}
	next, err := planPlacementRecord(after, map[cluster.NodeID]string{"a": "a:1", "b": "b:1"})
	if err != nil {
		t.Fatal(err)
	}
	var planned shardLayoutsRecord
	_ = json.Unmarshal(next, &planned)
	if len(planned.Agreements) != 0 {
		t.Fatal("新目标继承了旧协商证据")
	}
	if _, err := planPlacementAgreement(next, "session", agreement); err == nil {
		t.Fatal("旧证据绑定到新目标")
	}
	if _, err := decodeShardLayouts(after); err != nil {
		t.Fatal(err)
	}
}

func TestPlacementAgreementPersistsAcrossServerRestart(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) {
		clusterConfig(t, c, "n1")
		c.Cluster.Replication.SessionShards = 1
	})
	r.start()
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(before, &record); err != nil {
		t.Fatal(err)
	}
	if err := r.s.authorizePlacement(context.Background(), "session", record.States["session"]); err == nil {
		t.Fatal("未协商即允许迁移")
	}
	agreement, err := r.s.shards.NegotiatePlacementCapabilities(context.Background(), record.States["session"])
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(agreement.Common, serviceLeaseCapability) || !slices.Contains(agreement.Common, serviceFenceCapability) || !slices.Contains(agreement.Common, shadowSourceFenceCapability) || !slices.Contains(agreement.Common, sessionSourceFenceCapability) {
		t.Fatal("真实服务协商未声明许可/围栏", agreement)
	}
	after, err := planPlacementAgreement(before, "session", agreement)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	if err := r.s.authorizePlacement(context.Background(), "session", record.States["session"]); err != nil {
		t.Fatal(err)
	}
	// 仅包含数据报告但没有当前控制面集合的旧证据，不能授权新服务执行迁移。
	legacy := agreement
	legacy.Participants = nil
	legacyRaw, err := planPlacementAgreement(after, "session", legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), after, legacyRaw); err != nil {
		t.Fatal(err)
	}
	if err := r.s.authorizePlacement(context.Background(), "session", record.States["session"]); err == nil {
		t.Fatal("旧证据绕过控制面参与者校验")
	}
	if err := r.s.commitPlacementIntent(context.Background(), legacyRaw, after); err != nil {
		t.Fatal(err)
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
			t.Fatal("重启超时", r.s.ready.NotReady())
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err := r.s.repl.Barrier(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	status, err := r.s.placementStatus()
	if err != nil || status["session"].Agreement == nil || !reflect.DeepEqual(*status["session"].Agreement, agreement) {
		t.Fatal(status, err)
	}
	if err := r.s.authorizePlacement(context.Background(), "session", record.States["session"]); err != nil {
		t.Fatal(err)
	}
	fresh, err := r.s.shards.NegotiatePlacementCapabilities(context.Background(), record.States["session"])
	if err != nil || !reflect.DeepEqual(fresh, agreement) {
		t.Fatal(fresh, err)
	}
}
