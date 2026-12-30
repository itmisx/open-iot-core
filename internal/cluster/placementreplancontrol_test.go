package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

func TestReplannedPlacementRequiresCapabilityAndAllParticipants(t *testing.T) {
	state, err := replanFixture(t).replan(replanDesired("e"))
	if err != nil {
		t.Fatal(err)
	}
	digest, _ := placementDigest(state)
	query := func(_ context.Context, node NodeID) (PlacementCapabilityReport, error) {
		return PlacementCapabilityReport{node, state.Generation, digest, placementCapabilities()}, nil
	}
	if _, err := negotiatePlacementReports(context.Background(), state, query); err == nil {
		t.Fatal("旧能力通过重规划协商")
	}
	var visited []NodeID
	agreement, err := negotiatePlacementReports(context.Background(), state, func(ctx context.Context, node NodeID) (PlacementCapabilityReport, error) {
		visited = append(visited, node)
		report, err := query(ctx, node)
		report.Supported = append(report.Supported, PlacementReplanCapability)
		return report, err
	})
	if err != nil || agreement.ValidateFor(state) != nil || !reflect.DeepEqual(visited, []NodeID{"a", "b", "c", "d", "e"}) {
		t.Fatal("废弃节点未参与能力确认", visited, agreement, err)
	}
	delete(agreement.Members, "d")
	if err := agreement.ValidateFor(state); err == nil {
		t.Fatal("遗漏废弃节点仍接受普通协商")
	}
}

func TestReplannedLayoutGuardNeverDowngrades(t *testing.T) {
	dir := t.TempDir()
	layout := &ShardLayout{Count: 2, RF: 0, Replicas: map[NodeID]uint64{"a": 1, "b": 9}}
	group := &ShardGroup{transport: &TLSGroup{dir: dir}, replicaOptions: &ShardOptions{Layout: layout}}
	state, err := replanFixture(t).replan(replanDesired("e"))
	if err != nil {
		t.Fatal(err)
	}
	if err := group.preparePlacementLayout(state); err != nil {
		t.Fatal(err)
	}
	if err := group.prepareDynamicLayout(); err != nil {
		t.Fatal(err)
	}
	want := makeSessionLayout(layout.Count, layout.RF, layout.Replicas)
	if err := ensureSessionLayout(dir, want, true); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, sessionLayoutName))
	if err != nil {
		t.Fatal(err)
	}
	var got sessionLayoutRecord
	if err := json.Unmarshal(raw, &got); err != nil || got.Version != 3 {
		t.Fatal("旧阶段准备/恢复降级了守卫", got, err)
	}
}

func TestReplannedCurrentRoutingCannotUndoTargetHandoff(t *testing.T) {
	old, err := replanFixture(t).RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	next, err := old.replan(replanDesired("e"))
	if err != nil {
		t.Fatal(err)
	}
	group := &ShardGroup{transport: &TLSGroup{id: "access"}, base: next.Base, count: next.Count}
	prior, err := routingSnapshotForState(old, "access", false)
	if err != nil {
		t.Fatal(err)
	}
	group.routing.Store(prior)
	if err := group.installReplannedCurrentRouting(context.Background(), next); err != nil {
		t.Fatal(err)
	}
	baseline := group.routing.Load()
	if baseline.generation != next.Generation || baseline.targetRouting || baseline.node(16, 11) != "d" || baseline.node(16, 9) != "" || baseline.node(16, 12) != "" {
		t.Fatal("使用了旧 Current、废弃副本或尚未追平的新目标", baseline)
	}
	if err := group.installReplannedCurrentRouting(context.Background(), next); err != nil || group.routing.Load() != baseline {
		t.Fatal("同代重复发布清空缓存", err)
	}
	routed, err := next.RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	if err := group.installTargetRouting(context.Background(), routed); err != nil {
		t.Fatal(err)
	}
	target := group.routing.Load()
	if err := group.installReplannedCurrentRouting(context.Background(), next); err == nil || group.routing.Load() != target {
		t.Fatal("迟到的基准发布覆盖了已交接目标", err)
	}
}

func TestReplannedLayoutGuardConcurrentVersions(t *testing.T) {
	for round := 0; round < 32; round++ {
		dir := t.TempDir()
		layout := &ShardLayout{Count: 1, RF: 1, Replicas: map[NodeID]uint64{"a": 1}}
		group := &ShardGroup{transport: &TLSGroup{dir: dir}, replicaOptions: &ShardOptions{Layout: layout}}
		start := make(chan struct{})
		results := make(chan error, 8)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			minimum := 2 + i%2
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				results <- group.prepareLayoutVersion(minimum)
			}()
		}
		close(start)
		wg.Wait()
		close(results)
		for err := range results {
			if err != nil {
				t.Fatal(err)
			}
		}
		raw, err := os.ReadFile(filepath.Join(dir, sessionLayoutName))
		if err != nil {
			t.Fatal(err)
		}
		var got sessionLayoutRecord
		if err := json.Unmarshal(raw, &got); err != nil || got.Version != 3 {
			t.Fatalf("并发准备降级守卫: round=%d record=%+v err=%v", round, got, err)
		}
	}
}

func TestReplannedLayoutGuardRejectsClosedGroup(t *testing.T) {
	dir := t.TempDir()
	group := &ShardGroup{transport: &TLSGroup{dir: dir}, replicaOptions: &ShardOptions{Layout: &ShardLayout{Count: 1, RF: 1, Replicas: map[NodeID]uint64{"a": 1}}}, lifecycleClosed: true}
	if err := group.prepareLayoutVersion(3); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed group prepared guard: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, sessionLayoutName)); !os.IsNotExist(err) {
		t.Fatalf("closed group changed guard: %v", err)
	}
}
