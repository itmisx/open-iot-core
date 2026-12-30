package server

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/node"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestPlacementObservationsPersistAndDoNotChangeAuthority(t *testing.T) {
	dir := t.TempDir()
	kv, err := store.Open(store.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	s := layoutServer(t, kv, nil)
	s.mf = node.Manifest{NodeID: "a"}
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	before, _ := kv.Get(shardLayoutKey)
	var record shardLayoutsRecord
	_ = json.Unmarshal(before, &record)
	state, err := record.States["session"].PlanMembers(2, map[cluster.NodeID]string{"a": "a:1", "b": "b:1"})
	if err != nil {
		t.Fatal(err)
	}
	failed := []cluster.ReplicaProgress{{Shard: state.Base, Step: "barrier", Error: "replica b unavailable"}}
	if err := s.persistPlacementObservation(context.Background(), "session", state, failed); err != nil {
		t.Fatal(err)
	}
	first, _ := kv.Get(observationKey("session", "a"))
	if err := s.persistPlacementObservation(context.Background(), "session", state, failed); err != nil {
		t.Fatal(err)
	}
	same, _ := kv.Get(observationKey("session", "a"))
	if string(first) != string(same) {
		t.Fatal("重复报告被改写")
	}
	authority, _ := kv.Get(shardLayoutKey)
	if s.preserveShardKey(observationKey("session", "a")) {
		t.Fatal("元数据快照错误排除诊断记录")
	}
	if string(authority) != string(before) {
		t.Fatal("诊断写入改变权威布局")
	}
	if err := s.store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
	kv, err = store.Open(store.Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	s = layoutServer(t, kv, nil)
	s.mf = node.Manifest{NodeID: "a"}
	observations, err := s.placementObservations("session", state)
	if err != nil || len(observations) != 1 || observations[0].Progress[0].Error != "replica b unavailable" {
		t.Fatal(observations, err)
	}
	routing, err := state.RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	if found, err := s.placementObservations("session", routing); err != nil || len(found) != 0 {
		t.Fatal("旧阶段观测泄漏", found, err)
	}
	recovered := []cluster.ReplicaProgress{{Shard: state.Base, Step: "settled"}}
	if err := s.persistPlacementObservation(context.Background(), "session", routing, recovered); err != nil {
		t.Fatal(err)
	}
	if err := s.persistPlacementObservation(context.Background(), "session", state, failed); err != nil {
		t.Fatal(err)
	}
	observations, err = s.placementObservations("session", routing)
	if err != nil || len(observations) != 1 || observations[0].Progress[0].Error != "" {
		t.Fatal("旧报告覆盖恢复记录", observations, err)
	}
	if err := kv.Set(observationKey("session", "corrupt"), []byte("{"), true); err != nil {
		t.Fatal(err)
	}
	if _, err := s.placementObservations("session", routing); err == nil {
		t.Fatal("损坏诊断被当作无故障")
	}
	settled, err := routing.SettledRecord()
	if err != nil {
		t.Fatal(err)
	}
	if found, err := s.placementObservations("session", settled); err != nil || len(found) != 0 {
		t.Fatal(found, err)
	}
}

func TestPlacementObservationBoundsAndOrdering(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	raw, _ := kv.Get(shardLayoutKey)
	var record shardLayoutsRecord
	_ = json.Unmarshal(raw, &record)
	state, err := record.States["session"].PlanMembers(2, map[cluster.NodeID]string{"a": "a:1", "b": "b:1"})
	if err != nil {
		t.Fatal(err)
	}
	progress := []cluster.ReplicaProgress{{Shard: state.Base + 1, Step: "start", Error: strings.Repeat("长", 1000)}, {Shard: state.Base, Step: "", Error: "early rejection"}}
	report, err := makePlacementObservation(state, "a", progress, time.Unix(10, 0))
	if err != nil || report.Progress[0].Step != "unknown" || len(report.Progress[1].Error) > 2051 {
		t.Fatal(report, err)
	}
	if !reflect.DeepEqual(progress[0].Error, strings.Repeat("长", 1000)) {
		t.Fatal("修改输入")
	}
	for _, bad := range [][]cluster.ReplicaProgress{nil, {{Shard: state.Base - 1, Step: "start"}}, {{Shard: state.Base, Step: strings.Repeat("x", 65)}}} {
		if _, err := makePlacementObservation(state, "a", bad, time.Now()); err == nil {
			t.Fatal("接受非法观测", bad)
		}
	}
}
