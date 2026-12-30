package cluster

import (
	"encoding/json"
	"reflect"
	"testing"
)

func testPlacementState(t *testing.T) PlacementState {
	t.Helper()
	s, err := InitialPlacementState(ShardLayout{Version: 1, Generation: 1, Base: 16, Count: 2, RF: 0,
		Replicas: map[NodeID]uint64{"a": 1, "b": 9}, Peers: map[NodeID]string{"a": "a:1", "b": "b:1"}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPlacementStateRemoveRejoinAfterRestart(t *testing.T) {
	s := testPlacementState(t)
	desired := map[uint64]map[NodeID]string{16: {"a": "a:1"}, 17: {"a": "a:1"}}
	shrinking, err := s.plan(desired)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shrinking.plan(desired); err == nil {
		t.Fatal("并发迁移未被拒绝")
	}
	plans, err := shrinking.migrations()
	if err != nil || len(plans) != 2 {
		t.Fatalf("plans=%v err=%v", plans, err)
	}
	for _, p := range plans {
		if p.To[1] != "a:1" || len(p.To) != 1 || p.From[9] != "b:1" {
			t.Fatal(p)
		}
	}
	shrunk, err := shrinking.settled()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(shrunk)
	if err != nil {
		t.Fatal(err)
	}
	var restarted PlacementState
	if err := json.Unmarshal(raw, &restarted); err != nil {
		t.Fatal(err)
	}
	for _, members := range desired {
		members["b"] = "b:1"
	}
	expanding, err := restarted.plan(desired)
	if err != nil {
		t.Fatal(err)
	}
	for shard, members := range expanding.Target {
		if members["b"].ID <= 9 || members["a"].ID != 1 {
			t.Fatalf("复用旧身份或修改保留身份: %v", members)
		}
		if expanding.HighWater[shard] != members["b"].ID {
			t.Fatal("分配上界未同步")
		}
	}
	if len(s.Current[16]) != 2 || s.Target != nil || s.Generation != 1 {
		t.Fatal("修改了源快照")
	}
	if expanding.Generation != 3 {
		t.Fatal(expanding.Generation)
	}
	final, err := expanding.settled()
	if err != nil {
		t.Fatal(err)
	}
	final.Current[16]["b"] = PlacementReplica{99, "other"}
	if expanding.Target[16]["b"].ID == 99 {
		t.Fatal("完成快照共享可变映射")
	}
}

func TestPlacementStateDeterministicAndFailures(t *testing.T) {
	s := testPlacementState(t)
	left := map[uint64]map[NodeID]string{16: {"d": "d:1", "c": "c:1", "a": "a:1"}, 17: {"c": "c:1", "d": "d:1", "a": "a:1"}}
	right := map[uint64]map[NodeID]string{17: {"a": "a:1", "d": "d:1", "c": "c:1"}, 16: {"a": "a:1", "c": "c:1", "d": "d:1"}}
	a, err := s.plan(left)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.plan(right)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatal("分配依赖映射遍历顺序")
	}
	for _, members := range a.Target {
		if members["c"].ID != 10 || members["d"].ID != 11 {
			t.Fatal(members)
		}
	}
	for name, desired := range map[string]map[uint64]map[NodeID]string{
		"missing":           {16: {"a": "a:1"}},
		"wrong shard":       {16: {"a": "a:1"}, 18: {"a": "a:1"}},
		"empty":             {16: {}, 17: {"a": "a:1"}},
		"address change":    {16: {"a": "a:2"}, 17: {"a": "a:1"}},
		"address collision": {16: {"a": "a:1", "c": "a:1"}, 17: {"a": "a:1"}},
		"empty node":        {16: {"": "c:1"}, 17: {"a": "a:1"}},
		"unchanged":         {16: {"a": "a:1", "b": "b:1"}, 17: {"a": "a:1", "b": "b:1"}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := s.plan(desired); err == nil {
				t.Fatal("应拒绝无效目标")
			}
		})
	}
	s.HighWater[16] = ^uint64(0)
	if _, err := s.plan(left); err == nil {
		t.Fatal("副本身份溢出")
	}
	s = testPlacementState(t)
	s.Generation = ^uint64(0)
	if _, err := s.plan(left); err == nil {
		t.Fatal("代数溢出")
	}
}

func TestPlacementStateRejectCorruptRecord(t *testing.T) {
	for name, corrupt := range map[string]func(*PlacementState){
		"version":           func(s *PlacementState) { s.Version = 4 },
		"count":             func(s *PlacementState) { s.Count = 65 },
		"watermark":         func(s *PlacementState) { s.HighWater[16] = 1 },
		"missing":           func(s *PlacementState) { delete(s.Current, 16) },
		"empty":             func(s *PlacementState) { s.Current[16] = nil },
		"duplicate ID":      func(s *PlacementState) { s.Current[16]["b"] = PlacementReplica{1, "b:1"} },
		"duplicate address": func(s *PlacementState) { s.Current[16]["b"] = PlacementReplica{9, "a:1"} },
		"changed identity": func(s *PlacementState) {
			s.Target = clonePlacement(s.Current)
			s.Target[16]["a"] = PlacementReplica{2, "a:1"}
		},
		"partial target": func(s *PlacementState) { s.Target = map[uint64]map[NodeID]PlacementReplica{} },
	} {
		t.Run(name, func(t *testing.T) {
			s := testPlacementState(t)
			corrupt(&s)
			if err := s.Validate(); err == nil {
				t.Fatal("接受损坏布局")
			}
		})
	}
}
