package cluster

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

func replanFixture(t *testing.T) PlacementState {
	t.Helper()
	s, err := testPlacementState(t).plan(map[uint64]map[NodeID]string{
		16: {"a": "a:1", "c": "c:1", "d": "d:1"},
		17: {"a": "a:1", "c": "c:1", "d": "d:1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func replanDesired(replacement NodeID) map[uint64]map[NodeID]string {
	return map[uint64]map[NodeID]string{
		16: {"a": "a:1", "c": "c:1", replacement: string(replacement) + ":1"},
		17: {"a": "a:1", "c": "c:1", replacement: string(replacement) + ":1"},
	}
}

func TestPlacementReplanRetainsIdentitiesAcrossRepeatedFailure(t *testing.T) {
	s := replanFixture(t)
	before, _ := json.Marshal(s)
	next, err := s.replan(replanDesired("e"))
	if err != nil {
		t.Fatal(err)
	}
	if next.Version != 3 || next.Generation != s.Generation+1 || next.RoutingTarget || !reflect.DeepEqual(next.Current, s.Current) {
		t.Fatal("交接前重规划改变了有效布局", next)
	}
	for shard := next.Base; shard < next.Base+next.Count; shard++ {
		if next.Target[shard]["c"] != s.Target[shard]["c"] || next.Target[shard]["e"].ID != 12 || next.HighWater[shard] != 12 || next.Abandoned[shard]["d"] != s.Target[shard]["d"] {
			t.Fatal("重规划未保留身份或未记录废弃副本", next)
		}
	}
	raw, err := json.Marshal(next)
	if err != nil {
		t.Fatal(err)
	}
	var recovered PlacementState
	if err := json.Unmarshal(raw, &recovered); err != nil {
		t.Fatal(err)
	}
	second, err := recovered.replan(replanDesired("f"))
	if err != nil {
		t.Fatal(err)
	}
	for shard := second.Base; shard < second.Base+second.Count; shard++ {
		if second.HighWater[shard] != 13 || second.Target[shard]["f"].ID != 13 || len(second.Abandoned[shard]) != 2 || second.Abandoned[shard]["e"].ID != 12 {
			t.Fatal("恢复重规划复用了身份或丢弃了旧废弃集合", second)
		}
	}
	plans, err := second.migrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range plans {
		if len(p.Abandoned) != 2 || p.Abandoned[11] != "d:1" || p.Abandoned[12] != "e:1" || p.From[11] != "" || p.To[11] != "" {
			t.Fatal("废弃目标被混入有效布局", p)
		}
	}
	after, _ := json.Marshal(s)
	if string(before) != string(after) {
		t.Fatal("重规划修改了源记录")
	}
	second.Abandoned[16]["d"] = PlacementReplica{99, "changed"}
	if next.Abandoned[16]["d"].ID != 11 || recovered.Abandoned[16]["d"].ID != 11 {
		t.Fatal("重规划共享可变废弃集合")
	}
}

func TestPlacementReplanAfterHandoffUsesServingTarget(t *testing.T) {
	s, err := replanFixture(t).RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	next, err := s.replan(replanDesired("e"))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(next.Current, s.Target) || next.RoutingTarget {
		t.Fatal("交接后退回了旧 Current", next)
	}
	for shard := next.Base; shard < next.Base+next.Count; shard++ {
		if next.Abandoned[shard]["b"] != s.Current[shard]["b"] || len(next.Abandoned[shard]) != 1 {
			t.Fatal("交接后丢失旧布局遗留身份", next)
		}
		if next.Current[shard]["d"].ID != 11 || next.Target[shard]["e"].ID != 12 {
			t.Fatal("交接后的服务身份或新分配错误", next)
		}
	}
	routed, err := next.RouteTargetRecord()
	if err != nil || routed.Version != 3 || !routed.RoutingTarget {
		t.Fatal(routed, err)
	}
	settled, err := routed.SettledRecord()
	if err != nil || settled.Abandoned != nil || settled.Version != 3 || settled.HighWater[16] != 12 {
		t.Fatal("完成时回退了版本/身份或未清理意图", settled, err)
	}
	future, err := settled.plan(replanDesired("f"))
	if err != nil || future.Version != 3 || future.Target[16]["f"].ID != 13 {
		t.Fatal("后续普通迁移回退了身份或协议", future, err)
	}
}

func TestPlacementReplanRejectsUnsafeOrInvalidTargets(t *testing.T) {
	for name, mutate := range map[string]func(*PlacementState, map[uint64]map[NodeID]string){
		"无在途目标":     func(s *PlacementState, _ map[uint64]map[NodeID]string) { s.Target = nil },
		"代数耗尽":      func(s *PlacementState, _ map[uint64]map[NodeID]string) { s.Generation = ^uint64(0) },
		"身份耗尽":      func(s *PlacementState, _ map[uint64]map[NodeID]string) { s.HighWater[16] = ^uint64(0) },
		"缺少分片":      func(_ *PlacementState, d map[uint64]map[NodeID]string) { delete(d, 16) },
		"错误分片":      func(_ *PlacementState, d map[uint64]map[NodeID]string) { d[18] = d[16]; delete(d, 16) },
		"空分片":       func(_ *PlacementState, d map[uint64]map[NodeID]string) { d[16] = nil },
		"空节点":       func(_ *PlacementState, d map[uint64]map[NodeID]string) { d[16][""] = "z:1" },
		"改绑目标地址":    func(_ *PlacementState, d map[uint64]map[NodeID]string) { d[16]["c"] = "changed" },
		"地址冲突":      func(_ *PlacementState, d map[uint64]map[NodeID]string) { d[16]["e"] = "d:1" },
		"立即复用待退役主机": func(s *PlacementState, d map[uint64]map[NodeID]string) { s.RoutingTarget = true; d[16]["b"] = "b:1" },
	} {
		t.Run(name, func(t *testing.T) {
			s, desired := replanFixture(t), replanDesired("e")
			mutate(&s, desired)
			before, _ := json.Marshal(s)
			if _, err := s.replan(desired); err == nil {
				t.Fatal("接受不安全重规划")
			}
			after, _ := json.Marshal(s)
			if string(before) != string(after) {
				t.Fatal("拒绝后修改源记录")
			}
		})
	}
	s := replanFixture(t)
	if _, err := s.replan(replanDesired("d")); !errors.Is(err, ErrPlacementUnchanged) {
		t.Fatal("相同目标应为无变化", err)
	}
}

func TestPlacementStateValidatesAbandonedRecords(t *testing.T) {
	for name, mutate := range map[string]func(*PlacementState){
		"旧版本":   func(s *PlacementState) { s.Version = 2 },
		"稳定布局":  func(s *PlacementState) { s.Target = nil },
		"越界分片":  func(s *PlacementState) { s.Abandoned[18] = s.Abandoned[16] },
		"空集合":   func(s *PlacementState) { s.Abandoned[16] = nil },
		"重复ID":  func(s *PlacementState) { s.Abandoned[16]["d"] = PlacementReplica{1, "d:1"} },
		"复用主机":  func(s *PlacementState) { s.Abandoned[16]["a"] = PlacementReplica{11, "other"} },
		"重复地址":  func(s *PlacementState) { s.Abandoned[16]["d"] = PlacementReplica{11, "a:1"} },
		"超出高水位": func(s *PlacementState) { s.Abandoned[16]["d"] = PlacementReplica{13, "d:1"} },
	} {
		t.Run(name, func(t *testing.T) {
			s, err := replanFixture(t).replan(replanDesired("e"))
			if err != nil {
				t.Fatal(err)
			}
			mutate(&s)
			if err := s.Validate(); err == nil {
				t.Fatal("接受损坏废弃副本记录")
			}
		})
	}
}
