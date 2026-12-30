package cluster

import (
	"maps"
	"reflect"
	"testing"
)

func TestRendezvousMembershipMovement(t *testing.T) {
	members := map[NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1", "d": "d:1", "e": "e:1"}
	before, err := rendezvousPlacement(16, 64, 3, members)
	if err != nil {
		t.Fatal(err)
	}
	reordered := map[NodeID]string{}
	for _, id := range []NodeID{"e", "d", "c", "b", "a"} {
		reordered[id] = members[id]
	}
	again, err := rendezvousPlacement(16, 64, 3, reordered)
	if err != nil || !reflect.DeepEqual(before, again) {
		t.Fatal("HRW 依赖映射顺序", err)
	}
	members["f"] = "f:1"
	expanded, err := rendezvousPlacement(16, 64, 3, members)
	if err != nil {
		t.Fatal(err)
	}
	moved := 0
	for shard, old := range before {
		next := expanded[shard]
		if len(next) != 3 {
			t.Fatal(next)
		}
		if _, joined := next["f"]; !joined {
			if !maps.Equal(old, next) {
				t.Fatal("新节点未入选却搬迁", shard)
			}
		} else {
			moved++
			retained := 0
			for node := range old {
				if _, ok := next[node]; ok {
					retained++
				}
			}
			if retained != 2 {
				t.Fatal("单节点扩容搬迁了多个副本", shard)
			}
		}
	}
	if moved == 0 || moved == 64 {
		t.Fatalf("测试没有同时覆盖移动和不移动: %d", moved)
	}
	delete(members, "b")
	shrunk, err := rendezvousPlacement(16, 64, 3, members)
	if err != nil {
		t.Fatal(err)
	}
	for shard, old := range expanded {
		next := shrunk[shard]
		if _, had := old["b"]; !had {
			if !maps.Equal(old, next) {
				t.Fatal("未含移除节点的分片发生搬迁")
			}
		} else {
			for node := range old {
				if node != "b" {
					if _, ok := next[node]; !ok {
						t.Fatal("缩容替换了仍有效副本")
					}
				}
			}
		}
	}
	all, err := rendezvousPlacement(16, 2, 0, members)
	if err != nil || !maps.Equal(all[16], members) {
		t.Fatal("RF=all", err)
	}
}

func TestRendezvousRejectsInvalidTargets(t *testing.T) {
	for name, members := range map[string]map[NodeID]string{
		"empty": {}, "empty node": {"": "a"}, "empty address": {"a": ""}, "duplicate address": {"a": "x", "b": "x"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := rendezvousPlacement(16, 8, 0, members); err == nil {
				t.Fatal("接受无效成员")
			}
		})
	}
	for _, params := range [][3]int{{1, 8, 1}, {16, 0, 1}, {16, 65, 1}, {16, 8, -1}, {16, 8, 2}} {
		if _, err := rendezvousPlacement(uint64(params[0]), uint64(params[1]), params[2], map[NodeID]string{"a": "a"}); err == nil {
			t.Fatal(params)
		}
	}
	s := testPlacementState(t)
	planned, err := s.PlanMembers(2, map[NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1"})
	if err != nil {
		t.Fatal(err)
	}
	if planned.Target == nil || s.Target != nil {
		t.Fatal("未生成独立目标")
	}
	for _, members := range planned.Target {
		for node, r := range members {
			if node == "c" && r.ID <= 9 {
				t.Fatal("未分配新身份")
			}
		}
	}
}
