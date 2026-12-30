package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestFenceReplacementPlansAllGroupsWithOneCAS(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	s.cfg.Cluster.Replication.ShadowShards = 2
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	initial, _ := kv.Get(shardLayoutKey)
	before, err := planPlacementRecord(initial, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1", "d": "d:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), initial, before); err != nil {
		t.Fatal(err)
	}
	var old shardLayoutsRecord
	if err := json.Unmarshal(before, &old); err != nil {
		t.Fatal(err)
	}
	generations := map[string]uint64{}
	for name, state := range old.States {
		generations[name] = state.Generation
	}
	fenced, err := planAdmittedNodeFenceRecord(before, "d")
	if err != nil {
		t.Fatal(err)
	}
	after, err := planFenceReplacementRecord(fenced, "d", "e", "e:1", generations)
	if err != nil {
		t.Fatal(err)
	}
	var next shardLayoutsRecord
	if err := json.Unmarshal(after, &next); err != nil {
		t.Fatal(err)
	}
	if next.FencedNodes["d"] != 1 || next.FenceReplacements["d"] != "e" || len(next.States) != 2 {
		t.Fatal(next)
	}
	for name, state := range next.States {
		if state.Generation != old.States[name].Generation+1 || state.Version != 3 || !reflect.DeepEqual(state.Current, old.States[name].Current) {
			t.Fatal("围栏替换未原子规划各组", name, state)
		}
		for shard, replicas := range state.Target {
			if len(replicas) != len(old.States[name].Target[shard]) || replicas["d"].ID != 0 || replicas["e"].ID <= old.States[name].HighWater[shard] || state.Abandoned[shard]["d"] != old.States[name].Target[shard]["d"] {
				t.Fatal("替换丢失身份或降低副本数", state)
			}
		}
	}
	if got, _ := kv.Get(shardLayoutKey); !bytes.Equal(got, before) {
		t.Fatal("纯规划产生了部分写入")
	}
	conflicting, err := planFenceReplacementRecord(fenced, "d", "f", "f:1", generations)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), before, conflicting); !errors.Is(err, errPlacementBusy) {
		t.Fatal("旧请求覆盖已提交的围栏替换", err)
	}
	for name, expected := range map[string]map[string]uint64{
		"missing": nil, "incomplete": {"session": generations["session"]},
		"stale": {"session": generations["session"] + 1, "shadow": generations["shadow"]},
		"extra": {"session": generations["session"], "shadow": generations["shadow"], "unknown": 1},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := planFenceReplacementRecord(fenced, "d", "e", "e:1", expected); !errors.Is(err, errPlacementBusy) {
				t.Fatal(err)
			}
		})
	}
	if _, err := planFenceReplacementRecord(fenced, "d", "a", "a:1", generations); !errors.Is(err, errPlacementBusy) {
		t.Fatal("替换成既有副本降低了副本数", err)
	}
	if _, err := planFenceReplacementRecord(before, "d", "e", "e:1", generations); !errors.Is(err, errPlacementBusy) {
		t.Fatal("没有围栏也替换身份", err)
	}
}

func TestFenceReplacementAPIRejectsMalformedRequests(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	before, _ := r.s.kv.Get(shardLayoutKey)
	for _, tc := range []struct {
		body string
		code int
	}{
		{`{"nodeId":"a","expectedFenceGeneration":0,"replacementNodeId":"a","expectedPlacementGenerations":{"session":1}}`, 400},
		{`{"nodeId":"a","expectedFenceGeneration":0,"replacementNodeId":"b"}`, 400},
		{`{"nodeId":"a","expectedFenceGeneration":0,"expectedPlacementGenerations":{"session":1}}`, 400},
		{`{"nodeId":"a","expectedFenceGeneration":0,"replacementNodeId":"b","expectedPlacementGenerations":{"session":1}}`, 409},
	} {
		if code, body := r.adminReq(t, "POST", "/api/admin/v1/cluster/fences", tc.body); code != tc.code {
			t.Fatal(tc.body, code, string(body))
		}
		if after, _ := r.s.kv.Get(shardLayoutKey); !bytes.Equal(before, after) {
			t.Fatal("拒绝的替换请求改变了意图")
		}
	}
}
