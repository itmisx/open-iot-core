package server

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/session"
)

func TestAutomaticPlacementDrainDuringExpansion(t *testing.T) {
	rigs, peers, leader := newAutomaticPlacementCluster(t)
	read := func() shardLayoutsRecord {
		t.Helper()
		raw, err := leader().s.kv.Get(shardLayoutKey)
		var record shardLayoutsRecord
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &record); err != nil {
			t.Fatal(err)
		}
		return record
	}
	wait := func(label string, predicate func() bool) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for !predicate() {
			if time.Now().After(deadline) {
				t.Fatal(label)
			}
			time.Sleep(40 * time.Millisecond)
		}
	}
	const client = "automatic-inflight-drain"
	if err := leader().s.sessions.Save(context.Background(), &session.State{ClientID: client, Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", `{"mode":"members","expectedPolicyGeneration":0}`); code != 202 {
		t.Fatal(code, string(body))
	}
	if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/members", map[string]any{"id": "d", "addr": peers["d"], "replicaId": 4, "nonVoting": true}); code != 200 {
		t.Fatal(code, string(body))
	}
	var expansion shardLayoutsRecord
	wait("automatic expansion target missing", func() bool {
		expansion = read()
		for _, state := range expansion.States {
			if state.Generation != 2 || state.Target == nil {
				return false
			}
		}
		return true
	})
	// 只重试明确的整记录CAS冲突；超时或503不能当成未提交来重放。
	wait("in-flight drain not accepted", func() bool {
		code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/placement-drains", `{"nodeId":"d","expectedPolicyGeneration":1}`)
		if code == 409 {
			return false
		}
		if code != 202 {
			t.Fatal(code, string(body))
		}
		return true
	})
	drained := read()
	if p := placementPolicy(drained); p.Generation != 2 || !p.Draining["d"] {
		t.Fatal("drain intent missing", p)
	}
	inflight := false
	for name, state := range drained.States {
		if state.Generation != 2 {
			t.Fatal("drain replaced in-flight generation", name, state)
		}
		if state.Target != nil {
			inflight = true
			if !reflect.DeepEqual(state.Target, expansion.States[name].Target) {
				t.Fatal("drain rewrote expansion target", name)
			}
		} else if !reflect.DeepEqual(state.Current, expansion.States[name].Target) {
			t.Fatal("expansion settled to a different target", name)
		}
	}
	if !inflight {
		t.Fatal("test missed in-flight drain window")
	}
	wait("in-flight drain did not converge and retire", func() bool {
		record := read()
		if !record.ExcludedNodes["d"] {
			return false
		}
		for _, state := range record.States {
			if state.Generation != 3 || state.Target != nil {
				return false
			}
			for _, replicas := range state.Current {
				if len(replicas) != 3 || replicas["d"].ID != 0 {
					t.Fatal("drain reduced RF or retained draining identity", replicas)
				}
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		members, err := leader().s.repl.ReadMembers(ctx)
		if err != nil {
			return false
		}
		for _, member := range members {
			if member.ID == "d" {
				return false
			}
		}
		return true
	})
	if rigs["d"].s.Ready() {
		t.Fatal("retired member still ready")
	}
	state, found, err := leader().s.sessions.Load(context.Background(), client)
	if err != nil || !found || state.Epoch != 1 {
		t.Fatal("session lost across expansion and drain", state, found, err)
	}
	if err := leader().s.sessions.Save(context.Background(), &session.State{ClientID: client + "-after", Epoch: 1, ExpiryInterval: 3600}); err != nil {
		t.Fatal(err)
	}
}
