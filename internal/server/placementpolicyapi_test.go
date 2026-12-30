package server

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestPlacementPolicyAPIAndPermissions(t *testing.T) {
	rigs, _, leader := newAutomaticPlacementCluster(t)
	r := leader()
	path := "/api/admin/v1/cluster/placement-policy"
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{}`, `{"mode":"members"}`, `{"mode":"auto","expectedPolicyGeneration":0}`, `{"mode":"members","expectedPolicyGeneration":0,"address":"x"}`} {
		if code, raw := r.adminReq(t, "PUT", path, body); code != 400 {
			t.Fatal(code, string(raw))
		}
	}
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"members","expectedPolicyGeneration":2}`); code != 409 {
		t.Fatal(code, string(raw))
	}
	after, _ := r.s.kv.Get(shardLayoutKey)
	if !bytes.Equal(before, after) {
		t.Fatal("invalid request changed policy")
	}
	for _, role := range []string{roleReader, roleOperator} {
		code, raw := r.adminReq(t, "PUT", "/api/admin/v1/users/policy-"+role, map[string]string{"role": role})
		var user struct {
			Token string `json:"token"`
		}
		if code != 200 || json.Unmarshal(raw, &user) != nil || user.Token == "" {
			t.Fatal(code, string(raw))
		}
		if code, raw := r.adminReqToken(t, "GET", path, nil, user.Token); code != 200 {
			t.Fatal(code, string(raw))
		}
		want := 403
		if role == roleOperator {
			want = 202
		}
		if code, raw := r.adminReqToken(t, "PUT", path, `{"mode":"members","expectedPolicyGeneration":0}`, user.Token); code != want {
			t.Fatal(role, code, string(raw))
		}
		if role == roleReader {
			if code, raw := r.adminReqToken(t, "POST", "/api/admin/v1/cluster/placement-drains", `{"nodeId":"a","expectedPolicyGeneration":1}`, user.Token); code != 403 {
				t.Fatal(code, string(raw))
			}
		}
	}
	raw, _ := r.s.kv.Get(shardLayoutKey)
	record := policyRecord(t, raw)
	if record.Version != 4 || record.PlacementPolicy.Mode != placementModeMembers || record.PlacementPolicy.Generation != 1 {
		t.Fatal(record)
	}
	for name, state := range record.States {
		agreement, ok := record.Agreements[name]
		if !ok {
			t.Fatal("policy committed without persisted group agreement", name)
		}
		if err := agreement.ValidateFor(state); err != nil {
			t.Fatal(name, err)
		}
	}
	for _, id := range []string{"a", "b", "c"} {
		for _, name := range []string{"session-layout.json", "shadow-layout.json"} {
			raw, err := os.ReadFile(filepath.Join(rigs[id].s.replDir, name))
			var guard struct{ Version int }
			if err != nil || json.Unmarshal(raw, &guard) != nil || guard.Version < 2 {
				t.Fatal("policy committed before downgrade guard", id, name, err)
			}
		}
	}
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"members","expectedPolicyGeneration":1}`); code != 200 {
		t.Fatal(code, string(raw))
	}
	if code, raw := r.adminReq(t, "PUT", "/api/admin/v1/cluster/placement", `{"nodes":["a","b","c"]}`); code != 409 {
		t.Fatal("manual target accepted in automatic mode", code, string(raw))
	}
	if code, raw := r.adminReq(t, "POST", "/api/admin/v1/cluster/placement-drains", `{"nodeId":"a","expectedPolicyGeneration":1}`); code != 409 {
		t.Fatal("RF-reducing drain accepted", code, string(raw))
	}
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"manual","expectedPolicyGeneration":1}`); code != 202 {
		t.Fatal(code, string(raw))
	}
	raw, _ = r.s.kv.Get(shardLayoutKey)
	record = policyRecord(t, raw)
	if record.Version != 4 || record.PlacementPolicy.Generation != 2 || record.PlacementPolicy.Mode != placementModeManual {
		t.Fatal("policy downgraded", record)
	}
	// 首次相同目标仍需把v4升级到v6并保存接入资格。
	if code, raw := r.adminReq(t, "PUT", "/api/admin/v1/cluster/placement", `{"nodes":["a","b","c"]}`); code != 202 {
		t.Fatal(code, string(raw))
	}
	if code, raw := r.adminReq(t, "PUT", "/api/admin/v1/cluster/placement", `{"nodes":["a","b","c"]}`); code != 200 {
		t.Fatal("已授权目标不幂等", code, string(raw))
	}
	// A new admitted but unreachable healthy member cannot be omitted from the
	// policy protocol negotiation, even though it owns no data yet.
	if err := r.s.AddClusterNonVotingMember("e", "127.0.0.1:1", 5); err != nil {
		t.Fatal(err)
	}
	before, _ = r.s.kv.Get(shardLayoutKey)
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"members","expectedPolicyGeneration":2}`); code != 503 {
		t.Fatal("unavailable participant skipped", code, string(raw))
	}
	after, _ = r.s.kv.Get(shardLayoutKey)
	if !bytes.Equal(before, after) {
		t.Fatal("failed capability check committed policy")
	}
}
