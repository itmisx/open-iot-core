package server

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
)

func TestNodeFenceAPIValidationAndRoles(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	const path = "/api/admin/v1/cluster/fences"
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body string
		code int
	}{
		{`{}`, 400}, {`{"nodeId":"a"}`, 400}, {`{"nodeId":"a","expectedFenceGeneration":0,"force":true}`, 400},
		{`{"nodeId":"unknown","expectedFenceGeneration":0}`, 409},
		{`{"nodeId":"a","expectedFenceGeneration":1}`, 409},
		{`{"nodeId":"a","expectedFenceGeneration":0}`, 503}, // No surviving participant.
	} {
		if code, body := r.adminReq(t, "POST", path, tc.body); code != tc.code {
			t.Fatalf("%s: %d %s", tc.body, code, body)
		}
		after, err := r.s.kv.Get(shardLayoutKey)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatal("rejected request changed fence authority", err)
		}
	}
	if code, body := r.adminReqToken(t, "POST", path, `{"nodeId":"a","expectedFenceGeneration":0}`, "bad"); code != 401 {
		t.Fatal(code, string(body))
	}
	for _, role := range []string{roleReader, roleOperator} {
		code, body := r.adminReq(t, "PUT", "/api/admin/v1/users/fence-"+role, map[string]string{"role": role})
		var credential struct {
			Token string `json:"token"`
		}
		if code != 200 || json.Unmarshal(body, &credential) != nil || credential.Token == "" {
			t.Fatal(code, string(body))
		}
		if code, body := r.adminReqToken(t, "POST", path, `{"nodeId":"a","expectedFenceGeneration":0}`, credential.Token); code != 403 {
			t.Fatal("non-admin fenced node", code, string(body))
		}
		if code, body := r.adminReqToken(t, "GET", path, nil, credential.Token); code != 200 {
			t.Fatal("read role denied status", code, string(body))
		}
	}
	if code, body := r.adminReqToken(t, "GET", path, nil, "bad"); code != 401 {
		t.Fatal(code, string(body))
	}
}

func TestNodeFenceAPIDoesNotSkipUnavailableHealthyMember(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	if err := r.s.AddClusterNonVotingMember("source", freeAddr(t), 2); err != nil {
		t.Fatal(err)
	}
	if err := r.s.AddClusterNonVotingMember("healthy", freeAddr(t), 3); err != nil {
		t.Fatal(err)
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	const path = "/api/admin/v1/cluster/fences"
	if code, body := r.adminReq(t, "POST", path, `{"nodeId":"source","expectedFenceGeneration":0}`); code != 503 {
		t.Fatal(code, string(body))
	}
	after, err := r.s.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("missing healthy response committed fence", err)
	}
	// Test-only removal of a no-data witness makes the survivor domain complete.
	if err := r.s.repl.RemoveMember("healthy"); err != nil {
		t.Fatal(err)
	}
	// Evacuated nodes may go offline before the ordinary quiesce RPC completes.
	if err := r.s.excludePlacementNode(context.Background(), "source"); err != nil {
		t.Fatal(err)
	}
	if code, body := r.adminReq(t, "POST", path, `{"nodeId":"source","expectedFenceGeneration":0}`); code != 202 {
		t.Fatal("admitted control-only source cannot be fenced", code, string(body))
	}
	if code, body := r.adminReq(t, "POST", path, `{"nodeId":"source","expectedFenceGeneration":0}`); code != 200 {
		t.Fatal("retry not idempotent", code, string(body))
	}
}

func TestNodeFenceAPIRejectsInFlightPlacement(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	addr := freeAddr(t)
	if err := r.s.AddClusterNonVotingMember("b", addr, 2); err != nil {
		t.Fatal(err)
	}
	// 本用例只验证在途围栏冲突。离线b不能通过真实全组协商，故显式
	// 构造已提交在途fixture；不把该写入当作API授权成功的证据。
	raw, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	next, err := planPlacementRecord(raw, map[cluster.NodeID]string{"a": r.cfg.Cluster.Replication.Addr, "b": addr})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), raw, next); err != nil {
		t.Fatal(err)
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := r.adminReq(t, "POST", "/api/admin/v1/cluster/fences", `{"nodeId":"b","expectedFenceGeneration":0}`); code != 409 {
		t.Fatal(code, string(body))
	}
	after, err := r.s.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("in-flight layout overwritten", err)
	}
}
