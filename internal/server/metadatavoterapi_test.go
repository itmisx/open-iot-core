package server

import (
	"encoding/json"
	"testing"

	"github.com/itmisx/open-iot-core/internal/config"
)

func TestMetadataVoterPolicyAPIValidationAndRoles(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.MetadataVoterLimit = 3 })
	r.start()
	path := "/api/admin/v1/cluster/metadata-voter-policy"
	for _, body := range []string{`{}`, `{"mode":"fill"}`, `{"mode":"bad","expectedPolicyGeneration":0}`, `{"mode":"fill","expectedPolicyGeneration":0,"unknown":true}`} {
		if code, raw := r.adminReq(t, "PUT", path, body); code != 400 {
			t.Fatal(code, string(raw))
		}
	}
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"fill","expectedPolicyGeneration":2}`); code != 409 {
		t.Fatal(code, string(raw))
	}
	for _, role := range []string{roleReader, roleOperator} {
		code, raw := r.adminReq(t, "PUT", "/api/admin/v1/users/voter-"+role, map[string]string{"role": role})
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
		if code, raw := r.adminReqToken(t, "PUT", path, `{"mode":"fill","expectedPolicyGeneration":0}`, user.Token); code != want {
			t.Fatal(role, code, string(raw))
		}
	}
	if code, raw := r.adminReq(t, "PUT", path, `{"mode":"fill","expectedPolicyGeneration":1}`); code != 200 {
		t.Fatal(code, string(raw))
	}
	raw, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	record := policyRecord(t, raw)
	if record.Version != 5 || record.MetadataVoterPolicy.Mode != metadataVoterFill || record.MetadataVoterPolicy.Generation != 1 {
		t.Fatal(record.MetadataVoterPolicy)
	}
}
