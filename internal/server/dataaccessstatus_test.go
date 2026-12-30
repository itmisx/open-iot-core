package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func TestDataAccessStatusDistinguishesHistoricalAuthorization(t *testing.T) {
	s, raw, _ := policyFixture(t)
	admin := &adminServer{s: s}
	read := func() *dataAccessStatus {
		t.Helper()
		response := httptest.NewRecorder()
		admin.handlePlacementStatus(response, httptest.NewRequest("GET", "/", nil))
		if response.Code != 200 {
			t.Fatal(response.Body.String())
		}
		var body struct {
			DataAccess *dataAccessStatus               `json:"dataAccess"`
			Groups     map[string]placementGroupStatus `json:"groups"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if len(body.Groups) != 2 {
			t.Fatal("遗漏布局状态")
		}
		return body.DataAccess
	}
	if read() != nil {
		t.Fatal("旧格式凭空授予接入资格")
	}
	record := policyRecord(t, raw)
	record.MetadataIdentities["d"] = 4
	access, _, err := planDataAccessAdmission(nil, record, map[cluster.NodeID]uint64{"d": 4})
	if err != nil {
		t.Fatal(err)
	}
	record.Version, record.DataAccess = 6, access
	record.PlacementPolicy = &placementPolicyRecord{Generation: 1, Mode: placementModeManual}
	next, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), raw, next); err != nil {
		t.Fatal(err)
	}
	status := read()
	if status.Generation != 1 || !status.Members["d"].Authorized || status.Members["d"].ReplicaID != 4 {
		t.Fatal(status)
	}
	record.ExcludedNodes = map[cluster.NodeID]bool{"d": true}
	retired, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(context.Background(), next, retired); err != nil {
		t.Fatal(err)
	}
	status = read()
	if status.Generation != 1 || status.Members["d"].Authorized || status.Members["d"].ReplicaID != 4 || !status.Members["a"].Authorized {
		t.Fatal("未区分历史授权与永久排除", status)
	}
}
