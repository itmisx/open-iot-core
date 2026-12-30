package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func TestDataAccessAdmissionSurvivesZeroPlacementAndManualMode(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	record.MetadataIdentities["d"] = 4
	initial, err := initialDataAccess(record)
	if err != nil {
		t.Fatal(err)
	}
	if hasDataAccess(initial, record, "d") {
		t.Fatal("元数据身份预留被当作接入资格")
	}
	next, changed, err := planDataAccessAdmission(initial, record, map[cluster.NodeID]uint64{"d": 4})
	if err != nil || !changed || next.Generation != 2 || !hasDataAccess(next, record, "d") {
		t.Fatal(next, changed, err)
	}
	if initial.Members["d"] != 0 {
		t.Fatal("规划改写旧授权")
	}
	// d不在任何数据Current中；切manual不应撤销显式授予的远端接入资格。
	record.PlacementPolicy = &placementPolicyRecord{Generation: 1, Mode: placementModeManual}
	if !hasDataAccess(next, record, "d") {
		t.Fatal("手动模式丢失资格")
	}
	same, changed, err := planDataAccessAdmission(next, record, map[cluster.NodeID]uint64{"a": 1})
	if err != nil || changed || !reflect.DeepEqual(next, same) {
		t.Fatal("数据候选减小清除了接入资格", same, changed, err)
	}
	record.ExcludedNodes = map[cluster.NodeID]bool{"d": true}
	if hasDataAccess(next, record, "d") {
		t.Fatal("排除节点通过历史授权复活")
	}
	if _, _, err := planDataAccessAdmission(next, record, map[cluster.NodeID]uint64{"d": 4}); err == nil {
		t.Fatal("重新授权排除身份")
	}
	record.ExcludedNodes = nil
	record.FencedNodes = map[cluster.NodeID]uint64{"d": 1}
	if hasDataAccess(next, record, "d") {
		t.Fatal("围栏节点通过历史授权复活")
	}
}

func TestDataAccessAdmissionRejectsIdentityReuseAndOverflow(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	record.MetadataIdentities["d"] = 4
	initial, err := initialDataAccess(record)
	if err != nil {
		t.Fatal(err)
	}
	for _, candidates := range []map[cluster.NodeID]uint64{nil, {"": 4}, {"d": 2}, {"unknown": 5}} {
		if _, _, err := planDataAccessAdmission(initial, record, candidates); err == nil {
			t.Fatal("接受无效候选", candidates)
		}
	}
	initial.Generation = ^uint64(0)
	if _, _, err := planDataAccessAdmission(initial, record, map[cluster.NodeID]uint64{"d": 4}); err == nil {
		t.Fatal("授权代数溢出")
	}
	if _, changed, err := planDataAccessAdmission(initial, record, map[cluster.NodeID]uint64{"a": 1}); err != nil || changed {
		t.Fatal("幂等请求改变最高代数", changed, err)
	}
	initial.Members["d"] = 2
	if err := validateDataAccess(initial, record); err == nil {
		t.Fatal("接入授权接受冲突身份")
	}
}

func TestDataAccessUpgradeDoesNotAdmitUnpublishedLearner(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	record.MetadataIdentities["d"] = 4
	state, err := record.States["session"].PlanMembers(3, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1", "d": "d:1"})
	if err != nil {
		t.Fatal(err)
	}
	record.States["session"] = state
	before, err := initialDataAccess(record)
	if err != nil || hasDataAccess(before, record, "d") {
		t.Fatal("未交接learner在升级时获得资格", err)
	}
	state, err = state.RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	record.States["session"] = state
	after, err := initialDataAccess(record)
	if err != nil || !hasDataAccess(after, record, "d") {
		t.Fatal("升级遗失已发布副本资格", err)
	}
}

func TestDataAccessRecordVersionValidation(t *testing.T) {
	_, raw, _ := policyFixture(t)
	base := policyRecord(t, raw)
	access, err := initialDataAccess(base)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		version int
		access  *dataAccessRecord
		policy  *metadataVoterPolicyRecord
		limit   uint64
		valid   bool
	}{
		{"v6 unbounded without voter policy", 6, access, nil, 0, true},
		{"v6 bounded without voter policy", 6, access, nil, 3, true},
		{"v6 bounded with voter policy", 6, access, &metadataVoterPolicyRecord{Generation: 1, Mode: metadataVoterManual}, 3, true},
		{"v6 missing access", 6, nil, nil, 0, false},
		{"v6 invalid voter policy", 6, access, &metadataVoterPolicyRecord{Mode: metadataVoterManual}, 3, false},
		{"v6 unbounded voter policy", 6, access, &metadataVoterPolicyRecord{Generation: 1, Mode: metadataVoterManual}, 0, false},
		{"v5 missing voter policy", 5, nil, nil, 3, false},
		{"v5 rejects access", 5, access, &metadataVoterPolicyRecord{Generation: 1, Mode: metadataVoterManual}, 3, false},
		{"v4 rejects access", 4, access, nil, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := base
			record.Version, record.DataAccess, record.MetadataVoterPolicy, record.MetadataVoterLimit = tc.version, tc.access, tc.policy, tc.limit
			record.PlacementPolicy = &placementPolicyRecord{Generation: 1, Mode: placementModeManual}
			encoded, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			_, err = decodeShardLayouts(encoded)
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v: %v", tc.valid, err)
			}
		})
	}
}

func TestMetadataVoterPolicyPreservesDataAccess(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	access, err := initialDataAccess(record)
	if err != nil {
		t.Fatal(err)
	}
	record.Version, record.DataAccess, record.MetadataVoterLimit = 6, access, 3
	record.PlacementPolicy = &placementPolicyRecord{Generation: 1, Mode: placementModeManual}
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	next, err := planMetadataVoterPolicy(encoded, metadataVoterFill, 0)
	if err != nil {
		t.Fatal(err)
	}
	after := policyRecord(t, next)
	if after.Version != 6 || !reflect.DeepEqual(after.DataAccess, access) {
		t.Fatal("元数据策略更新降级或丢失接入授权", after)
	}
}

func TestDataAccessAdmissionCommitsWithoutPlacementChange(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	record.Version, record.MetadataIdentities["d"] = 6, 4
	record.PlacementPolicy = &placementPolicyRecord{Generation: 1, Mode: placementModeManual}
	access, err := initialDataAccess(record)
	if err != nil {
		t.Fatal(err)
	}
	record.DataAccess = access
	members := map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1", "d": "d:1"}
	for name, state := range record.States {
		next, err := state.PlanMembers(record.Groups[name].RF, members)
		if err != nil {
			t.Fatal(err)
		}
		next, err = next.RouteTargetRecord()
		if err != nil {
			t.Fatal(err)
		}
		next, err = next.SettledRecord()
		if err != nil {
			t.Fatal(err)
		}
		record.States[name] = next
	}
	before, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planPlacementRecord(before, members)
	if err != nil {
		t.Fatal("副本布局未变吞掉新增授权", err)
	}
	got := policyRecord(t, after)
	if !reflect.DeepEqual(got.States, record.States) || !hasDataAccess(got.DataAccess, got, "d") || got.DataAccess.Generation != access.Generation+1 {
		t.Fatal("授权必须单独推进，不能伪造数据迁移", got)
	}
	if _, err := planPlacementRecord(after, members); !errors.Is(err, cluster.ErrPlacementUnchanged) {
		t.Fatal("幂等重试应保持代数", err)
	}
}

func TestDataAccessUpgradeCommitsUnchangedLayout(t *testing.T) {
	_, raw, members := policyFixture(t)
	before := policyRecord(t, raw)
	candidates := map[cluster.NodeID]string{}
	for _, member := range members {
		if member.ID != "d" {
			candidates[member.ID] = member.Addr
		}
	}
	after, err := planDataAccessPlacement(raw, candidates)
	if err != nil {
		t.Fatal(err)
	}
	next := policyRecord(t, after)
	if next.Version != 6 || next.DataAccess == nil || !reflect.DeepEqual(before.States, next.States) {
		t.Fatal("升级应保留副本布局且持久化资格", next)
	}
	if _, err := decodeShardLayouts(after); err != nil {
		t.Fatal(err)
	}
	if _, err := planDataAccessPlacement(after, candidates); !errors.Is(err, cluster.ErrPlacementUnchanged) {
		t.Fatal("重复升级不应产生新意图", err)
	}
}

func TestAutomaticDataAccessAdmissionRequiresAuthoritativeCandidates(t *testing.T) {
	_, raw, members := policyFixture(t)
	enabled, err := planPlacementPolicy(raw, placementModeMembers, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := planAutomaticDataAccessPlacement(enabled, members); err == nil {
		t.Fatal("未绑定元数据身份的候选获得授权")
	}
	record := policyRecord(t, enabled)
	record.MetadataIdentities["d"] = 4
	bound, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	planned, err := planAutomaticDataAccessPlacement(bound, members)
	if err != nil {
		t.Fatal(err)
	}
	next := policyRecord(t, planned)
	if next.Version != 6 || !hasDataAccess(next.DataAccess, next, "d") {
		t.Fatal("自动规划遗漏资格", next)
	}
	for name, state := range next.States {
		if state.Target == nil || !reflect.DeepEqual(state.Current, record.States[name].Current) {
			t.Fatal("资格授权提前发布路由", name)
		}
	}
	manual, err := planPlacementPolicy(planned, placementModeManual, 1)
	if err != nil {
		t.Fatal(err)
	}
	stopped := policyRecord(t, manual)
	if !hasDataAccess(stopped.DataAccess, stopped, "d") || !reflect.DeepEqual(stopped.DataAccess, next.DataAccess) {
		t.Fatal("关闭自动规划清除了接入授权")
	}
	if _, err := planAutomaticDataAccessPlacement(manual, members); !errors.Is(err, cluster.ErrPlacementUnchanged) {
		t.Fatal("手动模式继续自动授予资格", err)
	}
}

func TestDataAccessAdmissionDoesNotHideUnpublishedLocalTarget(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	record.MetadataIdentities["d"] = 4
	access, _, err := planDataAccessAdmission(nil, record, map[cluster.NodeID]uint64{"d": 4})
	if err != nil {
		t.Fatal(err)
	}
	record.DataAccess = access
	if !remoteAccessAdmission(record, "d", 4) || remoteAccessAdmission(record, "d", 9) {
		t.Fatal("纯接入身份检查错误")
	}
	state, err := record.States["shadow"].PlanMembers(3, map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1", "d": "d:1"})
	if err != nil {
		t.Fatal(err)
	}
	record.States["shadow"] = state
	if remoteAccessAdmission(record, "d", 4) {
		t.Fatal("未交接本地Target被远端资格掩盖")
	}
	state, err = state.RouteTargetRecord()
	if err != nil {
		t.Fatal(err)
	}
	record.States["shadow"] = state
	if !remoteAccessAdmission(record, "d", 4) {
		t.Fatal("已发布目标不能继续路由检查")
	}
}

func TestDataAccessGuardNeedsAllGroupEvidence(t *testing.T) {
	_, raw, _ := policyFixture(t)
	record := policyRecord(t, raw)
	record.MetadataVoterLimit = 0
	participants := []cluster.NodeID{"a", "b", "c"}
	record.Agreements = map[string]cluster.PlacementAgreement{}
	for name, state := range record.States {
		encoded, _ := json.Marshal(state)
		sum := sha256.Sum256(encoded)
		digest := hex.EncodeToString(sum[:])
		common := []string{dataAccessCapability, "placement-identity-v2", "placement-routing-v2"}
		agreement := cluster.PlacementAgreement{Participants: participants, Generation: state.Generation, Digest: digest, Common: common, Members: map[cluster.NodeID]cluster.PlacementCapabilityReport{}}
		for _, id := range participants {
			agreement.Members[id] = cluster.PlacementCapabilityReport{Node: id, Generation: state.Generation, Digest: digest, Supported: common}
		}
		record.Agreements[name] = agreement
	}
	if err := validatePolicyGuardAgreements(record, participants, dataAccessCapability); err != nil {
		t.Fatal(err)
	}
	original, _ := json.Marshal(record)
	for _, mutate := range []func(*shardLayoutsRecord){
		func(r *shardLayoutsRecord) { delete(r.Agreements, "shadow") },
		func(r *shardLayoutsRecord) { a := r.Agreements["session"]; a.Generation++; r.Agreements["session"] = a },
		func(r *shardLayoutsRecord) {
			a := r.Agreements["shadow"]
			a.Participants = []cluster.NodeID{"a", "b"}
			r.Agreements["shadow"] = a
		},
		func(r *shardLayoutsRecord) {
			a := r.Agreements["shadow"]
			a.Common = a.Common[1:]
			for id, report := range a.Members {
				report.Supported = report.Supported[1:]
				a.Members[id] = report
			}
			r.Agreements["shadow"] = a
		},
		func(r *shardLayoutsRecord) { r.FencedNodes = map[cluster.NodeID]uint64{"c": 1} },
	} {
		var invalid shardLayoutsRecord
		if err := json.Unmarshal(original, &invalid); err != nil {
			t.Fatal(err)
		}
		mutate(&invalid)
		if err := validatePolicyGuardAgreements(invalid, participants, dataAccessCapability); err == nil {
			t.Fatal("不完整或过期的全组证据被接受")
		}
	}
	if err := validatePolicyGuardAgreements(record, []cluster.NodeID{"a", "b", "c", "d"}, dataAccessCapability); err == nil {
		t.Fatal("新成员未经协商即授权守卫")
	}
}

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
