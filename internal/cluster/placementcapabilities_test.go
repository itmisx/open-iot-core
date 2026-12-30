package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestPlacementCapabilityIntersectionRejectsIncompleteEvidence(t *testing.T) {
	state := routingTestState()
	digest, _ := placementDigest(state)
	query := func(_ context.Context, node NodeID) (PlacementCapabilityReport, error) {
		supported := placementCapabilities()
		if node == "a" {
			supported = append(supported, "future-feature")
		}
		return PlacementCapabilityReport{node, state.Generation, digest, supported}, nil
	}
	agreement, err := negotiatePlacementReports(context.Background(), state, query)
	if err != nil || agreement.ValidateFor(state) != nil || len(agreement.Common) != 2 {
		t.Fatal(agreement, err)
	}
	for _, mutation := range []string{"missing", "extra", "digest", "intersection", "downgrade", "duplicate"} {
		t.Run(mutation, func(t *testing.T) {
			raw, _ := json.Marshal(agreement)
			var bad PlacementAgreement
			_ = json.Unmarshal(raw, &bad)
			switch mutation {
			case "missing":
				delete(bad.Members, "b")
			case "extra":
				bad.Members["unknown"] = bad.Members["a"]
			case "digest":
				bad.Digest = strings.Repeat("0", 64)
			case "intersection":
				bad.Common = append(bad.Common, "future-feature")
			case "downgrade":
				r := bad.Members["b"]
				r.Supported = r.Supported[:1]
				bad.Members["b"] = r
			case "duplicate":
				r := bad.Members["b"]
				r.Supported = append(r.Supported, r.Supported[0])
				bad.Members["b"] = r
			}
			if bad.ValidateFor(state) == nil {
				t.Fatal("接受不完整或伪造能力证据")
			}
		})
	}
	next, err := state.PlanMembers(1, map[NodeID]string{"a": "a:1", "b": "b:1"})
	if err != nil {
		t.Fatal(err)
	}
	if agreement.ValidateFor(next) == nil {
		t.Fatal("旧证据通过新布局校验")
	}
}

func TestPlacementAuthorizationGuardsEveryExecutionPath(t *testing.T) {
	state, err := routingTestState().PlanMembers(1, map[NodeID]string{"a": "a:1", "b": "b:1"})
	if err != nil {
		t.Fatal(err)
	}
	digest, _ := placementDigest(state)
	denied := errors.New("durable agreement unavailable")
	calls := 0
	group := &ShardGroup{base: state.Base, count: state.Count, transport: &TLSGroup{id: "a"}, replicaOptions: &ShardOptions{
		PlacementSource:    func(context.Context) (PlacementState, error) { return state, nil },
		PlacementAuthorize: func(context.Context, PlacementState) error { calls++; return denied },
	}}
	for _, operation := range []string{"prepare", "start", "barrier", "ready", "route", "settled", "retire"} {
		raw, _ := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: operation, Generation: state.Generation, Digest: digest, Replica: 11})
		if err := group.handleReplicaControl(context.Background(), state.Base, raw); !errors.Is(err, denied) {
			t.Fatalf("%s bypassed authorization: %v", operation, err)
		}
	}
	// 无 NodeHost，若本地成员变更越过授权将 panic，不能把拒绝仅放在远端。
	if _, err := group.stepPlacementShard(context.Background(), state, state.Base, nil); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	if calls != 8 {
		t.Fatal(calls)
	}
	for _, operation := range []string{"compatible", "capabilities"} {
		raw, _ := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: operation, Generation: state.Generation, Digest: digest})
		if _, err := group.replicaControlResponse(context.Background(), state.Base, raw); err != nil {
			t.Fatal("探测被授权循环依赖阻断", err)
		}
	}
	if calls != 8 {
		t.Fatal("探测不应要求已有协商", calls)
	}
}

func TestPlacementCapabilitiesOnlyAdvertiseInstalledServices(t *testing.T) {
	state := routingTestState()
	digest, _ := placementDigest(state)
	group := &ShardGroup{base: state.Base, count: state.Count, transport: &TLSGroup{id: "a"}, replicaOptions: &ShardOptions{PlacementSource: func(context.Context) (PlacementState, error) { return state, nil }}}
	raw, _ := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: "capabilities", Generation: state.Generation, Digest: digest})
	response, err := group.replicaControlResponse(context.Background(), state.Base, raw)
	if err != nil {
		t.Fatal(err)
	}
	var report PlacementCapabilityReport
	if err := json.Unmarshal(response, &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Supported) != 3 {
		t.Fatal("未装配服务却宣称额外能力", report)
	}
	group.replicaOptions.PlacementCapabilities = func() []string { return []string{"service-a"} }
	response, err = group.replicaControlResponse(context.Background(), state.Base, raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(response, &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Supported) != 4 || report.Supported[3] != "service-a" {
		t.Fatal(report)
	}
	// 对端 b 没有声明此能力，即使它理解同一迁移协议，交集也不能含有服务能力。
	agreement, err := negotiatePlacementReports(context.Background(), state, func(_ context.Context, id NodeID) (PlacementCapabilityReport, error) {
		r := report
		r.Node = id
		if id == "b" {
			r.Supported = placementCapabilities()
		}
		return r, nil
	})
	if err != nil || len(agreement.Common) != 2 {
		t.Fatal(agreement, err)
	}
	for _, invalid := range [][]string{{""}, {placementIdentityCapability}, {strings.Repeat("x", 129)}, {"repeated", "repeated"}, make([]string, 33)} {
		group.replicaOptions.PlacementCapabilities = func() []string { return invalid }
		if _, err := group.replicaControlResponse(context.Background(), state.Base, raw); err == nil {
			t.Fatal("接受无效服务能力", invalid)
		}
	}
}

func TestPlacementAgreementIncludesControlOnlyParticipants(t *testing.T) {
	state := routingTestState()
	digest, _ := placementDigest(state)
	var visited []NodeID
	query := func(_ context.Context, node NodeID) (PlacementCapabilityReport, error) {
		visited = append(visited, node)
		return PlacementCapabilityReport{node, state.Generation, digest, placementCapabilities()}, nil
	}
	agreement, err := negotiatePlacementReportsForNodes(context.Background(), state, []NodeID{"a", "b", "control-only"}, query)
	if err != nil || agreement.ValidateFor(state) != nil || len(agreement.Members) != 3 || len(visited) != 3 {
		t.Fatal(agreement, visited, err)
	}
	for _, invalid := range [][]NodeID{{"b", "a"}, {"a", "a"}, {""}} {
		if _, err := negotiatePlacementReportsForNodes(context.Background(), state, invalid, query); err == nil {
			t.Fatal("接受无效成员集", invalid)
		}
	}
	delete(agreement.Members, "control-only")
	if agreement.ValidateFor(state) == nil {
		t.Fatal("遗漏不承载数据的服务节点")
	}
	_, err = negotiatePlacementReportsForNodes(context.Background(), state, []NodeID{"control-only"}, func(ctx context.Context, node NodeID) (PlacementCapabilityReport, error) {
		if node == "control-only" {
			return PlacementCapabilityReport{}, errors.New("old protocol")
		}
		return query(ctx, node)
	})
	if err == nil || !strings.Contains(err.Error(), "control-only") {
		t.Fatal("未阻止旧控制面节点", err)
	}
}
