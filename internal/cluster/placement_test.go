package cluster

import (
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

func testPlacementState(t *testing.T) PlacementState {
	t.Helper()
	s, err := InitialPlacementState(ShardLayout{Version: 1, Generation: 1, Base: 16, Count: 2, RF: 0,
		Replicas: map[NodeID]uint64{"a": 1, "b": 9}, Peers: map[NodeID]string{"a": "a:1", "b": "b:1"}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPlacementStateRemoveRejoinAfterRestart(t *testing.T) {
	s := testPlacementState(t)
	desired := map[uint64]map[NodeID]string{16: {"a": "a:1"}, 17: {"a": "a:1"}}
	shrinking, err := s.plan(desired)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shrinking.plan(desired); err == nil {
		t.Fatal("并发迁移未被拒绝")
	}
	plans, err := shrinking.migrations()
	if err != nil || len(plans) != 2 {
		t.Fatalf("plans=%v err=%v", plans, err)
	}
	for _, p := range plans {
		if p.To[1] != "a:1" || len(p.To) != 1 || p.From[9] != "b:1" {
			t.Fatal(p)
		}
	}
	shrunk, err := shrinking.settled()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(shrunk)
	if err != nil {
		t.Fatal(err)
	}
	var restarted PlacementState
	if err := json.Unmarshal(raw, &restarted); err != nil {
		t.Fatal(err)
	}
	for _, members := range desired {
		members["b"] = "b:1"
	}
	expanding, err := restarted.plan(desired)
	if err != nil {
		t.Fatal(err)
	}
	for shard, members := range expanding.Target {
		if members["b"].ID <= 9 || members["a"].ID != 1 {
			t.Fatalf("复用旧身份或修改保留身份: %v", members)
		}
		if expanding.HighWater[shard] != members["b"].ID {
			t.Fatal("分配上界未同步")
		}
	}
	if len(s.Current[16]) != 2 || s.Target != nil || s.Generation != 1 {
		t.Fatal("修改了源快照")
	}
	if expanding.Generation != 3 {
		t.Fatal(expanding.Generation)
	}
	final, err := expanding.settled()
	if err != nil {
		t.Fatal(err)
	}
	final.Current[16]["b"] = PlacementReplica{99, "other"}
	if expanding.Target[16]["b"].ID == 99 {
		t.Fatal("完成快照共享可变映射")
	}
}

func TestPlacementStateDeterministicAndFailures(t *testing.T) {
	s := testPlacementState(t)
	left := map[uint64]map[NodeID]string{16: {"d": "d:1", "c": "c:1", "a": "a:1"}, 17: {"c": "c:1", "d": "d:1", "a": "a:1"}}
	right := map[uint64]map[NodeID]string{17: {"a": "a:1", "d": "d:1", "c": "c:1"}, 16: {"a": "a:1", "c": "c:1", "d": "d:1"}}
	a, err := s.plan(left)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.plan(right)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatal("分配依赖映射遍历顺序")
	}
	for _, members := range a.Target {
		if members["c"].ID != 10 || members["d"].ID != 11 {
			t.Fatal(members)
		}
	}
	for name, desired := range map[string]map[uint64]map[NodeID]string{
		"missing":           {16: {"a": "a:1"}},
		"wrong shard":       {16: {"a": "a:1"}, 18: {"a": "a:1"}},
		"empty":             {16: {}, 17: {"a": "a:1"}},
		"address change":    {16: {"a": "a:2"}, 17: {"a": "a:1"}},
		"address collision": {16: {"a": "a:1", "c": "a:1"}, 17: {"a": "a:1"}},
		"empty node":        {16: {"": "c:1"}, 17: {"a": "a:1"}},
		"unchanged":         {16: {"a": "a:1", "b": "b:1"}, 17: {"a": "a:1", "b": "b:1"}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := s.plan(desired); err == nil {
				t.Fatal("应拒绝无效目标")
			}
		})
	}
	s.HighWater[16] = ^uint64(0)
	if _, err := s.plan(left); err == nil {
		t.Fatal("副本身份溢出")
	}
	s = testPlacementState(t)
	s.Generation = ^uint64(0)
	if _, err := s.plan(left); err == nil {
		t.Fatal("代数溢出")
	}
}

func TestPlacementStateRejectCorruptRecord(t *testing.T) {
	for name, corrupt := range map[string]func(*PlacementState){
		"version":           func(s *PlacementState) { s.Version = 4 },
		"count":             func(s *PlacementState) { s.Count = 65 },
		"watermark":         func(s *PlacementState) { s.HighWater[16] = 1 },
		"missing":           func(s *PlacementState) { delete(s.Current, 16) },
		"empty":             func(s *PlacementState) { s.Current[16] = nil },
		"duplicate ID":      func(s *PlacementState) { s.Current[16]["b"] = PlacementReplica{1, "b:1"} },
		"duplicate address": func(s *PlacementState) { s.Current[16]["b"] = PlacementReplica{9, "a:1"} },
		"changed identity": func(s *PlacementState) {
			s.Target = clonePlacement(s.Current)
			s.Target[16]["a"] = PlacementReplica{2, "a:1"}
		},
		"partial target": func(s *PlacementState) { s.Target = map[uint64]map[NodeID]PlacementReplica{} },
	} {
		t.Run(name, func(t *testing.T) {
			s := testPlacementState(t)
			corrupt(&s)
			if err := s.Validate(); err == nil {
				t.Fatal("接受损坏布局")
			}
		})
	}
}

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

func TestPlacementCapabilityNetworkQueriesAreConcurrentAndFresh(t *testing.T) {
	groups, addrs := newTLSPair(t)
	state := routingTestState()
	for _, replicas := range state.Current {
		for id, replica := range replicas {
			replica.Address = addrs[id]
			replicas[id] = replica
		}
	}
	entered := make(chan NodeID, 4)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	var reject atomic.Bool
	shards := map[NodeID]*ShardGroup{}
	for _, id := range []NodeID{"a", "b"} {
		transport := groups[id]
		sg := &ShardGroup{base: state.Base, count: state.Count, transport: transport,
			replicaOptions: &ShardOptions{PlacementSource: func(ctx context.Context) (PlacementState, error) {
				entered <- id
				select {
				case <-release:
				case <-ctx.Done():
					return PlacementState{}, ctx.Err()
				}
				if id == "b" && reject.Load() {
					return PlacementState{}, errors.New("fresh authority rejected")
				}
				return state, nil
			}}}
		if err := transport.registerShardGroup(sg); err != nil {
			t.Fatal(err)
		}
		shards[id] = sg
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		agreement, err := shards["a"].NegotiatePlacementCapabilities(ctx, state)
		if err == nil {
			err = agreement.ValidateFor(state)
		}
		done <- err
	}()
	seen := map[NodeID]bool{}
	for len(seen) < 2 {
		select {
		case id := <-entered:
			seen[id] = true
		case <-ctx.Done():
			t.Fatal("慢节点阻塞其他能力读取", ctx.Err())
		}
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	reject.Store(true)
	if _, err := shards["a"].NegotiatePlacementCapabilities(ctx, state); err == nil || !strings.Contains(err.Error(), "fresh authority rejected") {
		t.Fatal("复用了上一轮成功报告", err)
	}
}

func TestPlacementCapabilityInvalidParticipantsFailBeforeNetwork(t *testing.T) {
	for _, participants := range [][]NodeID{{""}, {"b", "a"}, {"a", "a"}} {
		sg := &ShardGroup{transport: &TLSGroup{}, replicaOptions: &ShardOptions{
			PlacementParticipants: func(context.Context) ([]NodeID, error) { return participants, nil },
		}}
		if _, err := sg.NegotiatePlacementCapabilities(context.Background(), routingTestState()); err == nil || !strings.Contains(err.Error(), "唯一且排序") {
			t.Fatal("无效参与者未在查询前拒绝", participants, err)
		}
	}
}

func TestPlacementChecksBoundedAndFresh(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan struct{}, 16)
	release := make(chan struct{})
	var calls [16]atomic.Int32
	checks := make([]func(context.Context) error, len(calls))
	for i := range checks {
		checks[i] = func(ctx context.Context) error {
			calls[i].Add(1)
			started <- struct{}{}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	done := make(chan error, 1)
	go func() { done <- runPlacementTasks(ctx, checks) }()
	for i := 0; i < 4; i++ {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("独立检查未并发启动")
		}
	}
	select {
	case <-started:
		t.Fatal("超过并发上限")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for len(started) > 0 {
		<-started
	}
	if err := runPlacementTasks(ctx, checks); err != nil {
		t.Fatal(err)
	}
	for i := range calls {
		if calls[i].Load() != 2 {
			t.Fatalf("检查%d跳过新鲜确认", i)
		}
	}
}

func TestPlacementChecksFailureCancelsAndJoins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	failure := errors.New("目标拒绝确认")
	entered := make(chan struct{})
	var exited atomic.Bool
	checks := []func(context.Context) error{
		func(ctx context.Context) error {
			select {
			case <-entered:
				return failure
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		func(ctx context.Context) error { close(entered); <-ctx.Done(); exited.Store(true); return ctx.Err() },
	}
	if err := runPlacementTasks(ctx, checks); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if !exited.Load() {
		t.Fatal("返回后仍有确认协程")
	}
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	if err := runPlacementTasks(cancelled, []func(context.Context) error{func(context.Context) error { t.Error("取消后仍执行检查"); return nil }}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// 期限约束每一项而不是整批（CLU-318）：整批耗时超过单项期限时仍须走完，
// 否则规模一大或机器一慢，每轮都在快做完时作废，交接永远提交不了。
func TestPlacementChecksTimeoutIsPerCheck(t *testing.T) {
	const each = 200 * time.Millisecond
	var ran atomic.Int32
	checks := make([]func(context.Context) error, 40)
	for i := range checks {
		checks[i] = func(ctx context.Context) error {
			select {
			case <-time.After(each / 4):
				ran.Add(1)
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	// 40 项、每批 4 项、每项 50ms：整批至少 500ms，是单项期限的两倍半。
	if err := runPlacementTasksWithin(context.Background(), each, checks); err != nil {
		t.Fatal("整批被单项期限取消", err)
	}
	if got := ran.Load(); got != int32(len(checks)) {
		t.Fatalf("只确认了 %d/%d 项", got, len(checks))
	}
	// 反过来，不应答的那一项必须在自己的期限内中止整批，而不是等外层。
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stuck := append([]func(context.Context) error{func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}}, checks...)
	if err := runPlacementTasksWithin(ctx, each, stuck); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("不应答的对端没有中止整批", err)
	}
	if ctx.Err() != nil {
		t.Fatal("等到了外层期限才中止")
	}
}

func TestPlacementCompatibilityChecksAllCurrentAndTargetNodes(t *testing.T) {
	state, err := routingTestState().PlanMembers(2, map[NodeID]string{"b": "b:1", "c": "c:1"})
	if err != nil {
		t.Fatal(err)
	}
	var visited []NodeID
	check := func(_ context.Context, node NodeID) error { visited = append(visited, node); return nil }
	if err := confirmPlacementParticipants(context.Background(), state, check); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(visited, []NodeID{"a", "b", "c"}) {
		t.Fatal(visited)
	}
	unavailable := errors.New("incompatible")
	err = confirmPlacementParticipants(context.Background(), state, func(_ context.Context, node NodeID) error {
		if node == "b" {
			return unavailable
		}
		return nil
	})
	if !errors.Is(err, unavailable) || !strings.Contains(err.Error(), "b") {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := confirmPlacementParticipants(ctx, state, check); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	invalid := state
	invalid.Generation = 0
	if err := confirmPlacementParticipants(context.Background(), invalid, check); err == nil {
		t.Fatal("接受无效布局")
	}
}

func TestPlacementCompatibilityMTLSRechecksBeforeMutation(t *testing.T) {
	groups, addrs := newTLSPair(t)
	state := routingTestState()
	for _, replicas := range state.Current {
		for node, replica := range replicas {
			replica.Address = addrs[node]
			replicas[node] = replica
		}
	}
	var err error
	state, err = state.PlanMembers(1, addrs)
	if err != nil {
		t.Fatal(err)
	}
	var denied atomic.Bool
	shards := map[NodeID]*ShardGroup{}
	for node, g := range groups {
		sg := &ShardGroup{base: state.Base, count: state.Count, transport: g,
			replicaOptions: &ShardOptions{PlacementSource: func(context.Context) (PlacementState, error) {
				if node == "b" && denied.Load() {
					return PlacementState{}, errors.New("协议检查未通过")
				}
				return state, nil
			}}}
		if err := g.registerShardGroup(sg); err != nil {
			t.Fatal(err)
		}
		shards[node] = sg
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := shards["a"].ConfirmPlacementCompatibility(ctx, state); err != nil {
		t.Fatal(err)
	}
	agreement, err := shards["a"].NegotiatePlacementCapabilities(ctx, state)
	if err != nil || agreement.ValidateFor(state) != nil {
		t.Fatal(agreement, err)
	}
	denied.Store(true)
	if _, err := shards["a"].NegotiatePlacementCapabilities(ctx, state); err == nil {
		t.Fatal("协商复用了失效报告")
	}
	// 没有 NodeHost：若沿用上次成功结果进入成员变更，就会触发非法访问。
	progress := shards["a"].AdvanceReplicas(ctx, state)
	if len(progress) != 1 || progress[0].Step != "compatibility" || !strings.Contains(progress[0].Error, "节点 b") {
		t.Fatal(progress)
	}
}

func TestControlOnlyNodeParticipatesInCapabilityMTLS(t *testing.T) {
	groups, addrs := newTLSPair(t)
	state := PlacementState{Version: 1, Generation: 2, Base: 16, Count: 1, Current: map[uint64]map[NodeID]PlacementReplica{16: {"a": {ID: 1, Address: addrs["a"]}}}, HighWater: map[uint64]uint64{16: 1}}
	var denied atomic.Bool
	shards := map[NodeID]*ShardGroup{}
	for id, g := range groups {
		sg := &ShardGroup{base: 16, count: 1, transport: g, replicaOptions: &ShardOptions{
			PlacementSource: func(context.Context) (PlacementState, error) {
				if id == "b" && denied.Load() {
					return PlacementState{}, errors.New("control-only unavailable")
				}
				return state, nil
			},
			PlacementParticipants: func(context.Context) ([]NodeID, error) { return []NodeID{"a", "b"}, nil },
		}}
		if err := g.registerShardGroup(sg); err != nil {
			t.Fatal(err)
		}
		shards[id] = sg
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	agreement, err := shards["a"].NegotiatePlacementCapabilities(ctx, state)
	if err != nil || len(agreement.Members) != 2 || agreement.Members["b"].Node != "b" || agreement.ValidateFor(state) != nil {
		t.Fatal(agreement, err)
	}
	denied.Store(true)
	if _, err := shards["a"].NegotiatePlacementCapabilities(ctx, state); err == nil || !strings.Contains(err.Error(), "b") {
		t.Fatal("仅控制面节点被跳过", err)
	}
}

func TestPlacementOmissionsRequireAuthorityAndExcludeTargets(t *testing.T) {
	state, err := routingTestState().PlanMembers(2, map[NodeID]string{"b": "b:1", "c": "c:1"})
	if err != nil {
		t.Fatal(err)
	}
	group := &ShardGroup{}
	if omitted, err := group.placementOmissions(context.Background(), state); err != nil || len(omitted) != 0 {
		t.Fatal(omitted, err)
	}
	denied := errors.New("fence unconfirmed")
	group.replicaOptions = &ShardOptions{PlacementOmissions: func(context.Context, PlacementState) (map[NodeID]uint64, error) {
		return map[NodeID]uint64{"a": 1}, denied
	}}
	if omitted, err := group.placementOmissions(context.Background(), state); !errors.Is(err, denied) || omitted != nil {
		t.Fatal("failed proof omitted node", omitted, err)
	}
	for _, node := range []NodeID{"a", "b", ""} {
		group.replicaOptions.PlacementOmissions = func(context.Context, PlacementState) (map[NodeID]uint64, error) {
			return map[NodeID]uint64{node: 1}, nil
		}
		_, err := group.placementOmissions(context.Background(), state)
		if (node == "a") != (err == nil) {
			t.Fatal(node, err)
		}
	}
}

func TestPlacedProposalRetriesOnlyExplicitlyDropped(t *testing.T) {
	for _, dropped := range []bool{false, true} {
		name := "ambiguous-timeout"
		if dropped {
			name = "explicitly-dropped"
		}
		t.Run(name, func(t *testing.T) {
			transport := &TLSGroup{id: "access", peers: map[NodeID]string{"b": "b-address", "c": "c-address"}, reqTO: time.Second}
			var calls [2]atomic.Int32
			var servers []net.Conn
			var completed []chan struct{}
			for i, node := range []NodeID{"b", "c"} {
				client, server := net.Pipe()
				servers = append(servers, server)
				transport.pool.put(node, &peerConn{c: client, addr: transport.peers[node], enc: gob.NewEncoder(client), dec: gob.NewDecoder(client)})
				done := make(chan struct{})
				completed = append(completed, done)
				go func() {
					defer close(done)
					defer server.Close()
					var request wireMsg
					if gob.NewDecoder(server).Decode(&request) != nil {
						return
					}
					calls[i].Add(1)
					response := wireResp{OK: true, Value: 42}
					if i == 0 {
						failure := dragonboat.ErrTimeout
						if dropped {
							failure = dragonboat.ErrShardNotReady
						}
						response = wireResp{Err: shardProposalError(failure).Error()}
					}
					_ = gob.NewEncoder(server).Encode(response)
				}()
			}
			defer transport.pool.closeAll()
			placement, err := newShardPlacement(16, map[NodeID]uint64{"b": 1, "c": 2}, 1, 0)
			if err != nil {
				t.Fatal(err)
			}
			shards := &ShardGroup{base: 16, count: 1, placement: placement, transport: transport, replicaNode: map[uint64]NodeID{1: "b", 2: "c"}}
			value, err := shards.proposePlaced(16, []byte("write-once"))
			for _, server := range servers {
				_ = server.Close()
			}
			for _, done := range completed {
				<-done
			}
			if calls[0].Load() != 1 {
				t.Fatal("未到达首个副本")
			}
			if dropped {
				if err != nil || value != 42 || calls[1].Load() != 1 {
					t.Fatal(value, err, calls[1].Load())
				}
			} else if !errors.Is(err, ErrNoQuorum) || calls[1].Load() != 0 {
				t.Fatalf("结果未知的写被改投: value=%d err=%v second=%d", value, err, calls[1].Load())
			}
		})
	}
}

func TestUnsentProposalRefreshesPlacementAfterLocalRetirement(t *testing.T) {
	for _, ambiguous := range []bool{false, true} {
		t.Run(map[bool]string{false: "dropped", true: "timeout"}[ambiguous], func(t *testing.T) {
			transport := &TLSGroup{id: "access", peers: map[NodeID]string{"b": "b-address", "c": "c-address"}, reqTO: time.Second}
			defer transport.pool.closeAll()
			shards := &ShardGroup{base: 16, count: 1, transport: transport, applyTO: time.Second}
			route := func(node NodeID, id uint64) *shardRoutingSnapshot {
				state := PlacementState{Version: 1, Generation: 2, Base: 16, Count: 1,
					Current: map[uint64]map[NodeID]PlacementReplica{16: {node: {ID: id, Address: transport.peers[node]}}}, HighWater: map[uint64]uint64{16: 2}}
				view, err := routingSnapshotForState(state, "access", false)
				if err != nil {
					t.Fatal(err)
				}
				return view
			}
			first, next := route("b", 1), route("c", 2)
			shards.routing.Store(first)
			var calls [2]atomic.Int32
			var servers []net.Conn
			var waits []chan struct{}
			for i, node := range []NodeID{"b", "c"} {
				client, server := net.Pipe()
				servers = append(servers, server)
				transport.pool.put(node, &peerConn{c: client, addr: transport.peers[node], enc: gob.NewEncoder(client), dec: gob.NewDecoder(client)})
				done := make(chan struct{})
				waits = append(waits, done)
				go func() {
					defer close(done)
					defer server.Close()
					var request wireMsg
					if gob.NewDecoder(server).Decode(&request) != nil {
						return
					}
					calls[i].Add(1)
					response := wireResp{OK: true, Value: 42}
					if i == 0 {
						shards.routing.Store(next)
						failure := ErrRequestUnsent
						if ambiguous {
							failure = ErrNoQuorum
						}
						response = wireResp{Err: failure.Error()}
					}
					_ = gob.NewEncoder(server).Encode(response)
				}()
			}
			value, err := shards.proposeAfterLeaderChange(16, 99, []byte("once"))
			for _, c := range servers {
				_ = c.Close()
			}
			for _, done := range waits {
				<-done
			}
			if ambiguous {
				if !errors.Is(err, ErrNoQuorum) || calls[1].Load() != 0 {
					t.Fatal("不确定写被重发", err, calls[1].Load())
				}
			} else if err != nil || value != 42 || calls[0].Load() != 1 || calls[1].Load() != 1 {
				t.Fatal(value, err, calls[0].Load(), calls[1].Load())
			}
		})
	}
}

func TestDynamicLayoutGuardIsPermanentAndRejectsConflicts(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(map[bool]string{true: "existing", false: "new-target"}[existing], func(t *testing.T) {
			dir := t.TempDir()
			layout := &ShardLayout{Count: 2, RF: 0, Replicas: map[NodeID]uint64{"a": 1, "b": 2}}
			want := makeSessionLayout(layout.Count, layout.RF, layout.Replicas)
			if existing {
				if err := ensureSessionLayout(dir, want, false); err != nil {
					t.Fatal(err)
				}
			}
			group := &ShardGroup{transport: &TLSGroup{dir: dir}, replicaOptions: &ShardOptions{Layout: layout}}
			if err := group.prepareDynamicLayout(); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(filepath.Join(dir, sessionLayoutName))
			if err != nil {
				t.Fatal(err)
			}
			var got sessionLayoutRecord
			_ = json.Unmarshal(raw, &got)
			if got.Version != 2 {
				t.Fatal(got)
			}
			if err := ensureSessionLayout(dir, want, true); err != nil {
				t.Fatal("新版本无法恢复", err)
			}
			if err := group.prepareDynamicLayout(); err != nil {
				t.Fatal(err)
			}
			again, _ := os.ReadFile(filepath.Join(dir, sessionLayoutName))
			if string(raw) != string(again) {
				t.Fatal("守卫被降级或重写")
			}
			layout.Count++
			if err := group.prepareDynamicLayout(); err == nil {
				t.Fatal("接受冲突守卫")
			}
		})
	}
}
