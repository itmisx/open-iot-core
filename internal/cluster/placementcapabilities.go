package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
)

// 能力名只描述本包已实现的语义。服务许可/永久围栏属于服务层，不能
// 因为对端支持副本迁移就推断它也支持这些能力。
const placementIdentityCapability = "placement-identity-v2"
const placementRoutingCapability = "placement-routing-v2"

const PlacementReplanCapability = "placement-abandoned-identities-v3"

func placementCapabilities() []string {
	return []string{placementIdentityCapability, placementRoutingCapability}
}

type PlacementCapabilityReport struct {
	Node       NodeID   `json:"node"`
	Generation uint64   `json:"generation"`
	Digest     string   `json:"digest"`
	Supported  []string `json:"supported"`
}

// PlacementAgreement 是一次完整探测的持久证据，不是可缓存的授权。
// 布局变化立即使证据过期；重启/降级也要求各轮重新探测。
type PlacementAgreement struct {
	Participants []NodeID                             `json:"participants,omitempty"`
	Generation   uint64                               `json:"generation"`
	Digest       string                               `json:"digest"`
	Members      map[NodeID]PlacementCapabilityReport `json:"members"`
	Common       []string                             `json:"common"`
}

func (s *ShardGroup) replicaControlResponse(ctx context.Context, shard uint64, raw []byte) ([]byte, error) {
	if err := s.handleReplicaControl(ctx, shard, raw); err != nil {
		return nil, err
	}
	// handleReplicaControl 已严格解析并读取权威布局，回包只使用已核实的指纹。
	var req replicaControlRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	if req.Operation != "capabilities" {
		return nil, nil
	}
	supported := append(placementCapabilities(), PlacementReplanCapability)
	if s.replicaOptions.PlacementCapabilities != nil {
		supported = append(supported, s.replicaOptions.PlacementCapabilities()...)
	}
	seen := map[string]bool{}
	if len(supported) > 32 {
		return nil, errors.New("cluster: 本地能力声明过多")
	}
	for _, capability := range supported {
		if capability == "" || len(capability) > 128 || seen[capability] {
			return nil, errors.New("cluster: 本地能力声明无效或重复")
		}
		seen[capability] = true
	}
	sort.Strings(supported)
	return json.Marshal(PlacementCapabilityReport{Node: s.transport.id,
		Generation: req.Generation, Digest: req.Digest, Supported: supported})
}

func negotiatePlacementReports(ctx context.Context, state PlacementState, query func(context.Context, NodeID) (PlacementCapabilityReport, error)) (PlacementAgreement, error) {
	return negotiatePlacementReportsForNodes(ctx, state, nil, query)
}

func negotiatePlacementReportsForNodes(ctx context.Context, state PlacementState, participants []NodeID, query func(context.Context, NodeID) (PlacementCapabilityReport, error)) (PlacementAgreement, error) {
	return negotiatePlacementReportsExcluding(ctx, state, participants, nil, query)
}

func negotiatePlacementReportsExcluding(ctx context.Context, state PlacementState, participants []NodeID, fenced map[NodeID]uint64, query func(context.Context, NodeID) (PlacementCapabilityReport, error)) (PlacementAgreement, error) {
	digest, err := placementDigest(state)
	if err != nil {
		return PlacementAgreement{}, err
	}
	agreement := PlacementAgreement{Participants: append([]NodeID(nil), participants...), Generation: state.Generation, Digest: digest, Members: map[NodeID]PlacementCapabilityReport{}}
	counts := map[string]int{}
	nodes := map[NodeID]bool{}
	err = confirmPlacementParticipants(ctx, state, func(_ context.Context, node NodeID) error { nodes[node] = true; return nil })
	if err != nil {
		return PlacementAgreement{}, err
	}
	for i, node := range participants {
		if node == "" || (i > 0 && participants[i-1] >= node) {
			return PlacementAgreement{}, errors.New("cluster: 能力参与者必须唯一且排序")
		}
		nodes[node] = true
	}
	for node, generation := range fenced {
		if generation != 0 {
			delete(nodes, node)
		}
	}
	if len(nodes) == 0 {
		return PlacementAgreement{}, errors.New("cluster: no surviving fence participants")
	}
	ordered := make([]NodeID, 0, len(nodes))
	for node := range nodes {
		ordered = append(ordered, node)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	check := func(ctx context.Context, node NodeID) error {
		report, err := query(ctx, node)
		if err != nil {
			return err
		}
		if report.Node != node || report.Generation != state.Generation || report.Digest != digest || len(report.Supported) == 0 || len(report.Supported) > 32 {
			return errors.New("cluster: 能力报告身份或布局不符")
		}
		seen := map[string]bool{}
		for _, capability := range report.Supported {
			if capability == "" || len(capability) > 128 || seen[capability] {
				return errors.New("cluster: 无效或重复的能力声明")
			}
			seen[capability] = true
			counts[capability]++
		}
		requiredCapabilities := placementCapabilities()
		if state.Version >= 3 {
			requiredCapabilities = append(requiredCapabilities, PlacementReplanCapability)
		}
		for _, required := range requiredCapabilities {
			if !seen[required] {
				return fmt.Errorf("cluster: 缺少迁移能力 %s", required)
			}
		}
		report.Supported = append([]string(nil), report.Supported...)
		sort.Strings(report.Supported)
		agreement.Members[node] = report
		return nil
	}
	for _, node := range ordered {
		if err := ctx.Err(); err != nil {
			return PlacementAgreement{}, err
		}
		if err := check(ctx, node); err != nil {
			return PlacementAgreement{}, fmt.Errorf("cluster: 节点 %s 能力协商失败: %w", node, err)
		}
	}
	for capability, n := range counts {
		if n == len(agreement.Members) {
			agreement.Common = append(agreement.Common, capability)
		}
	}
	sort.Strings(agreement.Common)
	return agreement, nil
}

// ValidateFor 不接受缺失、额外成员或伪造的交集。不能用它替代在线探测。
func (a PlacementAgreement) ValidateFor(state PlacementState) error {
	expected, err := negotiatePlacementReportsForNodes(context.Background(), state, a.Participants, func(_ context.Context, node NodeID) (PlacementCapabilityReport, error) {
		return a.Members[node], nil
	})
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(a, expected) {
		return errors.New("cluster: 能力协商记录与完整参与者报告不符")
	}
	return nil
}

func (s *ShardGroup) NegotiatePlacementCapabilities(ctx context.Context, state PlacementState) (PlacementAgreement, error) {
	if s.transport == nil {
		return PlacementAgreement{}, errors.New("cluster: 能力协商缺少传输层")
	}
	var participants []NodeID
	if s.replicaOptions != nil && s.replicaOptions.PlacementParticipants != nil {
		var err error
		participants, err = s.replicaOptions.PlacementParticipants(ctx)
		if err != nil {
			return PlacementAgreement{}, err
		}
	}
	// 网络报告独立获取，聚合校验仍串行，避免共享map写入及纯本地
	// ValidateFor产生额外worker。报告只供本次协商使用，不跨轮缓存。
	nodes := map[NodeID]bool{}
	if err := confirmPlacementParticipants(ctx, state, func(_ context.Context, node NodeID) error {
		nodes[node] = true
		return nil
	}); err != nil {
		return PlacementAgreement{}, err
	}
	for i, node := range participants {
		if node == "" || (i > 0 && participants[i-1] >= node) {
			return PlacementAgreement{}, errors.New("cluster: 能力参与者必须唯一且排序")
		}
		nodes[node] = true
	}
	ordered := make([]NodeID, 0, len(nodes))
	for node := range nodes {
		ordered = append(ordered, node)
	}
	reports := make([]PlacementCapabilityReport, len(ordered))
	var queries []func(context.Context) error
	for i, node := range ordered {
		queries = append(queries, func(ctx context.Context) error {
			report, err := s.queryPlacementCapability(ctx, state, node)
			if err != nil {
				return fmt.Errorf("cluster: 节点 %s 能力协商失败: %w", node, err)
			}
			reports[i] = report
			return nil
		})
	}
	if err := runPlacementTasks(ctx, queries); err != nil {
		return PlacementAgreement{}, err
	}
	byNode := make(map[NodeID]PlacementCapabilityReport, len(ordered))
	for i, node := range ordered {
		byNode[node] = reports[i]
	}
	return negotiatePlacementReportsForNodes(ctx, state, participants, func(_ context.Context, node NodeID) (PlacementCapabilityReport, error) {
		return byNode[node], nil
	})
}

func (s *ShardGroup) queryPlacementCapability(ctx context.Context, state PlacementState, node NodeID) (PlacementCapabilityReport, error) {
	raw, err := s.transport.exchangeReplicaControl(ctx, node, state, state.Base, 0, "capabilities")
	if err != nil {
		return PlacementCapabilityReport{}, err
	}
	if len(raw) > 8192 {
		return PlacementCapabilityReport{}, errors.New("cluster: 能力报告过大")
	}
	var report PlacementCapabilityReport
	if err := json.Unmarshal(raw, &report); err != nil {
		return PlacementCapabilityReport{}, err
	}
	return report, nil
}
