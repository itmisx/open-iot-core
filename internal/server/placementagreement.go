package server

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 每轮重新探测，持久记录不能为已降级或已重启的远端提供授权。
// 仅元数据 leader 保存全体报告；保存后下一轮重新读布局再开始变更。
func (s *Server) confirmPlacementAgreement(ctx context.Context, raw []byte, record shardLayoutsRecord, name string, group *cluster.ShardGroup) error {
	if len(record.FencedNodes) != 0 {
		return s.confirmPlacementRecovery(ctx, raw, record, name, group)
	}
	agreement, err := group.NegotiatePlacementCapabilities(ctx, record.States[name])
	if err != nil {
		return err
	}
	if reflect.DeepEqual(record.Agreements[name], agreement) {
		return group.PreparePlacementAgreement(ctx, record.States[name], agreement)
	}
	if !s.repl.IsLeader() {
		return errors.New("server: 等待元数据 leader 保存能力协商")
	}
	after, err := planPlacementAgreement(raw, name, agreement)
	if err != nil {
		return err
	}
	if err := s.commitPlacementIntent(ctx, raw, after); err != nil {
		return err
	}
	return errors.New("server: 能力协商已保存，等待重新读取布局")
}

func planPlacementAgreement(raw []byte, name string, agreement cluster.PlacementAgreement) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	if err := agreement.ValidateFor(record.States[name]); err != nil {
		return nil, err
	}
	if record.Agreements == nil {
		record.Agreements = map[string]cluster.PlacementAgreement{}
	}
	record.Agreements[name] = agreement
	return json.Marshal(record)
}

// 接收端与本地 Raft 变更也必须校验，不能信任调用方已经跑过后台预检查。
func (s *Server) authorizePlacement(ctx context.Context, name string, expected cluster.PlacementState) error {
	actual, err := s.readPlacementState(ctx, name)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(actual, expected) {
		return errors.New("server: 能力授权的布局已过期")
	}
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return err
	}
	if !reflect.DeepEqual(record.States[name], expected) {
		return errors.New("server: 能力授权期间布局已变化")
	}
	if len(record.FencedNodes) != 0 && expected.Target != nil {
		if record.FencedNodes[cluster.NodeID(s.mf.NodeID)] != 0 {
			return errors.New("server: fenced node cannot advance recovery")
		}
		_, err := s.placementRecoveryOmissions(ctx, name, expected)
		return err
	}
	agreement, ok := record.Agreements[name]
	if !ok {
		return errors.New("server: 迁移缺少持久能力协商")
	}
	participants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(agreement.Participants, participants) {
		return errors.New("server: 控制面服务成员已改变，须重新协商")
	}
	return agreement.ValidateFor(expected)
}

// ReadMembers 经共识读取成员；只有复制排除记录里的节点可以退出服务协商范围。
// 失联本身不是排除依据，围栏节点也不会在这里自动被跳过。
func (s *Server) placementServiceParticipants(ctx context.Context) ([]cluster.NodeID, error) {
	if s.repl == nil {
		return nil, errors.New("server: 能力参与者缺少元数据组")
	}
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return nil, err
	}
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return nil, err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	var participants []cluster.NodeID
	for _, member := range members {
		if !record.ExcludedNodes[member.ID] {
			participants = append(participants, member.ID)
		}
	}
	if len(participants) == 0 {
		return nil, errors.New("server: 没有可确认的控制面服务成员")
	}
	sort.Slice(participants, func(i, j int) bool { return participants[i] < participants[j] })
	return participants, nil
}
