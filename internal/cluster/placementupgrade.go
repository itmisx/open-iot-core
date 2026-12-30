package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// 动态迁移前，所有新旧参与者先落盘 v2 守卫。基线旧二进制只接受 v1，
// 原盘降级会在启动分片前失败，而不会使用静态配置重新提供旧副本。
// 守卫只表示最低读取版本，不是新的布局权威，也不能在取消迁移后删除。
func (s *ShardGroup) prepareDynamicLayout() error {
	return s.prepareLayoutVersion(2)
}

func (s *ShardGroup) preparePlacementLayout(state PlacementState) error {
	if err := state.Validate(); err != nil {
		return err
	}
	return s.prepareLayoutVersion(max(2, state.Version))
}

func (s *ShardGroup) prepareLayoutVersion(minimum int) error {
	if minimum < 1 || minimum > 5 {
		return errors.New("cluster: unsupported minimum layout reader version")
	}
	// Serialize the persistent read-modify-write with other preparations and Close.
	// A delayed old request must never lower the minimum reader version.
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.lifecycleClosed {
		return ErrClosed
	}

	if s.replicaOptions == nil || s.replicaOptions.Layout == nil || s.transport == nil {
		return errors.New("cluster: 动态布局守卫缺少初始权威布局")
	}
	opt := s.replicaOptions
	name := opt.LayoutName
	if name == "" {
		name = sessionLayoutName
	}
	if filepath.Base(name) != name || s.transport.dir == "" {
		return errors.New("cluster: 无效的动态布局守卫路径")
	}
	want := makeSessionLayout(opt.Layout.Count, opt.Layout.RF, opt.Layout.Replicas)
	raw, err := os.ReadFile(filepath.Join(s.transport.dir, name))
	if err == nil {
		var got sessionLayoutRecord
		if err := json.Unmarshal(raw, &got); err != nil {
			return err
		}
		version := got.Version
		got.Version = 1
		actual, _ := json.Marshal(got)
		expected, _ := json.Marshal(want)
		if (version != 1 && version != 2 && version != 3 && version != 4 && version != 5) || string(actual) != string(expected) {
			return errors.New("cluster: 动态守卫与初始布局不符")
		}
		if version >= minimum {
			return nil
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	want.Version = minimum
	return writeShardLayout(s.transport.dir, name, "动态分片", want)
}

func (s *ShardGroup) PreparePlacementParticipants(ctx context.Context, state PlacementState) error {
	if s.transport == nil {
		return errors.New("cluster: 动态布局守卫缺少传输层")
	}
	return confirmPlacementParticipants(ctx, state, func(ctx context.Context, node NodeID) error {
		return s.transport.controlReplica(ctx, node, state, state.Base, 0, "prepare")
	})
}

func (s *ShardGroup) authorizePlacementAction(ctx context.Context, state PlacementState) error {
	if s.replicaOptions.PlacementAuthorize != nil {
		if err := s.replicaOptions.PlacementAuthorize(ctx, state); err != nil {
			return err
		}
		// 本地守卫须先落盘，不能发布新语义的路由后才防止原盘降级。
		if err := s.preparePlacementLayout(state); err != nil {
			return err
		}
	}
	if state.Version == 3 && state.Target != nil && !state.RoutingTarget {
		return s.installReplannedCurrentRouting(ctx, state)
	}
	return nil
}

func (s *ShardGroup) PreparePlacementAgreement(ctx context.Context, state PlacementState, agreement PlacementAgreement) error {
	if err := agreement.ValidateFor(state); err != nil {
		return err
	}
	if s.transport == nil {
		return errors.New("cluster: 动态布局守卫缺少传输层")
	}
	nodes := make([]NodeID, 0, len(agreement.Members))
	for node := range agreement.Members {
		nodes = append(nodes, node)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i] < nodes[j] })
	var preparations []func(context.Context) error
	for _, node := range nodes {
		preparations = append(preparations, func(ctx context.Context) error {
			if err := s.transport.controlReplica(ctx, node, state, state.Base, 0, "prepare"); err != nil {
				return fmt.Errorf("cluster: 节点 %s 守卫准备失败: %w", node, err)
			}
			return nil
		})
	}
	return runPlacementTasks(ctx, preparations)
}
