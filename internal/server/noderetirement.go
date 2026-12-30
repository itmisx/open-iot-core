package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

const fencedRetirementCapability = "fenced-node-retirement-v1"

// 前台请求与后台重试共用此出口。每次重新读取权威授权与成员表；空成员表
// 可能是读取失败，不能用它宣称退役完成。排除记录始终保留，禁止身份复用。
func (s *Server) finishNodeRetirement(ctx context.Context, id cluster.NodeID) error {
	s.retirementMu.Lock()
	defer s.retirementMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	// 协调者移除自己之后就不再是 leader，也读不到成员表。后台与前台并行推进
	// 同一次退役，先完成的若是后台，前台再问只会得到「不是 leader」——把已经
	// 成功的移除报成失败（CLU-320）。被排除的身份不会重新接纳，所以不会过期。
	if s.retiredMembers[id] {
		return nil
	}
	if !s.repl.IsLeader() {
		return cluster.ErrNotLeader
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return err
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
	if !record.ExcludedNodes[id] {
		return errors.New("server: 节点尚未获准退役")
	}
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return err
	}
	found := false
	for _, member := range members {
		found = found || member.ID == id
	}
	if !found {
		return nil
	}
	if generation := record.FencedNodes[id]; generation != 0 {
		if err := validateFencedRetirement(record, id); err != nil {
			return err
		}
		if !s.fenceGrace.elapsed(id, generation, time.Now()) {
			return errFenceGracePending
		}
		// Only a fresh, complete confirmation can replace the unavailable source's
		// quiesce acknowledgement. The lease timer alone is never sufficient.
		if err := s.confirmFencedRetirementCapabilities(ctx, record); err != nil {
			return err
		}
		if _, err := s.confirmSourceFences(ctx, id); err != nil {
			return err
		}
		if err := s.repl.Barrier(5 * time.Second); err != nil {
			return err
		}
		current, err := s.kv.Get(shardLayoutKey)
		if err != nil {
			return err
		}
		if !bytes.Equal(raw, current) {
			return errPlacementBusy
		}
	} else if err := s.repl.QuiesceNode(ctx, id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.repl.RemoveMember(id); err != nil {
		return err
	}
	if s.retiredMembers == nil {
		s.retiredMembers = map[cluster.NodeID]bool{}
	}
	s.retiredMembers[id] = true
	s.log.Info("已移除成员", "节点", id)
	s.emitAudit("cluster", "", "DELETE", "/cluster/members", "RemoveMember", string(id))
	return nil
}

// 与设备监听创建共用锁，排空一旦开始就不能再挂载端口。保留管理与 Raft
// 通道，直到协调节点收到应答并移除元数据成员；正常关闭复用相同顺序。
func (s *Server) deviceServingStopped() bool {
	s.deviceMu.Lock()
	defer s.deviceMu.Unlock()
	return s.deviceStopped
}

func (s *Server) stopDeviceServing() error {
	s.deviceMu.Lock()
	defer s.deviceMu.Unlock()
	if s.deviceStopped {
		return s.deviceStopErr
	}
	s.deviceStopped = true
	s.ready.Set(compListeners, false, "设备接入已停止")
	for _, ln := range s.listeners {
		if err := ln.StopAccepting(); err != nil && s.deviceStopErr == nil {
			s.deviceStopErr = err
		}
	}
	if err := s.brk.Close(); err != nil && s.deviceStopErr == nil {
		s.deviceStopErr = err
	}
	for _, ln := range s.listeners {
		if err := ln.Close(); err != nil && s.deviceStopErr == nil {
			s.deviceStopErr = err
		}
	}
	// 许可最后撤，而且要等监听器的协程都收完（CLU-315）：DISCONNECT 与遗嘱都
	// 走服务入口，先撤就把它们一起拦了——MQTT 5 设备看到的是连接被掐断而不是
	// 0x8B，遗嘱则干脆不发，两样都不报错。
	if s.servicePermit != nil {
		s.servicePermit.revoke()
		s.ready.Set(compService, false, "设备服务许可已撤销")
	}
	return s.deviceStopErr
}

func (s *Server) quiesceExcludedNode(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.repl == nil {
		return errors.New("server: 排空缺少复制授权")
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return err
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
	if !record.ExcludedNodes[cluster.NodeID(s.mf.NodeID)] {
		return errors.New("server: 本节点未获复制的退役授权")
	}
	for _, state := range record.States {
		if state.Target != nil {
			return errPlacementBusy
		}
	}
	if err := s.handoffOfflineSubscriptions(ctx); err != nil {
		return err
	}
	return s.stopDeviceServing()
}

// 退役控制器独立于数据迁移：不可达节点的排空 RPC 或串行成员操作
// 不能占住分片推进循环。两者仍通过复制布局 CAS 与排除记录协调。
func (s *Server) runRetirementReconcile(ctx context.Context) {
	var pacer controlPacer
	readLayout := func() ([]byte, error) { return s.kv.Get(shardLayoutKey) }
	last := make(map[string]string)
	for {
		if !pacer.wait(ctx, readLayout) {
			return
		}
		raw, err := s.kv.Get(shardLayoutKey)
		if err != nil {
			continue
		}
		pacer.begin(raw)
		var record shardLayoutsRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			continue
		}
		active := false
		if s.repl.IsLeader() && (len(record.ExcludedNodes) != 0 || len(placementPolicy(record).Draining) != 0) {
			// 权威读取失败时不作任何完成推断，下一轮重新查询。
			readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
			members, _ := s.repl.ReadMembers(readCtx)
			readCancel()
			for _, member := range members {
				if !record.ExcludedNodes[member.ID] {
					if placementPolicy(record).Draining[member.ID] {
						active = true
						attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
						// Existing exclusion checks all data groups are stable and no
						// longer own this identity. A drain is not completion proof.
						_ = s.excludePlacementNode(attempt, member.ID)
						cancel()
					}
					continue
				}
				active = true
				attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
				err := s.finishNodeRetirement(attempt, member.ID)
				cancel()
				key := "retirement/" + string(member.ID)
				if err != nil {
					if last[key] != err.Error() {
						s.log.Warn("节点退役等待重试", "节点", member.ID, "错误", err)
					}
					last[key] = err.Error()
				} else {
					delete(last, key)
				}
			}
		}
		pacer.end(active)
	}
}

// Exclusion alone cannot prove that data replicas have completed migration.
func validateFencedRetirement(record shardLayoutsRecord, id cluster.NodeID) error {
	if id == "" || !record.ExcludedNodes[id] || record.FencedNodes[id] == 0 || len(record.States) == 0 {
		return errors.New("server: fenced retirement lacks authority")
	}
	for _, state := range record.States {
		if state.Target != nil {
			return errPlacementBusy
		}
		for _, replicas := range state.Current {
			if _, exists := replicas[id]; exists {
				return errors.New("server: fenced node still owns data replicas")
			}
		}
	}
	return nil
}

// Do not infer ownership/mesh fencing support merely from successful older
// read-only fence RPCs. Every surviving participant must explicitly support
// the complete retirement contract in this round.
func (s *Server) confirmFencedRetirementCapabilities(ctx context.Context, record shardLayoutsRecord) error {
	participants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return err
	}
	for _, name := range []string{"session", "shadow"} {
		state, exists := record.States[name]
		if !exists {
			continue
		}
		group := s.shards
		if name == "shadow" {
			group = s.shadowShards.Load()
		}
		if group == nil {
			return errors.New("server: retirement missing shard group")
		}
		agreement, err := group.NegotiateSourceFenceCapabilities(ctx, state, participants, record.FencedNodes)
		if err != nil {
			return err
		}
		if !slices.Contains(agreement.Common, fencedRetirementCapability) {
			return errors.New("server: retirement capability unavailable")
		}
		if err := group.PrepareSourceFenceAgreement(ctx, state, record.FencedNodes, agreement); err != nil {
			return err
		}
	}
	return nil
}
