package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/store"
)

// 围栏意图由元数据日志授权，安装由各分片的实际 leader 负责。
// 仅已提交永久围栏的身份可退出专用围栏准备协商。普通迁移仍要求全体参与者。
func (s *Server) reconcileShadowSourceFences(ctx context.Context) error {
	return s.reconcileSourceFences(ctx, "shadow", s.shadowShards.Load(), shadowSourceFenceCapability,
		s.shadows.ShadowSourceFenceGeneration, func(shard uint64, source string, generation uint64) ([]byte, error) {
			return json.Marshal(shadowShardEnvelope{
				ID:    fmt.Sprintf("shadow-fence/%d/%s/%d", shard, source, generation),
				Fence: &store.ShadowSourceFence{Source: source, Generation: generation},
			})
		})
}

// 仅声明会话持久数据的日志围栏，不声明内存 Claim 或 socket 排空。
func (s *Server) reconcileSessionSourceFences(ctx context.Context) error {
	return s.reconcileSourceFences(ctx, "session", s.shards, sessionSourceFenceCapability,
		s.sessionLocal.SessionSourceFenceGeneration, func(_ uint64, source string, generation uint64) ([]byte, error) {
			return store.EncodeSessionSourceFence(source, generation)
		})
}

func (s *Server) reconcileSourceFences(ctx context.Context, name string, group *cluster.ShardGroup, capability string,
	installedGeneration func(uint64, string) (uint64, error), encode func(uint64, string, uint64) ([]byte, error)) error {
	if group == nil || s.repl == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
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
	if len(record.FencedNodes) == 0 {
		return nil
	}
	state, ok := record.States[name]
	if !ok {
		return errors.New("server: 数据围栏缺少布局")
	}
	pending := false
	for shard := state.Base; shard < state.Base+state.Count; shard++ {
		if err := group.LocalLeaderBarrier(ctx, shard); err != nil {
			if errors.Is(err, cluster.ErrNotLeader) {
				continue
			}
			return err
		}
		for source, generation := range record.FencedNodes {
			installed, err := installedGeneration(shard, string(source))
			if err != nil {
				return err
			}
			pending = pending || installed < generation
		}
	}
	// 元数据 leader 即使不承载影子分片，也必须能保存全组能力证据，
	// 否则 bounded-RF 下各数据 leader 会永远等不到授权。
	if !pending && !s.repl.IsLeader() {
		// A fenced replica may win a later election or restart with all fences
		// installed. Leadership evacuation must not depend on new log entries.
		_, err := group.BalanceLeadersExcluding(record.FencedNodes)
		return err
	}
	participantsBefore, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return err
	}
	survivor := false
	for _, node := range participantsBefore {
		survivor = survivor || record.FencedNodes[node] == 0
	}
	var agreement cluster.PlacementAgreement
	if survivor {
		agreement, err = group.NegotiateSourceFenceCapabilities(ctx, state, participantsBefore, record.FencedNodes)
	} else {
		agreement, err = group.NegotiatePlacementCapabilities(ctx, state)
	}
	if err != nil {
		return err
	}
	if !slices.Contains(agreement.Common, capability) {
		return errors.New("server: 数据围栏缺少协议能力")
	}
	saved := record.Agreements[name]
	if survivor {
		if err := agreement.ValidateSourceFenceFor(state, record.FencedNodes); err != nil {
			return err
		}
		saved = record.FenceAgreements[name]
	}
	if !reflect.DeepEqual(saved, agreement) {
		if !s.repl.IsLeader() {
			return cluster.ErrNotLeader
		}
		var after []byte
		if survivor {
			if record.FenceAgreements == nil {
				record.FenceAgreements = map[string]cluster.PlacementAgreement{}
			}
			record.FenceAgreements[name] = agreement
			after, err = json.Marshal(record)
		} else {
			after, err = planPlacementAgreement(raw, name, agreement)
		}
		if err != nil {
			return err
		}
		if err := s.commitPlacementIntent(ctx, raw, after); err != nil {
			return err
		}
		return errors.New("server: 数据围栏能力已保存，等待重新读取")
	}
	if survivor {
		err = group.PrepareSourceFenceAgreement(ctx, state, record.FencedNodes, agreement)
	} else {
		err = group.PreparePlacementAgreement(ctx, state, agreement)
	}
	if err != nil {
		return err
	}
	// 不把前一轮或准备期间已改变的布局/成员证据用于新的控制写入。
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return err
	}
	current, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, raw) {
		return errors.New("server: 围栏安装期间布局已变化")
	}
	participants, err := s.placementServiceParticipants(ctx)
	if err != nil {
		return err
	}
	if !slices.Equal(participants, participantsBefore) {
		return errors.New("server: 围栏安装期间成员已变化")
	}
	sources := make([]cluster.NodeID, 0, len(record.FencedNodes))
	for source := range record.FencedNodes {
		sources = append(sources, source)
	}
	sort.Slice(sources, func(i, j int) bool { return sources[i] < sources[j] })
	for shard := state.Base; shard < state.Base+state.Count; shard++ {
		if err := group.LocalLeaderBarrier(ctx, shard); err != nil {
			if errors.Is(err, cluster.ErrNotLeader) {
				continue
			}
			return err
		}
		for _, source := range sources {
			generation := record.FencedNodes[source]
			installed, err := installedGeneration(shard, string(source))
			if err != nil {
				return err
			}
			if installed >= generation {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			command, err := encode(shard, string(source), generation)
			if err != nil {
				return err
			}
			// 单次提案，不在结果不确定时换节点重发。后续轮次先经本地屏障
			// 读取已提交代数；该控制条目只取 max，重复安装不产生业务副作用。
			if _, err := group.ProposeShard(shard, command); err != nil {
				return err
			}
		}
	}
	_, err = group.BalanceLeadersExcluding(record.FencedNodes)
	return err
}

// Readiness balancing must use the same committed fence view as the installer.
// A missing/corrupt view cannot authorize transferring leadership back to a
// potentially fenced node. This only plans Raft leadership, never service rights.
func (s *Server) balanceServiceLeaders(group *cluster.ShardGroup) (int, error) {
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return 0, err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return 0, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return 0, err
	}
	// 就绪抖动不能按旧路由把领导权交回待迁出副本。迁移控制器
	// 已负责追平后交接；普通均衡须等该组完成布局提交。
	name := "session"
	if group == s.shadowShards.Load() {
		name = "shadow"
	}
	if record.States[name].Target != nil {
		return 0, nil
	}
	return group.BalanceLeadersExcluding(record.FencedNodes)
}
