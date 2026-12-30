package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/store"
)

var shardLayoutKey = store.Key(store.PrefixSystem, "cluster-shard-layout-v1")

type shardLayoutsRecord struct {
	DataAccess          *dataAccessRecord                 `json:"data_access,omitempty"`
	MetadataVoterPolicy *metadataVoterPolicyRecord        `json:"metadata_voter_policy,omitempty"`
	PlacementPolicy     *placementPolicyRecord            `json:"placement_policy,omitempty"`
	FenceReplacements   map[cluster.NodeID]cluster.NodeID `json:"fence_replacements,omitempty"`
	MetadataIdentities  map[cluster.NodeID]uint64         `json:"metadata_identities,omitempty"`
	// FenceAgreements are observational only: stale records are allowed, but
	// every use requires fresh negotiation and exact current-record checks.
	RecoveryAgreements map[string]placementRecoveryAgreement `json:"recovery_agreements,omitempty"`
	FenceAgreements    map[string]cluster.PlacementAgreement `json:"fence_agreements,omitempty"`
	Agreements         map[string]cluster.PlacementAgreement `json:"agreements,omitempty"`
	FenceGeneration    uint64                                `json:"fence_generation,omitempty"`
	FencedNodes        map[cluster.NodeID]uint64             `json:"fenced_nodes,omitempty"`
	ExcludedNodes      map[cluster.NodeID]bool               `json:"excluded_nodes,omitempty"`
	MetadataVoterLimit uint64                                `json:"metadata_voter_limit,omitempty"`
	Version            int                                   `json:"version"`
	Groups             map[string]*cluster.ShardLayout       `json:"groups"`
	States             map[string]cluster.PlacementState     `json:"states,omitempty"`
}

// sharedLayout 是最近一次校验通过的布局记录，按原文匹配。
type sharedLayout struct {
	raw    []byte
	record shardLayoutsRecord
}

// sharedLayoutRecord 返回校验过的布局记录，原文没变就不重新解析（CLU-325）。
//
// 成员身份反查与服务许可续约每个周期都要读它，而布局几乎不变。权威性不受影响：
// 原文仍由调用方每次从冷层取，这里只省掉对同一份字节的重复解析。
// 返回值由多个协程共用，**只许读**；要改就自己解析一份。
func (s *Server) sharedLayoutRecord(raw []byte) (*shardLayoutsRecord, error) {
	if cached := s.sharedLayout.Load(); cached != nil && bytes.Equal(cached.raw, raw) {
		return &cached.record, nil
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	fresh := &sharedLayout{raw: bytes.Clone(raw)}
	if err := json.Unmarshal(raw, &fresh.record); err != nil {
		return nil, err
	}
	s.sharedLayout.Store(fresh)
	return &fresh.record, nil
}

func decodeShardLayouts(raw []byte) (map[string]*cluster.ShardLayout, error) {
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	if (record.Version != 1 && record.Version != 2 && record.Version != 3 && record.Version != 4 && record.Version != 5 && record.Version != 6) || record.Groups["session"] == nil || len(record.Groups) > 2 {
		return nil, errors.New("server: 无效的复制分片布局")
	}
	if record.Version < 5 && record.MetadataVoterPolicy != nil {
		return nil, errors.New("server: metadata voter policy requires record version 5")
	}
	if record.Version == 5 && record.MetadataVoterPolicy == nil {
		return nil, errors.New("server: missing metadata voter policy")
	}
	if record.MetadataVoterPolicy != nil {
		if err := validateMetadataVoterPolicy(*record.MetadataVoterPolicy, record); err != nil {
			return nil, err
		}
	}
	if record.Version < 6 && record.DataAccess != nil {
		return nil, errors.New("server: data access admission requires record version 6")
	}
	if record.Version >= 6 {
		if err := validateDataAccess(record.DataAccess, record); err != nil {
			return nil, err
		}
	}
	if err := validatePlacementPolicy(record); err != nil {
		return nil, err
	}
	if err := validateMetadataIdentities(record); err != nil {
		return nil, err
	}
	if err := validateNodeFences(record); err != nil {
		return nil, err
	}
	for name, agreement := range record.Agreements {
		state, ok := record.States[name]
		if !ok {
			return nil, errors.New("server: 能力协商缺少对应布局")
		}
		if err := agreement.ValidateFor(state); err != nil {
			return nil, err
		}
	}
	for id, excluded := range record.ExcludedNodes {
		if id == "" || !excluded {
			return nil, errors.New("server: 无效的退役节点放置排除记录")
		}
	}
	for name, layout := range record.Groups {
		if (name != "session" && name != "shadow") || layout == nil {
			return nil, errors.New("server: 未知分片布局类别")
		}
		if err := layout.Validate(); err != nil {
			return nil, err
		}
		if name == "session" && layout.Base != 16 {
			return nil, errors.New("server: 会话布局起始号不符")
		}
		if name == "shadow" && (layout.Base != shadowShardBase || layout.Base+layout.Count > 16) {
			return nil, errors.New("server: 影子布局与会话区间冲突")
		}
	}
	if record.Version == 1 && (len(record.States) != 0 || record.MetadataVoterLimit != 0 || len(record.ExcludedNodes) != 0) {
		return nil, errors.New("server: 初始布局版本不能携带动态状态")
	}
	if record.Version >= 2 {
		if len(record.States) != len(record.Groups) {
			return nil, errors.New("server: 复制布局缺少分片身份状态")
		}
		for name, layout := range record.Groups {
			state, ok := record.States[name]
			if !ok {
				return nil, errors.New("server: 复制布局缺少分片身份状态")
			}
			if err := state.Validate(); err != nil {
				return nil, err
			}
			for _, placement := range []map[uint64]map[cluster.NodeID]cluster.PlacementReplica{state.Current, state.Target, state.Abandoned} {
				for _, members := range placement {
					for id := range members {
						if record.ExcludedNodes[id] {
							return nil, errors.New("server: 已排除节点仍在数据放置中")
						}
					}
				}
			}
			// 首代必须与升级来源完全一致；后续代从逐分片状态恢复。
			initial, err := cluster.InitialPlacementState(*layout)
			if err != nil {
				return nil, err
			}
			if state.Base != layout.Base || state.Count != layout.Count || (state.Generation == 1 && !reflect.DeepEqual(state, initial)) {
				return nil, errors.New("server: 逐分片状态与初始布局范围或首代身份不符")
			}
		}
	}
	return record.Groups, nil
}

func encodeInitialPlacementStates(groups map[string]*cluster.ShardLayout) ([]byte, error) {
	states := make(map[string]cluster.PlacementState, len(groups))
	for name, layout := range groups {
		state, err := cluster.InitialPlacementState(*layout)
		if err != nil {
			return nil, err
		}
		states[name] = state
	}
	return json.Marshal(shardLayoutsRecord{Version: 2, Groups: groups, States: states, MetadataIdentities: groups["session"].Replicas})
}

func (s *Server) initialShardLayouts(replicas map[cluster.NodeID]uint64) ([]byte, error) {
	rep := s.cfg.Cluster.Replication
	session, err := cluster.InitialShardLayout(s.replDir, "session-layout.json", 16,
		rep.SessionShards, int(rep.SessionReplicationFactor), replicas, s.replPeers)
	if err != nil {
		return nil, err
	}
	groups := map[string]*cluster.ShardLayout{"session": &session}
	if rep.ShadowShards != 0 {
		shadow, err := cluster.InitialShardLayout(s.replDir, "shadow-layout.json", shadowShardBase,
			rep.ShadowShards, int(rep.ShadowReplicationFactor), replicas, s.replPeers)
		if err != nil {
			return nil, err
		}
		groups["shadow"] = &shadow
	}
	raw, err := encodeInitialPlacementStates(groups)
	if err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	record.MetadataVoterLimit = rep.MetadataVoterLimit
	return json.Marshal(record)
}

// loadShardLayouts 只由 bootstrap 身份播种；join 的配置可能只有它自己，
// 即使它当选元数据 leader，也不能把那份配置当成集群初始布局。
// 日志中已有记录时完全以其为准，本地守卫由分片启动逐个核对。
func (s *Server) loadShardLayouts(ctx context.Context, replicas map[cluster.NodeID]uint64) error {
	for {
		raw, err := s.kv.Get(shardLayoutKey)
		if err == nil {
			layouts, err := decodeShardLayouts(raw)
			if err != nil {
				return fmt.Errorf("server: 复制分片布局损坏: %w", err)
			}
			if (layouts["shadow"] != nil) != (s.cfg.Cluster.Replication.ShadowShards != 0) {
				return errors.New("server: 影子分片开关与复制布局不符，须协调迁移")
			}
			var record shardLayoutsRecord
			if err := json.Unmarshal(raw, &record); err != nil {
				return err
			}
			if record.FencedNodes[cluster.NodeID(s.mf.NodeID)] != 0 && s.servicePermit != nil {
				s.servicePermit.revoke()
			}
			if record.ExcludedNodes[cluster.NodeID(s.mf.NodeID)] {
				// 保留控制通道，让协调者能够在崩溃恢复后重新取得排空确认。
				// 复制布局已验证本节点不再承载任何数据副本，设备面永久关闭。
				if err := s.stopDeviceServing(); err != nil {
					return err
				}
			}
			if record.Version == 1 {
				candidate, err := encodeInitialPlacementStates(layouts)
				if err != nil {
					return err
				}
				// 从已复制的旧布局派生身份，绝不使用本地 join 配置。
				sum := sha256.Sum256(raw)
				_, err = s.store.Apply(ctx, meta.Command{
					ID: "shard-layout-identities-" + hex.EncodeToString(sum[:]), Kind: meta.CmdCompareRecord,
					Condition: &meta.RecordCondition{Exists: true, Value: raw},
					Records:   []meta.RecordOp{{Key: shardLayoutKey, Value: candidate}},
				})
				if err != nil {
					return err
				}
				continue
			}
			if configured := s.cfg.Cluster.Replication.MetadataVoterLimit; configured != 0 && configured != record.MetadataVoterLimit {
				return errors.New("server: 元数据投票上限与复制策略不符，不能通过本地配置修改")
			}
			s.shardStates = make(map[string]*cluster.PlacementState, len(record.States))
			for name, state := range record.States {
				s.shardStates[name] = &state
			}
			s.shardLayouts = layouts
			return nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		if s.cfg.Node.Mode == config.ModeBootstrap {
			candidate, err := s.initialShardLayouts(replicas)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(candidate)
			_, err = s.store.Apply(ctx, meta.Command{
				ID: "shard-layout-seed-" + hex.EncodeToString(sum[:]), Kind: meta.CmdCompareRecord,
				Condition: &meta.RecordCondition{Exists: false},
				Records:   []meta.RecordOp{{Key: shardLayoutKey, Value: candidate}},
			})
			if err != nil {
				return err
			}
			// Apply 只确认日志已应用；另一个播种者可能先赢，重新读权威记录。
			continue
		}
		s.ready.Set(compShards, false, "等待 bootstrap 节点提交分区组布局")
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(replicationRetryInterval):
		}
	}
}

func (s *Server) startDataShards(ctx context.Context) error {
	replicas := make(map[cluster.NodeID]uint64, len(s.cfg.Cluster.Replication.Replicas))
	for id, replica := range s.cfg.Cluster.Replication.Replicas {
		replicas[cluster.NodeID(id)] = replica
	}
	if err := s.loadShardLayouts(ctx, replicas); err != nil {
		return err
	}
	if err := s.startSessionShards(replicas); err != nil {
		return err
	}
	assigned := false
	serving := s.shardStates["session"].Current
	if s.shardStates["session"].RoutingTarget {
		serving = s.shardStates["session"].Target
	}
	for _, members := range serving {
		if _, ok := members[cluster.NodeID(s.mf.NodeID)]; ok {
			assigned = true
			break
		}
	}
	if !assigned {
		s.ready.Set(compShards, false, "分区组复制布局尚未向本节点分配副本，等待数据面迁移")
	}
	if s.shardLayouts["shadow"] != nil {
		return s.startShadowShards(replicas)
	}
	return nil
}

// readPlacementState 是迁移 RPC 的权威来源；先追平元数据，拒绝请求方以
// 旧副本本地视图重放已过期的启动操作。目标内容永远从复制冷层读取。
func (s *Server) readPlacementState(ctx context.Context, group string) (cluster.PlacementState, error) {
	if err := ctx.Err(); err != nil {
		return cluster.PlacementState{}, err
	}
	timeout := 10 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		if left := time.Until(deadline); left < timeout {
			timeout = left
		}
	}
	if timeout <= 0 {
		return cluster.PlacementState{}, context.DeadlineExceeded
	}
	if s.repl == nil {
		return cluster.PlacementState{}, errors.New("server: 迁移布局读取缺少元数据复制组")
	}
	if err := s.repl.Barrier(timeout); err != nil {
		return cluster.PlacementState{}, err
	}
	if err := ctx.Err(); err != nil {
		return cluster.PlacementState{}, err
	}
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return cluster.PlacementState{}, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return cluster.PlacementState{}, err
	}
	state, ok := record.States[group]
	layout := record.Groups[group]
	if (record.Version != 2 && record.Version != 3 && record.Version != 4 && record.Version != 5 && record.Version != 6) || !ok || layout == nil || state.Base != layout.Base || state.Count != layout.Count {
		return cluster.PlacementState{}, errors.New("server: 迁移缺少有效的逐分片布局状态")
	}
	return state, state.Validate()
}
