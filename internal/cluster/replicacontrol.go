package cluster

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
)

// 控制请求只携带布局指纹及目标身份，不接受远端提供的地址/放置表。
// 相同代数但不同内容同样拒绝；请求丢响应后由控制器重新读取实际状态。
type replicaControlRequest struct {
	Protocol        string `json:"protocol"`
	Operation       string `json:"operation"`
	Generation      uint64 `json:"generation"`
	Digest          string `json:"digest"`
	Replica         uint64 `json:"replica"`
	Source          string `json:"source,omitempty"`
	FenceGeneration uint64 `json:"fenceGeneration,omitempty"`
}

// 此标识固定身份分配、HRW v1 和路由交接语义。改变这些语义必须更换
// 标识并协调升级，不能仅靠相同 JSON 字段猜测对端行为兼容。
const placementControlProtocol = "openiot-placement-control-v1"

func placementDigest(state PlacementState) (string, error) {
	if err := state.Validate(); err != nil {
		return "", err
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func (s *ShardGroup) handleReplicaControl(ctx context.Context, shard uint64, raw []byte) error {
	if len(raw) > 1024 {
		return errors.New("cluster: 副本控制请求过大")
	}
	var req replicaControlRequest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return errors.New("cluster: 副本控制请求含多余内容")
	}
	if req.Protocol != placementControlProtocol {
		return errors.New("cluster: 不兼容的副本迁移控制协议")
	}
	if (req.Operation != "prepare-data-access" && req.Operation != "prepare-metadata-voters" && req.Operation != "migration-source-fence" && req.Operation != "prepare-source-fence" && req.Operation != "ingress-fence" && req.Operation != "source-fence" && req.Operation != "prepare" && req.Operation != "capabilities" && req.Operation != "compatible" && req.Operation != "start" && req.Operation != "barrier" && req.Operation != "ready" && req.Operation != "route" && req.Operation != "settled" && req.Operation != "retire") || req.Generation == 0 || (req.Replica == 0 && req.Operation != "prepare-data-access" && req.Operation != "prepare-metadata-voters" && req.Operation != "migration-source-fence" && req.Operation != "prepare-source-fence" && req.Operation != "ingress-fence" && req.Operation != "source-fence" && req.Operation != "prepare" && req.Operation != "capabilities" && req.Operation != "compatible" && req.Operation != "route" && req.Operation != "settled" && req.Operation != "retire") || len(req.Digest) != 64 {
		return errors.New("cluster: 无效的副本控制请求")
	}
	if req.Operation == "migration-source-fence" || req.Operation == "source-fence" || req.Operation == "ingress-fence" || req.Operation == "prepare-source-fence" {
		if req.Source == "" || len(req.Source) > 256 || req.FenceGeneration == 0 || req.Replica != 0 {
			return errors.New("cluster: invalid source fence confirmation")
		}
	} else if req.Source != "" || req.FenceGeneration != 0 {
		return errors.New("cluster: unexpected source fence fields")
	}
	if s.replicaOptions == nil || s.replicaOptions.PlacementSource == nil || s.transport == nil {
		return errors.New("cluster: 缺少复制布局权威读取器")
	}
	state, err := s.replicaOptions.PlacementSource(ctx)
	if err != nil {
		return err
	}
	digest, err := placementDigest(state)
	if err != nil {
		return err
	}
	if state.Base != s.shardBase() || state.Count != s.count || state.Generation != req.Generation || digest != req.Digest {
		return errors.New("cluster: 副本控制请求布局已过期或不一致")
	}
	if req.Operation == "prepare-data-access" {
		return s.prepareDataAccessLayout(ctx, state)
	}
	if req.Operation == "prepare-metadata-voters" {
		return s.prepareMetadataVoterLayout(ctx, state)
	}
	if req.Operation == "prepare-source-fence" {
		if s.replicaOptions.ConfirmIngressFence == nil {
			return errors.New("cluster: missing fence preparation authority")
		}
		if err := s.replicaOptions.ConfirmIngressFence(ctx, NodeID(req.Source), req.FenceGeneration); err != nil {
			return err
		}
		return s.preparePlacementLayout(state)
	}
	if req.Operation == "ingress-fence" {
		if s.replicaOptions.ConfirmIngressFence == nil {
			return errors.New("cluster: missing ingress fence verifier")
		}
		return s.replicaOptions.ConfirmIngressFence(ctx, NodeID(req.Source), req.FenceGeneration)
	}
	if req.Operation == "source-fence" || req.Operation == "migration-source-fence" {
		if (req.Operation == "source-fence" && state.Target != nil) || s.replicaOptions.ConfirmSourceFence == nil {
			return errors.New("cluster: source fence confirmation unavailable during migration")
		}
		if req.Operation == "migration-source-fence" {
			if err := validateMigrationFenceTarget(state, NodeID(req.Source)); err != nil {
				return err
			}
		}
		barrier := s.LocalLeaderBarrier
		if req.Operation == "migration-source-fence" {
			barrier = s.runningLeaderBarrier
		}
		if err := barrier(ctx, shard); err != nil {
			return err
		}
		if err := s.replicaOptions.ConfirmSourceFence(ctx, shard, NodeID(req.Source), req.FenceGeneration); err != nil {
			return err
		}
		return barrier(ctx, shard)
	}
	if req.Operation == "compatible" || req.Operation == "capabilities" {
		return nil
	}
	if err := s.authorizePlacementAction(ctx, state); err != nil {
		return err
	}
	if req.Operation == "prepare" {
		return s.preparePlacementLayout(state)
	}
	if req.Operation == "route" {
		return s.installTargetRouting(ctx, state)
	}
	local := s.transport.id
	matches := func(layout map[uint64]map[NodeID]PlacementReplica) bool {
		r, ok := layout[shard][local]
		return ok && r.ID == req.Replica
	}
	if req.Operation == "retire" {
		if !matches(state.Current) && !matches(state.Abandoned) {
			return ErrNotMember
		}
		return s.retireReplica(ctx, state, shard, req.Replica)
	}
	if req.Operation == "start" {
		if !matches(state.Target) {
			return ErrNotMember
		}
		return s.ensureTargetReplica(ctx, state, shard)
	}
	if req.Operation == "settled" {
		if !matches(state.Target) {
			return ErrNotMember
		}
		return s.targetReplicaSettled(ctx, state, shard, req.Replica)
	}
	if req.Operation == "ready" {
		if !matches(state.Target) {
			return ErrNotMember
		}
		return s.targetReplicaReady(ctx, state, shard, req.Replica)
	}
	if !matches(state.Current) && !matches(state.Target) {
		return ErrNotMember
	}
	return s.replicaBarrier(ctx, shard, req.Replica)
}

func (g *TLSGroup) controlReplica(ctx context.Context, to NodeID, state PlacementState, shard, replica uint64, operation string) error {
	_, err := g.exchangeReplicaControl(ctx, to, state, shard, replica, operation)
	return err
}

func (g *TLSGroup) exchangeReplicaControl(ctx context.Context, to NodeID, state PlacementState, shard, replica uint64, operation string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	digest, err := placementDigest(state)
	if err != nil {
		return nil, err
	}
	return g.exchangeReplicaControlRequest(ctx, to, state, shard, replicaControlRequest{Protocol: placementControlProtocol, Operation: operation, Generation: state.Generation, Digest: digest, Replica: replica})
}

func (g *TLSGroup) exchangeReplicaControlRequest(ctx context.Context, to NodeID, state PlacementState, shard uint64, request replicaControlRequest) ([]byte, error) {
	// 不应答的对端在这里被发现，调用方因此可以把整套动作的预算放宽（CLU-318）。
	ctx, cancel := context.WithTimeout(ctx, placementTaskTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	if to == g.id {
		shards := g.shardGroup(shard)
		if shards == nil {
			return nil, ErrNotMember
		}
		if g.draining.Load() {
			return nil, ErrDraining
		}
		return shards.replicaControlResponse(ctx, shard, raw)
	}
	// 分片 leader 不一定是接纳新节点的元数据 leader，可能尚无该节点的
	// TLS 地址缓存。迁移布局已经复制并校验，优先使用其中的身份地址；
	// 对端仍按 to 校验证书，并独立读取权威布局核对请求指纹。
	addr := ""
	for _, placement := range []map[uint64]map[NodeID]PlacementReplica{state.Target, state.Current, state.Abandoned} {
		for _, replicas := range placement {
			if replica, ok := replicas[to]; ok {
				addr = replica.Address
				break
			}
		}
		if addr != "" {
			break
		}
	}
	if addr == "" {
		addr = g.addrOf(to)
	}
	if addr == "" {
		return nil, ErrNotMember
	}
	pc, err := g.dialOwn(to, addr)
	if err != nil {
		return nil, err
	}
	defer pc.close()
	// 控制面低频独立连接，取消时只关本次连接，不打断设备提案。
	stop := context.AfterFunc(ctx, pc.close)
	defer stop()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resp, err := pc.exchange(&wireMsg{Kind: wireReplicaControlKind, From: string(g.id), Shard: shard, Data: raw}, g.reqTO)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	return resp.Data, errFromWire(resp)
}

// stepPlacementShard 把复制意图、本地生命周期、跨节点屏障与 Raft 成员
// 变更接成一轮；仍由调用方负责后台重试和最终路由交接。每轮重新校验
// 元数据权威，不能让已过期的内存计划继续修改成员表。
func (s *ShardGroup) stepPlacementShard(ctx context.Context, state PlacementState, shard uint64, handoff migrationHandoffCheck) (replicaMigrationProgress, error) {
	var zero replicaMigrationProgress
	if s.replicaOptions == nil || s.replicaOptions.PlacementSource == nil || s.transport == nil {
		return zero, errors.New("cluster: 迁移控制器未装配")
	}
	authoritative, err := s.replicaOptions.PlacementSource(ctx)
	if err != nil {
		return zero, err
	}
	want, err := placementDigest(state)
	if err != nil {
		return zero, err
	}
	actual, err := placementDigest(authoritative)
	if err != nil {
		return zero, err
	}
	if want != actual || state.Base != s.shardBase() || state.Count != s.count {
		return zero, errors.New("cluster: 迁移意图已过期")
	}
	if err := s.authorizePlacementAction(ctx, state); err != nil {
		return zero, err
	}
	plans, err := state.migrations()
	if err != nil {
		return zero, err
	}
	var plan *replicaMigration
	for i := range plans {
		if plans[i].Shard == shard {
			plan = &plans[i]
			break
		}
	}
	if plan == nil {
		return zero, errors.New("cluster: 分片没有在途迁移")
	}
	for node, replica := range state.Target[shard] {
		if old, ok := state.Current[shard][node]; ok && old.ID == replica.ID {
			continue
		}
		if err := s.transport.controlReplica(ctx, node, state, shard, replica.ID, "start"); err != nil {
			return zero, err
		}
	}
	raft := dragonReplicaMigration{nh: s.nh, probe: func(ctx context.Context, shard, replica uint64) error {
		for node, r := range state.Target[shard] {
			if r.ID == replica {
				return s.transport.controlReplica(ctx, node, state, shard, replica, "barrier")
			}
		}
		return ErrNotMember
	}}
	progress, err := stepReplicaMigration(ctx, *plan, raft, handoff)
	if !state.RoutingTarget && progress.Step == migrationHandoff && errors.Is(err, errMigrationHandoff) {
		leader, _, ready, leaderErr := s.nh.GetLeaderID(shard)
		if leaderErr != nil {
			return progress, leaderErr
		}
		if _, retained := plan.To[leader]; ready && !retained {
			// 目标路由不再认识旧 leader，必须先把领导权交给已追平的
			// 目标副本，否则发布路由到删除旧 leader 之间无法寻址写入。
			for _, target := range sortedReplicaIDs(plan.To) {
				if barrierErr := raft.Barrier(ctx, shard, target); barrierErr != nil {
					return progress, barrierErr
				}
			}
			if transferErr := s.nh.RequestLeaderTransfer(shard, sortedReplicaIDs(plan.To)[0]); transferErr != nil {
				return progress, transferErr
			}
		}
	}
	return progress, err
}

// ReplicaProgress 是本节点作为分片 leader 执行的一轮结果，不是完成承诺。
type ReplicaProgress struct {
	Shard   uint64
	Step    string
	Replica uint64
	Error   string
}

// HasMigrationLeader 只读实际运行副本的领导权，不依赖可能仍指向Current
// 的服务路由。无leader的节点无需主动发起整组协商，但仍响应其他节点检查。
// 此结果只用于减少空轮次，真正变更前仍逐片检查leader及权威布局。
func (s *ShardGroup) HasMigrationLeader() bool {
	s.lifecycleMu.Lock()
	running := make(map[uint64]uint64, len(s.runningReplicas))
	for shard, replica := range s.runningReplicas {
		running[shard] = replica
	}
	closed := s.lifecycleClosed
	s.lifecycleMu.Unlock()
	if closed || s.nh == nil {
		return false
	}
	for shard, replica := range running {
		leader, _, ready, err := s.nh.GetLeaderID(shard)
		if err == nil && ready && replica != 0 && leader == replica {
			return true
		}
	}
	return false
}

// AdvanceReplicas 由各节点周期调用，只有真实分片 leader 推进该分片。
// leader 更换后新节点从成员表继续；失败不回滚，下一轮再读权威状态。
// 每轮先验证全体新旧数据节点理解同一协议与布局，再执行副本变更。
func (s *ShardGroup) AdvanceReplicas(ctx context.Context, state PlacementState) []ReplicaProgress {
	if state.Target == nil {
		return nil
	}
	if err := s.ConfirmPlacementCompatibility(ctx, state); err != nil {
		return []ReplicaProgress{{Shard: state.Base, Step: "compatibility", Error: err.Error()}}
	}
	if s.count == 0 {
		return nil
	}
	// 分片拥有独立Raft日志；一个慢分片不应串行耗尽其他分片的预算。
	// 每分片每轮仍至多一次成员变更，worker有界，结果按轮转顺序收集。
	start := (s.reconcileCursor.Add(1) - 1) % s.count
	observed := make([]*ReplicaProgress, s.count)
	var advances []func(context.Context) error
	for offset := uint64(0); offset < s.count; offset++ {
		shard := s.shardBase() + (start+offset)%s.count
		advances = append(advances, func(ctx context.Context) error {
			s.lifecycleMu.Lock()
			local := s.runningReplicas[shard]
			closed := s.lifecycleClosed
			s.lifecycleMu.Unlock()
			if closed || local == 0 {
				return nil
			}
			leader, _, ready, err := s.nh.GetLeaderID(shard)
			if err != nil || !ready || leader != local {
				return nil
			}
			var handoff migrationHandoffCheck
			if state.RoutingTarget {
				handoff = func(ctx context.Context, _ replicaMigration) error { return s.ConfirmRouting(ctx, state) }
			}
			progress, err := s.stepPlacementShard(ctx, state, shard, handoff)
			result := &ReplicaProgress{Shard: shard, Step: string(progress.Step), Replica: progress.Replica}
			if err != nil {
				result.Error = err.Error()
			}
			observed[offset] = result
			// 一片失败不取消其他独立日志；共享截止时间仍约束整轮。
			return nil
		})
	}
	// 一片的一步是一整套：逐个目标读屏障、向全部节点重新确认路由、再改成员。
	// 给整套套上单项期限，慢机器上每次都停在删除之前，下一轮又从头确认。
	// 期限在它内部的每次对端请求与 Raft 操作上，这里只受整轮预算约束。
	_ = runPlacementTasksWithin(ctx, 0, advances)
	var results []ReplicaProgress
	for _, result := range observed {
		if result != nil {
			results = append(results, *result)
		}
	}
	return results
}

// ConfirmPlacementCompatibility 不缓存成功结果：重启或升级后的参与节点必须
// 再次确认。它只是本轮协议预检查，不等于持久化能力协商或在途操作围栏。
func (s *ShardGroup) ConfirmPlacementCompatibility(ctx context.Context, state PlacementState) error {
	if s.transport == nil {
		return errors.New("cluster: 迁移协议检查缺少传输层")
	}
	omitted, err := s.placementOmissions(ctx, state)
	if err != nil {
		return err
	}
	var checks []func(context.Context) error
	if err := confirmPlacementParticipants(ctx, state, func(_ context.Context, node NodeID) error {
		if omitted[node] == 0 {
			checks = append(checks, func(ctx context.Context) error {
				if err := s.transport.controlReplica(ctx, node, state, state.Base, 0, "compatible"); err != nil {
					return fmt.Errorf("cluster: 节点 %s 迁移协议预检查失败: %w", node, err)
				}
				return nil
			})
		}
		return nil
	}); err != nil {
		return err
	}
	return runPlacementTasks(ctx, checks)
}

func confirmPlacementParticipants(ctx context.Context, state PlacementState, check func(context.Context, NodeID) error) error {
	if err := state.Validate(); err != nil {
		return err
	}
	nodes := map[NodeID]bool{}
	for _, layout := range []map[uint64]map[NodeID]PlacementReplica{state.Current, state.Target, state.Abandoned} {
		for _, replicas := range layout {
			for node := range replicas {
				nodes[node] = true
			}
		}
	}
	ordered := make([]NodeID, 0, len(nodes))
	for node := range nodes {
		ordered = append(ordered, node)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	for _, node := range ordered {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := check(ctx, node); err != nil {
			return fmt.Errorf("cluster: 节点 %s 迁移协议预检查失败: %w", node, err)
		}
	}
	return nil
}
