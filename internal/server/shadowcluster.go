package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/shadow"
	"github.com/itmisx/open-iot-core/internal/store"
)

// 影子的跨节点路径（CLU-082 至 CLU-085、CLU-127）。
//
// 影子有**两条**路，分清在哪一条上再改：量小的走元数据组的复制日志，
// 配了 shadow_shards 的走各自的分片日志。后者多出两段——按分片找 leader
// 的转发，以及读不到本地副本时的远端读。
//
// 与会话分片的区别只有一处，但它决定了这里的形状：影子的结果不走状态机
// 的判定位，而是在事务提交后按 pending ID 逐条交付（MergeIgnoresResult），
// 所以它的二次合批可以超过 64 条。

const (
	shadowShardBase uint64 = 2
)

type shadowShardEnvelope struct {
	Source string                   `json:"source,omitempty"`
	Fence  *store.ShadowSourceFence `json:"fence,omitempty"`
	ID     string                   `json:"id,omitempty"`
	Raw    json.RawMessage          `json:"raw,omitempty"`
	Batch  []shadowShardEnvelope    `json:"batch,omitempty"`
}

type shadowRPCRead struct {
	Op     string `json:"op"`
	Thing  string `json:"thing"`
	Shadow string `json:"shadow,omitempty"`
}

type shadowRouteStats struct {
	remoteReads         atomic.Uint64
	remoteReadRPCs      atomic.Uint64
	remoteReadFallbacks atomic.Uint64
	remoteReadErrors    atomic.Uint64
	remoteWrites        atomic.Uint64
	remoteWriteErrors   atomic.Uint64
	writeReroutes       atomic.Uint64
}

type shadowRPCResponse struct {
	Result   *shadow.Result   `json:"result,omitempty"`
	Document *shadow.Document `json:"document,omitempty"`
	Names    []string         `json:"names,omitempty"`
	Found    bool             `json:"found,omitempty"`
	Domain   *shadow.Error    `json:"domain,omitempty"`
}

func decodeShadowRPCResponse(raw []byte) (shadowRPCResponse, error) {
	var resp shadowRPCResponse
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&resp); err != nil {
		return shadowRPCResponse{}, err
	}
	return resp, nil
}

func shadowRPCTimeout(ctx context.Context) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	timeout := 10 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
		if timeout <= 0 {
			return 0, context.DeadlineExceeded
		}
	}
	return timeout, nil
}

func decodeShadowShardEnvelopes(raw []byte) ([]shadowShardEnvelope, error) {
	var env shadowShardEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, err
	}
	if len(env.Batch) > 0 {
		if env.ID != "" || len(env.Raw) != 0 || env.Source != "" || env.Fence != nil || len(env.Batch) > shadowProposalBatchMax {
			return nil, errors.New("影子分片批命令格式无效")
		}
		for i := range env.Batch {
			if validateShadowShardLeaf(env.Batch[i].ID, env.Batch[i].Raw, env.Batch[i].Source, env.Batch[i].Fence) != nil || len(env.Batch[i].Batch) != 0 {
				return nil, errors.New("影子分片批命令含无效子命令")
			}
		}
		return env.Batch, nil
	}
	if validateShadowShardLeaf(env.ID, env.Raw, env.Source, env.Fence) != nil {
		return nil, errors.New("影子分片命令缺少 id/raw")
	}
	return []shadowShardEnvelope{env}, nil
}

const (
	shadowProposalBatchMax = 256
	// 条数上限之外再限编码前大小，理由与会话那一侧相同（见
	// sessionProposalBatchMaxBytes）：影子文档可以很大，装满 256 条之前
	// 就会先撞到 dragonboat 的提案上限。
	shadowProposalBatchMaxBytes = 1 << 20
)

// mergeShadowShardProposals 在 shard leader 上把多条影子写入合成一条日志。
//
// "攒到哪里为止"那段判定与会话共用 cluster.MergeProposals（CLU-199）；
// 这里只剩影子自己的线格式。两者的差别只有一处：影子的结果不走状态机的
// 判定位，而是由 ApplyBatch 在事务提交后按 pending ID 逐条交付
// （MergeIgnoresResult），所以它不需要单飞这一类。
func mergeShadowShardProposals(items [][]byte) ([]byte, []uint8, int, error) {
	if len(items) == 0 {
		return nil, nil, 0, errors.New("没有可合并的影子提案")
	}
	return cluster.MergeProposals(items, cluster.MergeLimits{
		MaxParts: shadowProposalBatchMax,
		MaxBytes: shadowProposalBatchMaxBytes,
	}, splitShadowProposal, joinShadowProposal)
}

// splitShadowProposal 解出一条输入里的子命令，子命令本身留作原始字节：
// 影子文档可达 KB 级，而 leader 在这条路径上只需要知道有几条、各自从哪
// 到哪。单条命令与已经合过的批都走同一个出口。
//
// 校验与 decodeShadowShardEnvelopes 必须是同一套：不合法的子命令只要进
// 了日志，apply 侧那一遍就会报错，而那条日志已经被多数派提交了——apply
// 报错等于这个节点停下来。所以这里宁可在提案前整批失败。
func splitShadowProposal(raw []byte) ([][]byte, bool, error) {
	env, err := decodeShadowRawEnvelope(raw)
	if err != nil {
		return nil, false, err
	}
	if len(env.Batch) == 0 {
		return [][]byte{raw}, false, nil
	}
	parts := make([][]byte, len(env.Batch))
	for i, part := range env.Batch {
		sub, serr := decodeShadowRawEnvelope(part)
		if serr != nil || len(sub.Batch) != 0 {
			return nil, false, errors.New("影子分片批命令含无效子命令")
		}
		parts[i] = part
	}
	return parts, false, nil
}

// decodeShadowRawEnvelope 只解一层，子命令留作原始字节。
func decodeShadowRawEnvelope(raw []byte) (shadowRawEnvelope, error) {
	var env shadowRawEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return shadowRawEnvelope{}, err
	}
	if len(env.Batch) > 0 {
		if env.ID != "" || len(env.Raw) != 0 || env.Source != "" || env.Fence != nil || len(env.Batch) > shadowProposalBatchMax {
			return shadowRawEnvelope{}, errors.New("影子分片批命令格式无效")
		}
		return env, nil
	}
	if validateShadowShardLeaf(env.ID, env.Raw, env.Source, env.Fence) != nil {
		return shadowRawEnvelope{}, errors.New("影子分片命令缺少 id/raw")
	}
	return env, nil
}

// shadowRawEnvelope 是 shadowShardEnvelope 的"只看一层"视图。
// 子命令留作原始字节，理由见 splitShadowProposal。
type shadowRawEnvelope struct {
	Source string                   `json:"source,omitempty"`
	Fence  *store.ShadowSourceFence `json:"fence,omitempty"`
	ID     string                   `json:"id,omitempty"`
	Raw    json.RawMessage          `json:"raw,omitempty"`
	Batch  []json.RawMessage        `json:"batch,omitempty"`
}

// joinShadowProposal 把子命令拼回一条批命令。
//
// 手拼而不是 json.Marshal：子命令已经是合法 JSON，走 Marshal 等于把它们
// 先解成结构再编回去，而这一段在 leader 的热路径上。
func joinShadowProposal(parts [][]byte) ([]byte, error) {
	total := 0
	for _, part := range parts {
		total += len(part) + 1
	}
	out := make([]byte, 0, total+16)
	out = append(out, `{"batch":[`...)
	for i, part := range parts {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, part...)
	}
	out = append(out, ']', '}')
	return out, nil
}

// startShadowShards 把新影子写入从单一 metadata 日志拆到配置数量的独立日志。
// 先保持 RF=all，使现有任意节点本地读与滚动升级语义不变；下一阶段再在
// 服务转发与远程读完成后切 RF=3，届时才减少每节点存储。
func (s *Server) startShadowShards(replicas map[cluster.NodeID]uint64) error {
	if s.shadowRepl == nil || s.shadows == nil {
		return errors.New("server: 影子分片启动前复制存储尚未装配")
	}
	count := s.cfg.Cluster.Replication.ShadowShards
	owns := func(shard uint64) func(string) bool {
		return func(thing string) bool {
			return thing != "" && cluster.ShardFor(shadowShardBase, count, thing) == shard
		}
	}
	g, err := s.repl.StartShardGroup(cluster.ShardOptions{
		State:           s.shardStates["shadow"],
		PlacementSource: func(ctx context.Context) (cluster.PlacementState, error) { return s.readPlacementState(ctx, "shadow") },
		ConfirmSourceFence: func(ctx context.Context, shard uint64, source cluster.NodeID, generation uint64) error {
			return s.confirmLocalSourceFence(ctx, shard, source, generation, s.shadows.ShadowSourceFenceGeneration)
		},
		ConfirmIngressFence:   s.confirmLocalIngressFence,
		PlacementCapabilities: s.placementServiceCapabilities,
		PlacementParticipants: s.placementServiceParticipants,
		PlacementOmissions: func(ctx context.Context, state cluster.PlacementState) (map[cluster.NodeID]uint64, error) {
			return s.placementRecoveryOmissions(ctx, "shadow", state)
		},
		PrepareDataAccessAuthorize: func(ctx context.Context, state cluster.PlacementState) error {
			return s.authorizePolicyGuard(ctx, "shadow", state, dataAccessCapability)
		},
		PrepareMetadataVotersAuthorize: func(ctx context.Context, state cluster.PlacementState) error {
			return s.authorizeMetadataVoterGuard(ctx, "shadow", state)
		},
		PlacementAuthorize: func(ctx context.Context, state cluster.PlacementState) error {
			return s.authorizePlacement(ctx, "shadow", state)
		},
		PrepareReplica: func(shard, replica uint64, fresh bool) error {
			return s.shadows.PrepareShadowReplica(shard, replica, fresh, owns(shard))
		},
		Layout: s.shardLayouts["shadow"],
		Base:   shadowShardBase, Count: count,
		LayoutName: "shadow-layout.json", Label: "影子",
		ReplicationFactor: int(s.cfg.Cluster.Replication.ShadowReplicationFactor),
		Replicas:          replicas, Peers: s.replPeers,
		Bootstrap: s.cfg.Node.Mode == config.ModeBootstrap,
		ApplyBatch: func(shard uint64, ents []cluster.ShardEntry) error {
			batch := make([]store.ShadowEntry, 0, len(ents))
			ids := make([]string, 0, len(ents))
			for i := range ents {
				envs, err := decodeShadowShardEnvelopes(ents[i].Data)
				if err != nil {
					return fmt.Errorf("server: 影子分片命令损坏: %w", err)
				}
				for _, env := range envs {
					ids = append(ids, env.ID)
					batch = append(batch, store.ShadowEntry{Index: ents[i].Index, Data: env.Raw, Source: env.Source, Fence: env.Fence})
				}
			}
			if err := s.shadows.ApplyShadowBatch(shard, batch, owns(shard)); err != nil {
				return err
			}
			// ApplyShadowBatch 返回时事务已经提交；绝不能提前唤醒请求方。
			for i := range batch {
				s.shadowRepl.DeliverCommitted(ids[i], batch[i].Result, batch[i].Err)
			}
			return nil
		},
		AppliedIndex: s.shadows.ShadowAppliedIndex,
		SnapshotTo: func(shard uint64, w io.Writer) error {
			return s.shadows.SnapshotShadowShard(shard, owns(shard), w)
		},
		RestoreFrom: func(shard uint64, r io.Reader) error {
			return s.shadows.RestoreShadowShard(shard, owns(shard), r)
		},
		MergeProposals: mergeShadowShardProposals,
		MergeMaxItems:  shadowProposalBatchMax,
		// 影子结果由ApplyBatch在事务提交后按pending ID逐条交付，不使用
		// 状态机的uint64结果位图，所以二级合批可以安全超过会话的64条上限。
		MergeIgnoresResult: true,
	})
	if err != nil {
		return fmt.Errorf("server: 启动影子分区组失败: %w", err)
	}
	s.repl.SetShadowHandlersWithSource(s.handleShadowWriteRPC, s.handleShadowReadRPC)
	if err := s.shadowSvc.UsePartitionerAndActivate(g, func() error {
		// 服务写锁将旧 metadata 路径与新分片路径隔开：
		// 裁剪事务提交后才切路由，避免旧路径又在非本地分片写回一条。
		if s.cfg.Cluster.Replication.ShadowReplicationFactor != 0 && (s.shardStates["shadow"] == nil || s.shardStates["shadow"].Generation == 1) {
			deleted, already, err := s.shadows.PruneNonLocal(
				g.PlacementFingerprint(), g.HasLocalReplicaBytes)
			if err != nil {
				return fmt.Errorf("server: 裁剪非本地影子失败: %w", err)
			}
			s.log.Info("影子历史数据裁剪完成", "删除", deleted, "已执行", already)
		}
		s.shadowShards.Store(g)
		return nil
	}); err != nil {
		_ = g.Close()
		s.shadowShards.Store(nil)
		return err
	}
	rf := s.cfg.Cluster.Replication.ShadowReplicationFactor
	if rf == 0 {
		rf = uint64(len(replicas))
	}
	s.log.Info("影子分区组已启动", "分片数", g.ShardCount(), "副本因子", rf)
	return nil
}

func (s *Server) handleShadowWriteRPC(source cluster.NodeID, raw []byte) ([]byte, error) {
	if source == "" {
		return nil, errors.New("server: 影子转发缺少认证来源")
	}
	if !s.deviceServiceAllowed() {
		return json.Marshal(shadowRPCResponse{Domain: errShadowServiceUnavailable})
	}
	cmd, err := shadow.DecodeCommand(raw)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(s.bgCtx, 10*time.Second)
	defer cancel()
	res, err := s.shadowRepl.Apply(context.WithValue(ctx, shadowServiceOriginKey{}, source), cmd)
	resp := shadowRPCResponse{Result: res}
	if err != nil {
		var domain *shadow.Error
		if !errors.As(err, &domain) {
			return nil, err
		}
		resp.Domain = domain
	}
	return json.Marshal(resp)
}

func (s *Server) handleShadowReadRPC(raw []byte) ([]byte, error) {
	if !s.deviceServiceAllowed() {
		return json.Marshal(shadowRPCResponse{Domain: errShadowServiceUnavailable})
	}
	var req shadowRPCRead
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(s.bgCtx, 10*time.Second)
	defer cancel()
	timeout, err := shadowRPCTimeout(ctx)
	if err != nil {
		return nil, err
	}
	shards := s.shadowShards.Load()
	if shards == nil {
		return nil, errors.New("server: 影子分片未启动")
	}
	if err := shards.Barrier(req.Thing, timeout); err != nil {
		return nil, err
	}
	resp := shadowRPCResponse{}
	switch req.Op {
	case "get":
		resp.Document, resp.Found = s.shadows.Get(req.Thing, req.Shadow)
	case "list":
		resp.Names = s.shadows.List(req.Thing)
	default:
		return nil, errors.New("server: 未知影子读操作")
	}
	return json.Marshal(resp)
}

// applyForwardedShadow 对“可严格证明未发送”的那一种失败重新寻址后重发。
//
// 判据只有 cluster.ErrRequestUnsent：它由提交前的 leader 复查与
// dragonboat 明确 dropped 的提案产出，命令没有进入任何日志。普通的
// leader 均衡（分片就绪后立刻发生一次）必然让缓存里的 leader 过期，
// 于是均衡窗口里的第一条影子写此前**必定**失败一次——而会话那条路
// 早就在 proposeAfterLeaderChange 里重新寻址了，两条数据面入口对同一
// 个错误的处置不该不一样。超时与 ErrNoQuorum 结果不确定，一律原样
// 返回：重放它们就是重复写。预算仍是调用方的那一份；budget 用尽时
// 返回最后那个“未发送”，不要换成 ctx 的超时——后者会把“确定没写”
// 降级成“不知道有没有写”。
func (s *Server) applyForwardedShadow(ctx context.Context, _ cluster.NodeID,
	cmd shadow.Command,
) (*shadow.Result, error) {
	return retryUnsentShadowWrite(ctx, &s.shadowRoute.writeReroutes, func() (*shadow.Result, error) {
		return s.applyForwardedShadowOnce(ctx, cmd)
	})
}

func retryUnsentShadowWrite(ctx context.Context, reroutes *atomic.Uint64,
	attempt func() (*shadow.Result, error),
) (*shadow.Result, error) {
	for {
		result, err := attempt()
		if !errors.Is(err, cluster.ErrRequestUnsent) {
			return result, err
		}
		if waitErr := sleepWithin(ctx, 10*time.Millisecond); waitErr != nil {
			return nil, err
		}
		reroutes.Add(1)
	}
}

func (s *Server) applyForwardedShadowOnce(ctx context.Context,
	cmd shadow.Command,
) (*shadow.Result, error) {
	if !s.deviceServiceAllowed() {
		return nil, errShadowServiceUnavailable
	}
	shards := s.shadowShards.Load()
	if shards == nil {
		return nil, errors.New("server: 影子分片未启动")
	}
	leader, err := resolveShadowWriteLeader(ctx, func() (cluster.NodeID, bool) {
		return shards.LeaderNode(cmd.Thing)
	})
	if err != nil {
		return nil, err
	}
	// 只有本节点就是 leader 时才走本地 Apply。旧路径只判断“有本地副本”，
	// 因而接入落在 follower 时会先把提案转给 leader，leader 已提交后还要
	// 同步等这个 follower 的本地状态机追平；共享盘或 follower 短暂停顿会把
	// 极少数 accepted 拖到客户端超时，而写其实早已成功。
	//
	// 非 leader 直接转发完整影子写并使用 leader 状态机算出的结果。读路径
	// 本来就先做 Barrier，所以不需要拿 accepted 充当本地 follower 已追平的
	// 屏障；复制与持久化语义不变，也没有重试歧义写。
	if leader == cluster.NodeID(s.mf.NodeID) {
		result, err := s.shadowRepl.Apply(ctx, cmd)
		if errors.Is(err, cluster.ErrRequestUnsent) {
			// 本副本刚把领导权交出去。缓存不清掉，下一轮会原地再试
			// 同一个身份，直到预算耗尽。
			shards.ForgetLeader(cmd.Thing, leader)
		}
		return result, err
	}
	raw, err := shadow.EncodeCommand(cmd)
	if err != nil {
		return nil, err
	}
	response, err := s.repl.ForwardShadowWrite(leader, raw)
	s.shadowRoute.remoteWrites.Add(1)
	if err != nil {
		shards.ForgetLeader(cmd.Thing, leader)
		s.shadowRoute.remoteWriteErrors.Add(1)
		return nil, err
	}
	resp, err := decodeShadowRPCResponse(response)
	if err != nil {
		s.shadowRoute.remoteWriteErrors.Add(1)
		return nil, err
	}
	if resp.Domain != nil {
		return nil, resp.Domain
	}
	if resp.Result == nil {
		s.shadowRoute.remoteWriteErrors.Add(1)
		return nil, errors.New("server: 影子写应答缺少结果")
	}
	return resp.Result, nil
}

// sleepWithin 把一次退避压在调用方预算之内：预算用尽时返回它的错误，
// 由调用方决定把哪个错误交出去，而不是在这里替它改写语义。
func sleepWithin(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// 此处只等待寻址，尚未编码或提交命令；目标路由切换时可能短暂查不到
// leader。预算沿用原请求，不能把这个重试用于已发送或结果不确定的写入。
func resolveShadowWriteLeader(ctx context.Context, resolve func() (cluster.NodeID, bool)) (cluster.NodeID, error) {
	timeout, err := shadowRPCTimeout(ctx)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if leader, ready := resolve(); ready && leader != "" {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			return leader, nil
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Server) localShadowGet(ctx context.Context, thing, name string) (*shadow.Document, bool, error) {
	if !s.deviceServiceAllowed() {
		return nil, false, errShadowServiceUnavailable
	}
	shards := s.shadowShards.Load()
	if shards == nil {
		doc, ok := s.shadows.Get(thing, name)
		return doc, ok, nil
	}
	timeout, err := shadowRPCTimeout(ctx)
	if err != nil {
		return nil, false, err
	}
	if !shards.HasLocalReplica(thing) {
		resp, err := s.forwardShadowRead(ctx, thing, name, "get")
		return resp.Document, resp.Found, err
	}
	if err := shards.Barrier(thing, timeout); err != nil {
		return nil, false, err
	}
	doc, ok := s.shadows.Get(thing, name)
	return doc, ok, nil
}

func (s *Server) localShadowList(ctx context.Context, thing string) ([]string, error) {
	if !s.deviceServiceAllowed() {
		return nil, errShadowServiceUnavailable
	}
	shards := s.shadowShards.Load()
	if shards == nil {
		return s.shadows.List(thing), nil
	}
	timeout, err := shadowRPCTimeout(ctx)
	if err != nil {
		return nil, err
	}
	if !shards.HasLocalReplica(thing) {
		resp, err := s.forwardShadowRead(ctx, thing, "", "list")
		return resp.Names, err
	}
	if err := shards.Barrier(thing, timeout); err != nil {
		return nil, err
	}
	return s.shadows.List(thing), nil
}

func (s *Server) forwardShadowRead(ctx context.Context, thing, name, op string) (shadowRPCResponse, error) {
	shards := s.shadowShards.Load()
	if shards == nil {
		return shadowRPCResponse{}, errors.New("server: 影子分片未启动")
	}
	if shards.HasLocalReplica(thing) {
		if op == "get" {
			doc, found, err := s.localShadowGet(ctx, thing, name)
			return shadowRPCResponse{Document: doc, Found: found}, err
		}
		names, err := s.localShadowList(ctx, thing)
		return shadowRPCResponse{Names: names}, err
	}
	raw, err := json.Marshal(shadowRPCRead{Op: op, Thing: thing, Shadow: name})
	if err != nil {
		return shadowRPCResponse{}, err
	}
	s.shadowRoute.remoteReads.Add(1)
	return s.tryShadowRead(shards.ReplicaNodes(thing), raw, s.repl.ForwardShadowRead)
}

func (s *Server) tryShadowRead(nodes []cluster.NodeID, raw []byte,
	forward func(cluster.NodeID, []byte) ([]byte, error),
) (shadowRPCResponse, error) {
	var lastErr error
	for i, node := range nodes {
		if i > 0 {
			s.shadowRoute.remoteReadFallbacks.Add(1)
		}
		s.shadowRoute.remoteReadRPCs.Add(1)
		response, rerr := forward(node, raw)
		if rerr != nil {
			lastErr = rerr
			continue
		}
		resp, rerr := decodeShadowRPCResponse(response)
		if rerr != nil {
			lastErr = rerr
			continue
		}
		if resp.Domain != nil {
			lastErr = resp.Domain
			continue
		}
		return resp, nil
	}
	if lastErr == nil {
		lastErr = cluster.ErrNotMember
	}
	s.shadowRoute.remoteReadErrors.Add(1)
	return shadowRPCResponse{}, lastErr
}

func (s *Server) forwardShadowGet(ctx context.Context, _ cluster.NodeID,
	thing, name string,
) (*shadow.Document, bool, error) {
	resp, err := s.forwardShadowRead(ctx, thing, name, "get")
	return resp.Document, resp.Found, err
}

func (s *Server) forwardShadowList(ctx context.Context, _ cluster.NodeID,
	thing string,
) ([]string, error) {
	resp, err := s.forwardShadowRead(ctx, thing, "", "list")
	return resp.Names, err
}

// buildShadowStore 按节点模式装出影子存储。
//
// 集群下影子命令走**同一条**元数据复制日志：各节点在 apply 阶段用同一份
// shadow.ApplyCommand 算出同样的版本号。没选"按分区转发"是因为分区要有
// 副本就得每分区一个 raft 组，而单副本分区在归属节点永久故障时直接丢影子,
// 违反 SHDW-070。
func (s *Server) buildShadowStore(local shadow.Store) (shadow.Store, error) {
	if s.replStore == nil {
		return local, nil
	}
	rs, err := shadow.NewReplicatedStore(local, shadowLog{s: s}, s.mf.NodeID)
	if err != nil {
		return nil, err
	}
	s.shadowRepl = rs
	return rs, nil
}

// shadowLog 把影子命令装进元数据命令里提交。
//
// 共用一条日志而不是另开一个组：两条日志之间没有顺序关系，而影子的
// 幂等键要和元数据的在同一个状态机里判重。
type shadowLog struct{ s *Server }

type shadowServiceOriginKey struct{}

func (l shadowLog) AppendShadow(ctx context.Context, id string, raw []byte) error {
	origin := l.s.mf.NodeID
	if source, ok := ctx.Value(shadowServiceOriginKey{}).(cluster.NodeID); ok && source != "" {
		origin = string(source)
	}
	if shadowShards := l.s.shadowShards.Load(); shadowShards != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		cmd, err := shadow.DecodeCommand(raw)
		if err != nil {
			return err
		}
		env, err := json.Marshal(shadowShardEnvelope{ID: id, Raw: raw, Source: origin})
		if err != nil {
			return err
		}
		if _, err := shadowShards.Propose(cmd.Thing, env); err != nil {
			return err
		}
		// 提案可能直达远端 leader；SyncPropose 返回不代表发起节点的本地副本
		// 已经 apply。直接等本地状态机提交事务时交付 pending 结果，避免每条
		// 写再做一次 ReadIndex/Barrier，同时保持 accepted 前已经本地落盘。
		return l.s.shadowRepl.WaitCommitted(ctx, id)
	}
	guarded, err := stampShadowServiceOrigin(raw, origin)
	if err != nil {
		return err
	}
	_, err = l.s.replStore.Apply(ctx, meta.Command{
		ID:     id,
		Kind:   meta.CmdNop,
		Shadow: guarded,
	})
	return err
}

// applyShadowCommand 在 apply 阶段把影子命令作用到本节点。
//
// 它由 meta 的状态机在每个节点上调用(包括 leader 自己):影子的版本号
// 必须由各节点算出同样的值，所以计算只能发生在 apply 之后，不能在提交之前。
func (s *Server) applyShadowCommand(id string, raw []byte) error {
	if s.shadowRepl == nil {
		return errors.New("server: 影子复制未装配")
	}
	return s.shadowRepl.ApplyCommitted(id, raw)
}

func (s *Server) applyShadowCommandTx(id string, raw []byte, tx meta.Transaction) (func(), error) {
	if s.shadowRepl == nil || s.shadows == nil {
		return nil, errors.New("server: 影子复制未装配")
	}
	return s.shadowRepl.ApplyCommittedTx(id, raw, func(cmd shadow.Command) (*shadow.Result, error) {
		if err := checkShadowServiceOrigin(tx, raw); err != nil {
			return nil, err
		}
		return s.shadows.ApplyTx(tx, cmd)
	})
}

// ---------- mesh 分发与通告（CLU-075 至 CLU-080） ----------

func validateShadowShardLeaf(id string, raw []byte, source string, fence *store.ShadowSourceFence) error {
	if id == "" {
		return errors.New("影子分片命令缺少 ID")
	}
	if fence != nil {
		if fence.Source == "" || fence.Generation == 0 || len(raw) != 0 || source != "" {
			return errors.New("影子分片围栏格式无效")
		}
		return nil
	}
	if len(raw) == 0 {
		return errors.New("影子分片命令缺少 raw")
	}
	return nil
}
