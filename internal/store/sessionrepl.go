package store

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/session"
)

// 会话的组内复制（CLU-111 至 CLU-117）。
//
// 这一层解决的是两件在单节点上不存在的事：设备连到另一个节点时会话还
// 在不在，以及节点死掉之后它的离线队列还在不在。v0.3 之前两者的答案都
// 是「不在」——会话与队列只落在接入它的那个节点的盘上。
//
// 做法是把会话的四种写入（save / delete / enqueue / take）提进会话分片
// 的复制日志，由每个节点的状态机各自应用一遍。副本因子等于节点数，
// 所以每个节点都有全量——**读仍然是本地读**，这是契约 05 的硬要求
// （连接路径不得发 RPC），也是选"不分放置"的全部理由。
//
// 持久会话在途和在线积压现在随确认前检查点复制。消息速率会带来
// 相应的复制写入成本，不能沿用此前只在连接关闭时落盘的吞吐基准。
//
// 本文件只有**提案侧**：线格式在 sessionwire.go，状态机侧在
// sessionapply.go。

// SessionProposer 是会话分片组在本包这一侧的样子。
//
// 只声明用得到的两个方法，而不是直接依赖 cluster.ShardGroup：本包是
// 存储层，它不该知道共识库的存在（LANG-015 把共识库关在 cluster 与
// raftstore 两个包里）。
type SessionProposer interface {
	// Propose 提交一条命令到 clientId 所属的分片，返回状态机的判定值。
	Propose(clientID string, data []byte) (uint64, error)
	// ProposeShard 提交一条命令到指定分片。
	ProposeShard(shard uint64, data []byte) (uint64, error)
	// ShardOf 回报某个 clientId 所属的分片号。
	ShardOf(clientID string) uint64
	// ShardIDs 返回全部分片号。
	ShardIDs() []uint64
}

// remoteSessionReader 是 RF<节点数时由 cluster.ShardGroup 提供的读路径。
// 单元测试里的轻量 proposer 不必实现它；当前 RF=all 时 HasLocalReplica
// 恒为真，因此生产路径也不会多一次 RPC。
type remoteSessionReader interface {
	HasLocalReplica(clientID string) bool
	ReadSession(clientID string) ([]byte, bool, error)
}

type claimedSessionReader interface {
	TakeClaimedSession(clientID string, epoch cluster.Epoch) (
		data []byte, found, cached bool, err error,
	)
}

// ReplicatedSessionStore 是会话的集群实现：写入走复制日志，读取走本地。
//
// 读不经过共识是刻意的（契约 05）：CONNECT 时要读会话，而那条路径上
// 不许发 RPC。能这么做是因为副本因子等于节点数——每个节点都有全量。
// 代价是跨节点的生效窗口等于一次复制往返，不是零：设备从 A 断开立刻
// 连到 B，B 有可能还没应用 A 的最后一次 Save。契约 01 的 epoch 围栏
// 保证的是"旧的不覆盖新的"，不是"新的立刻看得见旧的"。
type ReplicatedSessionStore struct {
	local *SessionStore
	prop  SessionProposer

	batchMu               sync.Mutex
	batch                 map[uint64]*sessionProposalLane
	reqFree               []*sessionProposalRequest
	proposalBackpressured uint64
	proposalQueued        int
	proposalActive        int
	proposalPeakQueued    int
	proposalPeakActive    int
}

// SessionProposalQueueStats 是 Access 侧会话提案 pipeline 的有界快照。
// 它与 ShardGroup 的 Raft 指标分开：这里回答请求是否仍堵在用户态队列，
// 后者回答真正进入共识的日志数与耗时。
type SessionProposalQueueStats struct {
	Backpressured       uint64
	Queued              int
	InFlight            int
	InFlightBatches     int
	PeakQueued          int
	PeakInFlightBatches int
	CachedRequests      int
	CachedBatches       int
}

func (r *ReplicatedSessionStore) ProposalQueueStats() SessionProposalQueueStats {
	r.batchMu.Lock()
	st := SessionProposalQueueStats{
		Backpressured:       r.proposalBackpressured,
		Queued:              r.proposalQueued,
		InFlightBatches:     r.proposalActive,
		PeakQueued:          r.proposalPeakQueued,
		PeakInFlightBatches: r.proposalPeakActive,
		CachedRequests:      len(r.reqFree),
	}
	for _, lane := range r.batch {
		st.InFlight += len(lane.inFlight)
		st.CachedBatches += len(lane.batchFree)
	}
	r.batchMu.Unlock()
	return st
}

type sessionProposalResult struct {
	stale bool
	err   error
}

type sessionProposalRequest struct {
	clientID string
	data     []byte
	queued   time.Time
	done     chan sessionProposalResult
}

type sessionProposalLane struct {
	running  bool
	active   int
	pending  []*sessionProposalRequest
	inFlight map[string]struct{}
	// scratch 与 pending 交换，筛选一批时不再每轮分配 remain。
	scratch []*sessionProposalRequest
	// seen 每条 lane 复用；每批清空，不延长 clientId 字符串生命。
	seen map[string]struct{}
	// batchFree 的上限等于并行提案上限，避免一次重连风暴永久保留
	// 大量临时指针数组。
	batchFree []*sessionProposalBatch
}

type sessionProposalBatch struct {
	requests []*sessionProposalRequest
}

// NewReplicatedSessionStore 包装一个本地会话存储。
func NewReplicatedSessionStore(local *SessionStore, prop SessionProposer,
) *ReplicatedSessionStore {
	return &ReplicatedSessionStore{
		local: local, prop: prop, batch: make(map[uint64]*sessionProposalLane),
	}
}

var _ session.Store = (*ReplicatedSessionStore)(nil)

// Local 返回底层的本地存储，供状态机与启动期统计使用。
func (r *ReplicatedSessionStore) Local() *SessionStore { return r.local }

// Load 优先从本地副本读，无本地副本时读取远端。快照可能随后变化；
// 恢复写入由 SaveResumed 在应用时比较检查点，过时快照会被拒绝。
func (r *ReplicatedSessionStore) Load(ctx context.Context, clientID string,
) (*session.State, bool, error) {
	if reader, ok := r.prop.(remoteSessionReader); ok && !reader.HasLocalReplica(clientID) {
		raw, found, err := reader.ReadSession(clientID)
		return decodeLoadedReplica(clientID, raw, found, err)
	}
	return r.local.Load(ctx, clientID)
}

// LoadClaimed 优先消费 ownership Claim RPC 顺带返回的一次性快照。
// 没有预读结果时退回 Load，故它是纯性能优化，不改变故障与重试语义。
func (r *ReplicatedSessionStore) LoadClaimed(ctx context.Context, clientID string,
	epoch cluster.Epoch,
) (*session.State, bool, error) {
	reader, remote := r.prop.(remoteSessionReader)
	if !remote || reader.HasLocalReplica(clientID) {
		return r.local.Load(ctx, clientID)
	}
	if claimed, ok := r.prop.(claimedSessionReader); ok {
		raw, found, cached, err := claimed.TakeClaimedSession(clientID, epoch)
		if cached {
			return decodeLoadedReplica(clientID, raw, found, err)
		}
	}
	return r.Load(ctx, clientID)
}

func decodeLoadedReplica(clientID string, raw []byte, found bool, err error) (
	*session.State, bool, error,
) {
	if err != nil || !found {
		return nil, found, err
	}
	snap, err := decodeReplicaSnapshot(clientID, raw)
	if err != nil {
		return nil, false, err
	}
	if snap.State != nil {
		snap.State.Queued = snap.Queue
	}
	return snap.State, snap.State != nil, nil
}

// Save 把会话状态提进复制日志。
func (r *ReplicatedSessionStore) Save(_ context.Context, st *session.State) error {
	if st == nil || st.ClientID == "" {
		return errors.New("store: 会话缺少 clientId")
	}
	data, err := r.encodeSessionCommand(&sessionCmd{
		Op: sessionOpSave, ClientID: st.ClientID, State: st,
	})
	if err != nil {
		return err
	}
	return r.propose(st.ClientID, data)
}

// Replace atomically replaces a persistent session in one shard proposal.
func (r *ReplicatedSessionStore) Replace(_ context.Context, st *session.State) error {
	if st == nil || st.ClientID == "" {
		return errors.New("store: 会话缺少 clientId")
	}
	data, err := r.encodeSessionCommand(&sessionCmd{
		Op: sessionOpReplace, ClientID: st.ClientID, State: st,
	})
	if err != nil {
		return err
	}
	return r.propose(st.ClientID, data)
}

// Delete 把删除提进复制日志。
func (r *ReplicatedSessionStore) Delete(_ context.Context, clientID string,
	e cluster.Epoch,
) error {
	data, err := r.encodeSessionCommand(&sessionCmd{
		Op: sessionOpDelete, ClientID: clientID, Epoch: e,
	})
	if err != nil {
		return err
	}
	return r.propose(clientID, data)
}

// Expire 把过期清理按分片各提一条进复制日志。
//
// 每个分片各一条，而不是一条扫全库（CLU-114，理由见 expireOps）。
//
// 每个节点的清理协程都会提这一轮，于是同一轮在集群里有「节点数乘分片
// 数」条命令。没有去重是刻意的：去重要么要选一个节点来做（那就得知道
// 谁是 leader，而分片的 leader 各不相同），要么要一把分布式锁。重复的
// 代价很小——后到的命令扫到的已经是清理后的状态，算出零个写入。
//
// 返回的条数是本节点这一轮各分片清掉的总数。中途失败时返回已清掉的
// 条数与那个错误：清理是幂等的，下一轮会把剩下的补上。
func (r *ReplicatedSessionStore) Expire(ctx context.Context, nowUnixMs int64) (int, error) {
	total := 0
	for _, shard := range r.prop.ShardIDs() {
		data, err := r.encodeSessionCommand(&sessionCmd{
			Op: sessionOpExpire, NowMs: nowUnixMs,
		})
		if err != nil {
			return total, err
		}
		n, perr := r.proposeAbandonable(ctx, shard, data)
		if perr != nil {
			return total, perr
		}
		total += int(n)
	}
	return total, nil
}

// proposeAbandonable 提案，但 ctx 取消后不再等结果（CLU-326）。
//
// 只给过期清理用：没有多数派时一次提案要等满期限，节点关闭会被它拖住。放弃的是
// 等待而不是命令，它可能仍会提交，所以只有幂等且没人依赖结果的命令才能这样做。
// 不在分片组里统一取消：同一条路上还有对端转来的离线消息，取消就是丢消息。
func (r *ReplicatedSessionStore) proposeAbandonable(ctx context.Context, shard uint64, data []byte) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	type result struct {
		n   uint64
		err error
	}
	done := make(chan result, 1)
	go func() {
		n, err := r.prop.ProposeShard(shard, data)
		done <- result{n, err}
	}()
	select {
	case res := <-done:
		return res.n, res.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// AppendQueued 把入队提进复制日志。
func (r *ReplicatedSessionStore) AppendQueued(clientID string, m session.QueuedMsg) error {
	data, err := r.encodeSessionCommand(&sessionCmd{
		Op: sessionOpEnqueue, ClientID: clientID, Msg: &m,
	})
	if err != nil {
		return err
	}
	return r.propose(clientID, data)
}

// TakeQueued 读出离线队列，再把"删到第 N 条"提进复制日志。
//
// 先读后提案，而不是让状态机把取出的消息回给提案方：状态机的返回值
// 只有一个 uint64，而且把整批消息塞进去等于让它们再过一遍复制层。
// 本地已经有全量（副本因子等于节点数），直接读即可。
//
// 顺序是"读、提案、返回"。提案失败时不返回任何消息——队列仍在盘上，
// 下次重连再补发。反过来（先返回再提案）会在提案失败时把消息投出去
// 却没删，下次重连重投一遍。
func (r *ReplicatedSessionStore) TakeQueued(clientID string) ([]session.QueuedMsg, error) {
	var msgs []session.QueuedMsg
	var upTo uint64
	var err error
	if reader, ok := r.prop.(remoteSessionReader); ok && !reader.HasLocalReplica(clientID) {
		var raw []byte
		var found bool
		raw, found, err = reader.ReadSession(clientID)
		if err == nil && found {
			var snap sessionReplicaSnapshot
			snap, err = decodeReplicaSnapshot(clientID, raw)
			if err == nil {
				msgs, upTo = snap.Queue, snap.QueueUpTo
			}
		}
	} else {
		msgs, upTo, err = r.local.PeekQueued(clientID)
	}
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return nil, nil
	}
	data, eerr := r.encodeSessionCommand(&sessionCmd{
		Op: sessionOpTake, ClientID: clientID, UpTo: upTo,
	})
	if eerr != nil {
		return nil, eerr
	}
	if perr := r.propose(clientID, data); perr != nil {
		return nil, perr
	}
	return msgs, nil
}

func (r *ReplicatedSessionStore) propose(clientID string, data []byte) error {
	shard := r.prop.ShardOf(clientID)
	r.batchMu.Lock()
	var req *sessionProposalRequest
	if n := len(r.reqFree); n > 0 {
		req = r.reqFree[n-1]
		r.reqFree = r.reqFree[:n-1]
	} else {
		req = &sessionProposalRequest{done: make(chan sessionProposalResult, 1)}
	}
	// propose 是同步等待：收到 done 之前调用方不会改写 data，
	// 所以无需再把已编码命令复制一遍。
	req.clientID, req.data, req.queued = clientID, data, time.Now()
	lane := r.batch[shard]
	if lane == nil {
		lane = &sessionProposalLane{inFlight: make(map[string]struct{})}
		r.batch[shard] = lane
	}
	lane.pending = append(lane.pending, req)
	r.proposalQueued++
	if r.proposalQueued > r.proposalPeakQueued {
		r.proposalPeakQueued = r.proposalQueued
	}
	if lane.active >= sessionProposalConcurrentMax {
		r.proposalBackpressured++
	}
	if !lane.running {
		lane.running = true
		go r.runProposalLane(shard, lane)
	}
	r.batchMu.Unlock()
	result := <-req.done
	req.clientID, req.data, req.queued = "", nil, time.Time{}
	r.batchMu.Lock()
	if len(r.reqFree) < sessionProposalRequestCacheMax {
		r.reqFree = append(r.reqFree, req)
	}
	r.batchMu.Unlock()
	if result.err != nil {
		return result.err
	}
	if result.stale {
		return cluster.ErrStaleEpoch
	}
	return nil
}

// runProposalLane 将同一分片短时间内到达的写入合成一次
// SyncPropose，并把少量互不相关的批次并行交给 Dragonboat。每批一个
// clientId 最多一条，且同 clientId 在前一批完成前不会进入下一批；否则
// pipeline 的完成乱序会破坏同设备的 Save/Take/Enqueue 顺序。
func (r *ReplicatedSessionStore) runProposalLane(shard uint64, lane *sessionProposalLane) {
	for {
		time.Sleep(sessionProposalBatchDelay)
		r.batchMu.Lock()
		if len(lane.pending) == 0 {
			if lane.active == 0 {
				lane.running = false
				if cap(lane.pending) > sessionProposalSliceCacheMax {
					lane.pending = nil
				}
				if cap(lane.scratch) > sessionProposalSliceCacheMax {
					lane.scratch = nil
				}
				r.batchMu.Unlock()
				return
			}
			r.batchMu.Unlock()
			continue
		}
		batch, dispatch := selectSessionProposalBatch(lane, time.Now())
		if dispatch {
			r.proposalQueued -= len(batch.requests)
			r.proposalActive++
			if r.proposalActive > r.proposalPeakActive {
				r.proposalPeakActive = r.proposalActive
			}
		}
		r.batchMu.Unlock()
		if dispatch {
			go r.finishProposalBatch(shard, lane, batch)
		}
	}
}

// selectSessionProposalBatch 在 batchMu 下选出一批可并行的请求。
// now 可注入，既让尾批等待边界可测，也避免测试依赖调度时序。
func selectSessionProposalBatch(lane *sessionProposalLane, now time.Time) (
	*sessionProposalBatch, bool,
) {
	if len(lane.pending) == 0 || lane.active >= sessionProposalConcurrentMax {
		return nil, false
	}
	batch := lane.takeBatch()
	// remain 必须用与 pending 不同的底层数组；就地 append 会覆盖 range
	// 尚未读到的请求。scratch 在两个独立数组间交换。
	pending := lane.pending
	remain := lane.scratch[:0]
	seen := lane.seen
	if seen == nil {
		seen = make(map[string]struct{}, sessionAccessProposalBatchMax)
		lane.seen = seen
	}
	batchBytes := 0
	for _, req := range pending {
		_, duplicate := seen[req.clientID]
		_, blocked := lane.inFlight[req.clientID]
		fitsBytes := len(batch.requests) == 0 ||
			batchBytes+len(req.data) <= sessionProposalBatchMaxBytes
		if len(batch.requests) < sessionAccessProposalBatchMax && !duplicate && !blocked && fitsBytes {
			seen[req.clientID] = struct{}{}
			batch.requests = append(batch.requests, req)
			batchBytes += len(req.data)
		} else {
			remain = append(remain, req)
		}
	}
	if len(batch.requests) == 0 || (lane.active > 0 &&
		len(batch.requests) < sessionProposalConcurrentMin &&
		now.Sub(batch.requests[0].queued) < sessionProposalMaxWait) {
		clear(remain)
		clear(seen)
		lane.putBatch(batch)
		return nil, false
	}
	lane.pending = remain
	for id := range seen {
		lane.inFlight[id] = struct{}{}
	}
	clear(pending)
	lane.scratch = pending[:0]
	clear(seen)
	lane.active++
	return batch, true
}

func (lane *sessionProposalLane) takeBatch() *sessionProposalBatch {
	if n := len(lane.batchFree); n > 0 {
		batch := lane.batchFree[n-1]
		lane.batchFree = lane.batchFree[:n-1]
		return batch
	}
	return &sessionProposalBatch{
		requests: make([]*sessionProposalRequest, 0, sessionProposalBatchMax),
	}
}

func (lane *sessionProposalLane) putBatch(batch *sessionProposalBatch) {
	clear(batch.requests)
	batch.requests = batch.requests[:0]
	if len(lane.batchFree) < sessionProposalConcurrentMax {
		lane.batchFree = append(lane.batchFree, batch)
	}
}

func (r *ReplicatedSessionStore) finishProposalBatch(shard uint64,
	lane *sessionProposalLane, batch *sessionProposalBatch,
) {
	result, err := r.proposeBatch(shard, batch.requests)
	r.batchMu.Lock()
	for _, req := range batch.requests {
		delete(lane.inFlight, req.clientID)
	}
	lane.active--
	r.proposalActive--
	r.batchMu.Unlock()
	for i, req := range batch.requests {
		req.done <- sessionProposalResult{
			stale: result&(uint64(1)<<uint(i)) != 0,
			err:   err,
		}
	}
	r.batchMu.Lock()
	lane.putBatch(batch)
	r.batchMu.Unlock()
}

func (r *ReplicatedSessionStore) proposeBatch(shard uint64,
	batch []*sessionProposalRequest,
) (uint64, error) {
	if len(batch) == 1 {
		return r.prop.ProposeShard(shard, batch[0].data)
	}
	data, err := encodeSessionRequestBatch(batch)
	if err != nil {
		return 0, err
	}
	return r.prop.ProposeShard(shard, data)
}

// Count 返回本地已持久化的会话数。
func (r *ReplicatedSessionStore) Count() int { return r.local.Count() }

// ClaimQueued 用一条 Raft 命令同时提交「把积压存成可恢复的检查点」与
// 「删掉已领取的那批离线消息」。
//
// 分成两条的话，删完、投递前崩溃就把那批消息丢了（CLU-117 同一条道理：
// 命令带的是「删到第 N 条」而不是「清空」）。
func (r *ReplicatedSessionStore) ClaimQueued(st *session.State) ([]session.QueuedMsg, error) {
	clientID := st.ClientID
	var msgs []session.QueuedMsg
	var upTo uint64
	var err error
	if reader, ok := r.prop.(remoteSessionReader); ok && !reader.HasLocalReplica(clientID) {
		var raw []byte
		var found bool
		raw, found, err = reader.ReadSession(clientID)
		if err == nil && found {
			var snap sessionReplicaSnapshot
			snap, err = decodeReplicaSnapshot(clientID, raw)
			if err == nil {
				msgs, upTo = snap.Queue, snap.QueueUpTo
			}
		}
	} else {
		msgs, upTo, err = r.local.PeekQueued(clientID)
	}
	if err != nil {
		return nil, err
	}

	next := st.Clone()
	next.Queued = nil
	next.PendingQueued = append(next.PendingQueued, msgs...)
	data, err := r.encodeSessionCommand(&sessionCmd{Op: sessionOpClaim, ClientID: clientID, State: next, UpTo: upTo})
	if err != nil {
		return nil, err
	}
	if err := r.propose(clientID, data); err != nil {
		return nil, err
	}
	return next.PendingQueued, nil
}

func (r *ReplicatedSessionStore) MarkDisconnected(clientID string, epoch cluster.Epoch, nowMs int64) error {
	data, err := r.encodeSessionCommand(&sessionCmd{Op: sessionOpDisconnect,
		ClientID: clientID, Epoch: epoch, NowMs: nowMs})
	if err != nil {
		return err
	}
	return r.propose(clientID, data)
}

func (r *ReplicatedSessionStore) SaveResumed(_ context.Context, st, expected *session.State, liveEpoch cluster.Epoch) error {
	cmd := sessionCmd{Op: sessionOpResume, ClientID: st.ClientID, State: st, LiveEpoch: liveEpoch}
	// 本地接管用的是 epoch 比较，不需要指纹。跳过它省掉 CONNECT 路径上
	// 一次整份状态的 JSON 编码加 SHA256（见 session.CheckpointToken）。
	if !liveEpoch.Valid() {
		token, terr := session.CheckpointToken(expected)
		if terr != nil {
			return terr
		}
		cmd.Checkpoint = &token
	}
	data, err := r.encodeSessionCommand(&cmd)
	if err != nil {
		return err
	}
	if err := r.propose(st.ClientID, data); errors.Is(err, cluster.ErrStaleEpoch) {
		return session.ErrCheckpointChanged
	} else {
		return err
	}
}

func (r *ReplicatedSessionStore) AppendQueuedBounded(clientID string, msg session.QueuedMsg, limit int, epoch cluster.Epoch) error {
	data, err := r.encodeSessionCommand(&sessionCmd{Op: sessionOpEnqueueBounded, ClientID: clientID, Msg: &msg, QueueLimit: limit, Epoch: epoch})
	if err != nil {
		return err
	}
	if err := r.propose(clientID, data); errors.Is(err, cluster.ErrStaleEpoch) {
		return session.ErrQueuedFull
	} else {
		return err
	}
}

func (r *ReplicatedSessionStore) SaveQueuedBounded(_ context.Context, st *session.State, limit int) error {
	data, err := r.encodeSessionCommand(&sessionCmd{Op: sessionOpSaveQueuedBounded, ClientID: st.ClientID, State: st, QueueLimit: limit})
	if err != nil {
		return err
	}
	if err := r.propose(st.ClientID, data); errors.Is(err, cluster.ErrStaleEpoch) {
		return session.ErrQueuedFull
	} else {
		return err
	}
}

// 来源在 Access 提案编码时确定，leader 的二次合批不得改写子命令来源。
func (r *ReplicatedSessionStore) encodeSessionCommand(cmd *sessionCmd) ([]byte, error) {
	if source, ok := r.prop.(interface{ ServiceNodeID() string }); ok {
		cmd.Source = source.ServiceNodeID()
	}
	return encodeSessionCmd(cmd)
}
