package cluster

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// 节点间的消息面（契约 07、阶段 D）。
//
// 复用复制组那条 TLS 连接，不另开端口、不另发一套证书：节点之间只有
// 一条互信通道，上面跑多种消息（选举、日志、消息帧、兴趣通告、设备归属）。
// 另开一条的代价是运维要配两个端口两套证书，而安全边界完全一样。

// MeshPayload 是 mesh 通道上的一条消息。
//
// 三类负载共用一个消息类型，按非空字段区分：
//   - Frames 是要投递给对端本地订阅者的消息帧；
//   - Filters 是发送方的通配符订阅**全量快照**（InterestSet 要的就是快照，
//     丢一次通告或乱序都不会让兴趣集永久偏离）；
//   - Things 是发送方设备归属的按需全量快照；正常心跳只带 ThingChanges。
type MeshPayload struct {
	Frames []Frame
	// FrameEpoch 与 FrameSeq 标识这一批帧，重发时不变（CLU-331）。接收方逐条
	// 投递完才应答，一批处理得比问答期限久时，发送方会以为没送达而重发；没有
	// 编号，接收方只能从头再做一遍，于是越慢越做不完。Epoch 为 0 表示没带编号。
	FrameEpoch uint64
	FrameSeq   uint64
	Filters    []string
	Things     []string
	// InterestSnapshot 表示 Filters 与 Shares 是一份完整快照，**为空也算**
	// （CLU-316）。理由同 ThingSnapshot：gob 不传零长度切片，"一个都没有"
	// 到了对端就是 nil，与"这次没带"分不开——于是最后一条通配订阅退订之后，
	// 对端永远记着旧的那份，继续把帧转过来；共享组则会一直选中一个已经没有
	// 成员的节点，那一条直接丢。
	InterestSnapshot bool
	// ThingEpoch 标识发送进程的本次生命周期，ThingFrom/ThingVersion 是
	// 增量覆盖的版本区间。接收方只有在本地版本恰好等于 ThingFrom 时才
	// 应用增量；进程重启或版本断档时用 ThingSync 请求一份快照。
	ThingEpoch   uint64
	ThingFrom    uint64
	ThingVersion uint64
	ThingChanges []ThingChange
	// ThingSnapshot 明确区分「空快照」与「没带快照」。不能只看 Things
	// 是否为 nil：gob 对空切片的往返表示不应成为协议正确性条件。
	ThingSnapshot bool
	// ThingSync 表示发送方请求接收方在下一轮回一份设备归属快照。
	ThingSync bool
	// Shares 是发送方各共享订阅组的在线成员数**全量快照**（MQTT-116）。
	//
	// 与 Filters 同样是快照而不是增量：丢一次通告或乱序都不会让组成员
	// 视图永久偏离，而增量丢一条就永久少一个节点——现象是"那一组里有
	// 一台机器再也收不到消息"。
	Shares []ShareCount
	// Retained 是保留消息的跨节点更新（MQTT-122）。
	//
	// 与上面几个字段不同，它**不是**周期性全量快照而是事件驱动的增量：
	// retained 集合可能上万条、每条 KB 级，每秒全量通告一遍是带宽灾难。
	// 代价是增量会丢（队列满、发送失败），所以另有两条补路——新对端
	// 出现时发一次全量 dump（CLU-108），以及摘要对账（MQTT-163）。
	//
	// 乱序与重复都不要紧：收端按 Version 定序（MQTT-123），同一条更新
	// 重复到达是幂等的。这正是把判据做成确定性全序的理由。
	Retained []RetainedUpdate
	// RetainedDigest 与 RetainedEntries 是发送方保留集合的摘要
	// （MQTT-163）。收端拿它与自己的比，持续不等就说明丢过增量。
	RetainedDigest  uint64
	RetainedEntries uint32
	// RetainedDigestSet 区分"没带摘要"与"摘要恰好是 0"。
	//
	// 空集合的摘要正是条数 0、和 0，而旧版本的节点根本不填这两个字段——
	// 混同的后果是：旧节点在新节点看来永远像"空集合"，于是只要新节点
	// 自己有一条 retained 就判定分歧，每轮拉一次全量。
	RetainedDigestSet bool
	// RetainedSync 表示发送方请求接收方回一份保留消息全量。
	//
	// 只请求、不推送：两端各自比摘要、各自请求，于是两个方向都会被补上。
	// 推送方向由对端自己的那次判定负责——同一份摘要在两边算出同样的
	// 不等，所以不需要任何协调。
	RetainedSync bool
	// Evict 是发送方刚刚接管的 clientId。收到的节点若本地还有同名连接，
	// 就把它断掉（CLU-081）。
	//
	// 这是「最终一致的互斥」：窗口是一次 mesh 往返，而不是零。严格的
	// 零窗口要求连接时等一次共识（epoch 由 leader 统一发放），而设备
	// 上下线是高频事件——把它放进复制日志会让日志被连接流量撑爆，
	// 也会让连接路径上多一次 RPC（契约 05 刚好禁止这件事）。
	Evict []string
	// Backlog 是发送方此刻还压在队列里、没有得到接收方应答的帧数（CLU-316）。
	//
	// 只在带兴趣快照的周期通告里有意义。退役节点靠它知道"再没有给我的消息
	// 在路上"：兴趣撤回只管得住之后的路由，管不住已经排进队列的那些，而它们
	// 对应的发布者早就拿到 PUBACK 了。
	Backlog int
}

// Empty 报告这条消息是否什么都没带。
func (p MeshPayload) Empty() bool {
	return len(p.Frames) == 0 && p.Filters == nil && !p.InterestSnapshot &&
		p.Things == nil && !p.ThingSnapshot && !p.ThingSync &&
		len(p.ThingChanges) == 0 && p.ThingEpoch == 0 && p.Shares == nil &&
		len(p.Evict) == 0 && len(p.Retained) == 0 &&
		!p.RetainedDigestSet && !p.RetainedSync
}

// ThingChange 是一台设备在发送节点上的最新存在状态。重复应用是幂等的。
type ThingChange struct {
	Name    string
	Present bool
}

// RetainedUpdate 是一条保留消息的跨节点更新。
//
// 逐字段列出而不是传 router.Message：cluster 包不依赖 router（那会让
// 传输层知道路由层的内部结构，而 Message 里有未导出的缓存字段，gob
// 编码会把它们丢掉且不报错）。
type RetainedUpdate struct {
	Topic string
	// Payload 为空表示**墓碑**，即这条 retained 已被清除（MQTT-124）。
	// 墓碑必须和活条目一样传播：漏掉清除的那个节点会一直留着旧负载。
	Payload []byte
	Props   []byte
	QoS     uint8
	// Counter 与 Node 是 Lamport 戳的两半（MQTT-123）。不要换成时间戳：
	// 各节点时钟不可比，用时钟的后果是偶发的"旧消息覆盖新消息"（ARCH-033）。
	Counter        uint64
	Node           string
	ExpiryUnixMs   int64
	StoredAtUnixMs int64
}

// SetMeshHandler 注册 mesh 消息的处理函数。
//
// 处理函数在接收协程上被调用，可能并发于不同的对端。实现侧要自己同步。
func (g *TLSGroup) SetMeshHandler(fn func(from NodeID, p MeshPayload)) {
	if fn == nil {
		g.SetMeshHandlerWithError(nil)
		return
	}
	g.SetMeshHandlerWithError(func(from NodeID, p MeshPayload) error { fn(from, p); return nil })
}

// SetMeshHandlerWithError preserves explicit ingress refusal on the wire.
func (g *TLSGroup) SetMeshHandlerWithError(fn func(NodeID, MeshPayload) error) {
	g.meshMu.Lock()
	g.meshFn = fn
	g.meshMu.Unlock()
}

// SendMesh 把一条 mesh 消息发给对端。
//
// 失败即返回错误，不在这里重试：消息面的背压决策属于调用方
// （CLU-062：对端跟不上时要拒绝，不是把帧堆进内存）。
func (g *TLSGroup) SendMesh(to NodeID, p MeshPayload) error {
	if p.Empty() {
		return nil
	}
	resp, ok := g.roundTrip(to, wireMsg{
		Kind: wireMesh, From: string(g.id), Mesh: &p,
	})
	if !ok {
		return fmt.Errorf("cluster: 发往 %s 的 mesh 消息没有送达", to)
	}
	if resp.Err != "" {
		return fmt.Errorf("cluster: %s 拒绝了 mesh 消息: %s", to, resp.Err)
	}
	return nil
}

// Peers 返回除本节点之外的成员。
func (g *TLSGroup) Peers() []NodeID {
	return g.peerIDs()
}

// deliverMesh 把收到的 mesh 消息交给处理函数。
func (g *TLSGroup) deliverMesh(from NodeID, p MeshPayload) wireResp {
	g.meshMu.RLock()
	fn := g.meshFn
	g.meshMu.RUnlock()
	if fn == nil {
		// 没人处理就明确说出来，而不是回 OK：静默丢弃会让发送方以为
		// 对端收到了，而那条消息从此不存在。
		return wireResp{Err: "mesh handler not set"}
	}
	if err := fn(from, p); err != nil {
		return wireResp{Err: err.Error()}
	}
	return wireResp{OK: true}
}

// MeshTransport 用一个 TLSGroup 实现 Transport（契约 07）。
//
// 它只做「把帧送到对端」这一件事：匹配、去重、背压判定都在上层
// （router 算出远端节点集合，broker 决定拒不拒绝）。
type MeshTransport struct {
	group *TLSGroup
	self  NodeID
	send  func(NodeID, MeshPayload) error

	mu   sync.RWMutex
	recv ReceiveFunc

	epoch   uint64 // 本次进程的批次编号空间，对端重启前后的编号不得混淆
	inMu    sync.Mutex
	inbound map[NodeID]*meshInbound

	peersMu sync.Mutex
	peers   map[NodeID]*meshPeerQueue
	closed  bool
	done    chan struct{}
	wg      sync.WaitGroup

	queueFrames int
	queueBytes  int
	batchFrames int
	batchBytes  int
	coalesce    time.Duration
}

// meshInbound 是某个来源最近一批帧的处理进度。来源对本节点只有一个串行发送
// worker，前一批得到应答才发后一批，所以每个来源记一批就够。
type meshInbound struct {
	epoch, seq uint64
	next       int           // 下一个要处理的帧
	running    chan struct{} // 非空表示有一次处理在进行，结束时关闭
}

type meshPeerQueue struct {
	mu     sync.Mutex
	frames []Frame
	bytes  int
	wake   chan struct{}
}

const (
	defaultMeshQueueFrames = 8192
	defaultMeshQueueBytes  = 16 << 20
	defaultMeshBatchFrames = 128
	defaultMeshBatchBytes  = 1 << 20
	defaultMeshCoalesce    = 200 * time.Microsecond
	meshRetryMin           = 10 * time.Millisecond
	meshRetryMax           = time.Second
)

// NewMeshTransport 包住一个复制组。
func NewMeshTransport(g *TLSGroup) *MeshTransport {
	return newMeshTransport(g, g.id, g.SendMesh)
}

func newMeshTransport(g *TLSGroup, self NodeID, send func(NodeID, MeshPayload) error) *MeshTransport {
	return &MeshTransport{
		group:       g,
		self:        self,
		send:        send,
		epoch:       rand.Uint64() | 1, // 0 留给"没带编号"
		inbound:     make(map[NodeID]*meshInbound),
		peers:       make(map[NodeID]*meshPeerQueue),
		done:        make(chan struct{}),
		queueFrames: defaultMeshQueueFrames,
		queueBytes:  defaultMeshQueueBytes,
		batchFrames: defaultMeshBatchFrames,
		batchBytes:  defaultMeshBatchBytes,
		coalesce:    defaultMeshCoalesce,
	}
}

// Forward 把一批帧转发给若干节点。
//
// Forward 只把帧交给每个对端的有界队列，不等待网络往返。每个对端有独立
// worker，慢节点不会阻塞健康节点；队列满时立即返回 ErrBackpressure。
// 已经入队的节点不回滚——消息面是至少一次语义，回滚没有意义。
//
// QoS 1/2 刻意不在这里等对端确认（2026-11-29 撤回了那一版）。按对端异步
// 合批是 CLU-139 把跨节点零丢弃上限从 6 万抬到 13 万条/秒的那一步，而
// 同步等待还会让一个慢节点阻塞它后面所有对端——正是上面这行注释要避免
// 的形状。跨节点的可靠性边界写在 docs/limitations.md 的「数据与一致性」里。
func (t *MeshTransport) Forward(_ context.Context, to []NodeID, batch []Frame) error {
	if len(batch) == 0 || len(to) == 0 {
		return nil
	}
	frames, bytes := cloneMeshFrames(batch)
	var firstErr error
	for _, node := range to {
		if node == t.self {
			continue
		}
		if err := t.enqueue(node, frames, bytes); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func cloneMeshFrames(batch []Frame) ([]Frame, int) {
	out := make([]Frame, len(batch))
	bytes := 0
	for i := range batch {
		out[i] = batch[i]
		out[i].Payload = append([]byte(nil), batch[i].Payload...)
		out[i].Props = append([]byte(nil), batch[i].Props...)
		out[i].SentTo = append([]NodeID(nil), batch[i].SentTo...)
		bytes += meshFrameBytes(out[i])
	}
	return out, bytes
}

func meshFrameBytes(f Frame) int {
	// 64 字节覆盖固定字段与 gob 编码开销。限制的目的是给内存
	// 一个保守上界，不是预测精确线上字节数。
	n := 64 + len(f.Topic) + len(f.Payload) + len(f.Props) + len(f.Share) + len(f.Filter)
	for _, id := range f.SentTo {
		n += len(id)
	}
	for _, id := range f.Targets {
		n += len(id)
	}
	return n
}

func (t *MeshTransport) enqueue(node NodeID, frames []Frame, bytes int) error {
	t.peersMu.Lock()
	defer t.peersMu.Unlock()
	if t.closed {
		return ErrClosed
	}
	q := t.peers[node]
	if q == nil {
		q = &meshPeerQueue{wake: make(chan struct{}, 1)}
		t.peers[node] = q
		t.wg.Add(1)
		go t.runPeer(node, q)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.frames)+len(frames) > t.queueFrames || q.bytes+bytes > t.queueBytes {
		return ErrBackpressure
	}
	q.frames = append(q.frames, frames...)
	q.bytes += bytes
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return nil
}

func (t *MeshTransport) runPeer(node NodeID, q *meshPeerQueue) {
	defer t.wg.Done()
	retry := meshRetryMin
	var seq uint64
	for {
		select {
		case <-t.done:
			return
		case <-q.wake:
		}
		if t.coalesce > 0 {
			timer := time.NewTimer(t.coalesce)
			select {
			case <-t.done:
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		for {
			batch, bytes := t.peekBatch(q)
			if len(batch) == 0 {
				break
			}
			seq++
			// 重发的必须是同一批：重取一次会带上期间新到的帧，编号就对不上了。
			for t.send(node, MeshPayload{Frames: batch, FrameEpoch: t.epoch, FrameSeq: seq}) != nil {
				timer := time.NewTimer(retry)
				select {
				case <-t.done:
					timer.Stop()
					return
				case <-timer.C:
				}
				if retry < meshRetryMax {
					retry *= 2
					if retry > meshRetryMax {
						retry = meshRetryMax
					}
				}
			}
			t.commitBatch(q, len(batch), bytes)
			retry = meshRetryMin
		}
	}
}

func (t *MeshTransport) peekBatch(q *meshPeerQueue) ([]Frame, int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	n, bytes := 0, 0
	for n < len(q.frames) && n < t.batchFrames {
		fb := meshFrameBytes(q.frames[n])
		if n > 0 && bytes+fb > t.batchBytes {
			break
		}
		bytes += fb
		n++
	}
	if n == 0 {
		return nil, 0
	}
	return append([]Frame(nil), q.frames[:n]...), bytes
}

// Pending 返回发往某个对端、尚未得到应答的帧数，含正在发送的那一批
// （commitBatch 在对端应答之后才移除）。
func (t *MeshTransport) Pending(node NodeID) int {
	t.peersMu.Lock()
	q := t.peers[node]
	t.peersMu.Unlock()
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.frames)
}

func (t *MeshTransport) commitBatch(q *meshPeerQueue, n, bytes int) {
	q.mu.Lock()
	clear(q.frames[:n])
	q.frames = q.frames[n:]
	q.bytes -= bytes
	if len(q.frames) == 0 {
		q.frames = nil
		q.bytes = 0
	}
	q.mu.Unlock()
}

// OnReceive 注册帧的接收回调。
func (t *MeshTransport) OnReceive(fn ReceiveFunc) {
	t.mu.Lock()
	t.recv = fn
	t.mu.Unlock()
}

// Receive 投递对端发来的一批帧。由装配层在 mesh 处理函数里调用。
//
// 同一批再次到达时不重复投递（CLU-331）：还在处理就等它做完，做完了直接返回。
// 于是一批无论要做多久，发送方迟早会等到应答。
//
// 报错表示这一批没有处理完（CLU-332）。对端会重发，届时从停下的那一帧接着做：
// 从头来的话，许可时断时续时每次都要把前面的重投一遍。
func (t *MeshTransport) Receive(from NodeID, p MeshPayload) error {
	if len(p.Frames) == 0 {
		return nil
	}
	if p.FrameEpoch == 0 {
		_, err := t.deliver(from, p.Frames)
		return err
	}
	t.inMu.Lock()
	defer t.inMu.Unlock()
	cur := t.inbound[from]
	if cur == nil || cur.epoch != p.FrameEpoch || cur.seq < p.FrameSeq {
		cur = &meshInbound{epoch: p.FrameEpoch, seq: p.FrameSeq}
		t.inbound[from] = cur
	} else if cur.seq > p.FrameSeq {
		return nil // 迟到的重发：后一批都来了，这一批必然已经应答过
	}
	for cur.running != nil {
		wait := cur.running
		t.inMu.Unlock()
		<-wait
		t.inMu.Lock()
	}
	if cur.next >= len(p.Frames) {
		return nil
	}
	running := make(chan struct{})
	cur.running = running
	rest := p.Frames[cur.next:]
	t.inMu.Unlock()
	n, err := t.deliver(from, rest)
	t.inMu.Lock()
	cur.next += n
	cur.running = nil
	close(running)
	return err
}

// deliver 把一批帧交给回调，返回处理完的帧数。
func (t *MeshTransport) deliver(from NodeID, batch []Frame) (int, error) {
	t.mu.RLock()
	fn := t.recv
	t.mu.RUnlock()
	if fn == nil {
		return len(batch), nil
	}
	return fn(from, batch)
}

func (t *MeshTransport) Self() NodeID { return t.self }

// Close 停掉发送 worker，但不关复制组：组的生命周期由装配层管。
func (t *MeshTransport) Close() error {
	t.peersMu.Lock()
	if !t.closed {
		t.closed = true
		close(t.done)
	}
	t.peersMu.Unlock()
	t.wg.Wait()
	return nil
}

func (t *MeshTransport) isClosed() bool {
	t.peersMu.Lock()
	closed := t.closed
	t.peersMu.Unlock()
	return closed
}

var _ Transport = (*MeshTransport)(nil)

// 成员变更（CLU-090 至 CLU-093）。
//
// 成员列表是 raft 自己的状态，不是配置里的静态表：它决定多数派的分母，
// 而按一份过期的成员算多数派正是脑裂最直接的来路。变更作为日志条目
// 复制，提交之后才生效。

// Members 返回当前成员列表。
func (g *TLSGroup) Members() []Member { return g.members() }

// AddMember 把一个节点加入复制组。
//
// 只有 leader 能发起：变更要先被**当前**多数派接受。
//
// 不再需要那条占位命令（原先的 nop 参数）：上层的 revision 判据已经从
// 「恰好加一」放宽成「严格递增」，成员变更占掉的日志序号不再需要用一条
// 空命令补上（LANG-014 修订）。
func (g *TLSGroup) AddMember(id NodeID, addr string, replicaID uint64) error {
	if id == "" || addr == "" {
		return errors.New("cluster: 加入成员要给出节点 ID 与地址")
	}
	grp := g.g()
	if grp == nil {
		return ErrNotLeader
	}
	return grp.AddMember(id, addr, replicaID)
}

// AddNonVotingMember 接纳数据节点而不增加元数据多数派大小。
func (g *TLSGroup) AddNonVotingMember(id NodeID, addr string, replicaID uint64) error {
	if id == "" || addr == "" || replicaID == 0 {
		return errors.New("cluster: 非投票成员要给出节点 ID、地址与副本号")
	}
	grp, ok := g.g().(*dragonGroup)
	if !ok {
		return ErrNotLeader
	}
	return grp.AddNonVotingMember(id, addr, replicaID)
}

// AddVotingMemberWithinLimit 将上限校验与有序成员变更绑定。
func (g *TLSGroup) AddVotingMemberWithinLimit(id NodeID, addr string, replicaID, limit uint64) error {
	if id == "" || addr == "" {
		return errors.New("cluster: 加入成员要给出节点 ID 与地址")
	}
	grp, ok := g.g().(*dragonGroup)
	if !ok {
		return ErrNotLeader
	}
	return grp.addMember(id, addr, replicaID, false, limit, nil)
}

// AddMemberAuthorized 在取得真实成员版本后读取应用层接纳策略。
func (g *TLSGroup) AddMemberAuthorized(id NodeID, addr string, replicaID uint64, nonVoting bool, authorize func() (uint64, error)) error {
	if id == "" || addr == "" || authorize == nil {
		return errors.New("cluster: 加入成员缺少身份、地址或权威策略读取器")
	}
	grp, ok := g.g().(*dragonGroup)
	if !ok {
		return ErrNotLeader
	}
	return grp.addMember(id, addr, replicaID, nonVoting, 0, authorize)
}

// RemoveMember 把一个节点移出复制组。
//
// 移除自己是允许的（运维下线本节点），但移除最后一个成员不是：
// 那会让这个组再也选不出 leader，日志从此无法提交。
func (g *TLSGroup) RemoveMember(id NodeID) error {
	grp := g.g()
	if grp == nil {
		return ErrNotLeader
	}
	if dragon, ok := grp.(*dragonGroup); ok {
		if !dragon.IsLeader() {
			return ErrNotLeader
		}
		ctx, cancel := context.WithTimeout(context.Background(), g.applyTO)
		defer cancel()
		members, err := g.ReadMembers(ctx)
		if err != nil {
			return err
		}
		found := false
		for _, member := range members {
			if member.ID != id {
				continue
			}
			found = true
			if err := dragon.removeKnownMember(ctx, member); err != nil {
				return err
			}
			break
		}
		if !found {
			return ErrNotMember
		}
	} else if err := grp.RemoveMember(id); err != nil {
		return err
	}
	// 顺手丢掉这个对端的空闲连接（CLU-038 的连接池）。
	//
	// 不丢也不会错——地址比对与空闲淘汰最终都会清掉它——但一个已经被
	// 移出成员的节点不该还占着本节点的文件描述符与它那侧的一个协程。
	g.pool.drop(id)
	g.controlPool.drop(id)
	return nil
}
