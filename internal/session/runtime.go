package session

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// ErrDetached 表示运行时已与连接解绑，不能再写出。
var ErrDetached = errors.New("session: 运行时已解绑")

// ErrOutboundFull 表示出站队列已满。调用方应据此施加背压，
// 而不是让服务端无界积压（PRD MQTT-035）。
var ErrOutboundFull = errors.New("session: 出站队列已满")

// ErrQueuedFull 是背压，不是一次成功的投递。
//
// 上限与插入在同一把锁下判，且排在复制负载之前：判完再复制等于被拒的那条
// 也付了一次拷贝，而这一步在投递路径上。
var ErrQueuedFull = errors.New("session: 待发队列已满")

const MaxQueuedBytes = 16 << 20

// 常见队列深度的环形缓冲跨连接复用。缓冲一旦排空就从 Runtime 解除引用，
// 因而一次历史突发不会让百万空闲连接永久恢复到完整队列的内存水位。
// sync.Pool 在 GC 时可自行丢弃缓存，不形成新的全局常驻上限。
var outboundRingPools = map[int]*sync.Pool{
	32:  {},
	64:  {},
	128: {},
	256: {},
}

type outboundQueue struct {
	one  Outbound
	ring []Outbound
	head int
	len  int
}

var outboundQueuePool sync.Pool

func acquireOutboundQueue() *outboundQueue {
	if v := outboundQueuePool.Get(); v != nil {
		return v.(*outboundQueue)
	}
	return new(outboundQueue)
}

func releaseOutboundQueue(q *outboundQueue) {
	*q = outboundQueue{}
	outboundQueuePool.Put(q)
}

func acquireOutboundRing(n int) []Outbound {
	if p := outboundRingPools[n]; p != nil {
		if v := p.Get(); v != nil {
			return v.([]Outbound)
		}
	}
	return make([]Outbound, n)
}

func releaseOutboundRing(ring []Outbound) {
	if p := outboundRingPools[len(ring)]; p != nil {
		p.Put(ring)
	}
}

// Outbound 是一条待写出的报文。
//
// 它只携带已编码的字节与少量元信息：编码在投递决策时一次完成，
// 写出路径不再接触报文结构，这使共享 writer 池可以纯粹地做 IO。
type Outbound struct {
	// Bytes 是完整的 MQTT 报文。其底层数组可能来自池，
	// 写出完成后由 Release 归还。
	Bytes []byte
	// Release 在写出完成后被调用，可为 nil。
	Release func()
	// PacketID 非零时表示这是一条需要确认的报文。
	PacketID uint16
	QoS      uint8
}

// Runtime 是一个活跃会话的运行时侧。
//
// 它持有连接、出站队列与锁，不可序列化，生命周期短于 State：
// 连接断开后 Runtime 被销毁，而 State 依其过期间隔继续存在。
//
// 所有改变状态的方法都要求调用方提供 epoch，不匹配即返回
// cluster.ErrStaleEpoch。单机下 epoch 也必须校验——这条分支在 v0.1
// 就被持续覆盖，才不会在集群化时才第一次运行（PRD ARCH-011、ARCH-057）。
type QueueBudget struct {
	limit int64
	used  atomic.Int64
}

func NewQueueBudget(limit int64) *QueueBudget { return &QueueBudget{limit: limit} }
func (b *QueueBudget) Used() int64            { return b.used.Load() }

// release 与 reserve 对称。直接写 used.Add(-n) 散落在四处时，看不出哪一处
// 该配哪一处；归还走一个命名方法，漏配就看得出来。
func (b *QueueBudget) release(n int64) {
	if n != 0 {
		b.used.Add(-n)
	}
}
func (b *QueueBudget) reserve(n int64) bool {
	for {
		old := b.used.Load()
		if n > b.limit-old {
			return false
		}
		if b.used.CompareAndSwap(old, old+n) {
			return true
		}
	}
}

type Runtime struct {
	queueBudget *QueueBudget
	// queuedBytes 是 state.Queued 的估算总字节数，增量维护。
	//
	// **不变量：它恒等于 state.Queued 里每条 queuedBytes(m) 之和。** 绑定了
	// 节点预算时，这个数同时就是已向预算 reserve 的量——此前这两件事是两个
	// 字段（queuedBytes 与 queueCharge），而它们在同样的点增减、只在
	// queueBudget 为 nil 时才不同。合成一个是因为分两个漏过：BindQueueBudget
	// 与 AdoptQueued 都只更新了 queueCharge，于是**恢复重连与本地接管这两条
	// 主路径上每会话 16 MiB 的上限完全不生效**（queuedBytes 停在 0，而队列里
	// 已经有接管或恢复来的消息）。少一个字段就少一类漏更新。
	queuedBytes int64
	// state 在 Runtime 存续期间由其独占修改，外部只能经本类型的方法访问。
	state *State

	mu       sync.Mutex
	conn     net.Conn
	detached bool

	// 出站队列把第一条消息内联；第二条并发积压时才分配完整环形缓冲。
	// 绝大多数空闲 IoT 连接只发一次 CONNACK，旧的 buffered channel 却会
	// 永久常驻 outCap 个槽。inline-first 保留相同有界背压而不预付突发内存。
	out    *outboundQueue
	outCap int
	// closeOnce 保证 Close 幂等，重复断开不会重复触发遗嘱与事件。
	closeOnce sync.Once
	onClose   func(reason cluster.EvictReason)
}

// NewRuntime 把一个会话状态绑定到连接上。
// outBuf 是出站队列深度，必须有界。
func NewRuntime(st *State, conn net.Conn, outBuf int) *Runtime {
	if outBuf <= 0 {
		outBuf = 64
	}
	r := &Runtime{
		state:  st,
		conn:   conn,
		outCap: outBuf,
	}
	// 从出生起维持 queuedBytes 的不变量。恢复会话时 st.Queued 已经有内容
	// （CONNECT 把 PendingQueued 搬进来），不在这里算的话第一次 Push 之前
	// 它都是 0，每会话上限就按空队列判。遍历的长度受条数上限封顶。
	for _, m := range st.Queued {
		r.queuedBytes += int64(queuedBytes(m))
	}
	return r
}

// State 返回底层状态的只读视图。
//
// 调用方不得修改返回值；需要修改请使用 Runtime 的带 epoch 校验的方法。
// 返回指针而非拷贝是为了避免热路径上的复制，这一约定由代码评审保证。
func (r *Runtime) State() *State { return r.state }

// ClientID 返回会话的 clientId。
func (r *Runtime) ClientID() string { return r.state.ClientID }

// Epoch 返回会话当前持有的 epoch。
func (r *Runtime) Epoch() cluster.Epoch { return r.state.Epoch }

// Conn 返回底层连接，可能为 nil（已解绑）。
func (r *Runtime) Conn() net.Conn {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.conn
}

// Dequeue 取出最早的一条出站报文。共享 writer pool 是唯一消费者。
func (r *Runtime) Dequeue() (Outbound, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	q := r.out
	if q == nil || q.len == 0 {
		return Outbound{}, false
	}
	if q.ring == nil {
		out := q.one
		r.out = nil
		releaseOutboundQueue(q)
		return out, true
	}
	out := q.ring[q.head]
	q.ring[q.head] = Outbound{}
	q.head = (q.head + 1) % r.outCap
	q.len--
	if q.len == 0 {
		ring := q.ring
		r.out = nil
		releaseOutboundRing(ring)
		releaseOutboundQueue(q)
	}
	return out, true
}

// OutboundLen 返回当前积压，供 writer 清除 queued 标记后复查唤醒竞态。
func (r *Runtime) OutboundLen() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.out == nil {
		return 0
	}
	return r.out.len
}

// Enqueue 把一条报文放入出站队列。队列满时立即返回 ErrOutboundFull，
// 不阻塞调用方——投递路径不能被单个慢客户端拖住。
//
// 解绑判定与入队必须在**同一个临界区**里。此前是「取锁读 detached、
// 放锁、再入队」，中间那道缝是会让整个进程崩掉的：投递跑在发布者的协程
// 上，而 Close 跑在订阅者自己的协程上；发布者刚看到 detached 为假，
// 订阅者就把通道关了，接着那次 `r.out <- o` 就是**向已关闭的通道发送**
// ——panic，而全仓库没有任何 recover，于是一条正常的"客户端在别人正给
// 它投消息时断开"把 broker 整个带走。
//
// 现在解绑判定与环形队列写入仍在同一个临界区，且 Close 不再关闭 channel
// （队列已经不是 channel），因此这类 send/close 竞态从结构上消失。锁的
// 次数没有增加——原来那次读 detached 本来也要取锁。
func (r *Runtime) Enqueue(e cluster.Epoch, o Outbound) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.detached {
		return ErrDetached
	}
	q := r.out
	if q != nil && q.len >= r.outCap {
		return ErrOutboundFull
	}
	if q == nil {
		q = acquireOutboundQueue()
		q.one = o
		q.len = 1
		r.out = q
		return nil
	}
	if q.ring == nil {
		q.ring = acquireOutboundRing(r.outCap)
		q.ring[0] = q.one
		q.one = Outbound{}
		q.head = 0
	}
	idx := (q.head + q.len) % r.outCap
	q.ring[idx] = o
	q.len++
	return nil
}

// Subscribe 记录一条订阅。同一过滤器重复订阅时替换其选项（MQTT-3.8.4）。
// 返回 added 表示这是一条新订阅；重复订阅同一过滤器只是就地替换
// （MQTT 允许客户端重复订阅以修改 QoS），调用方据此决定要不要占配额——
// 不区分的话，一个反复订阅同一主题的客户端会把配额一路耗光，
// 而它实际只持有一条订阅。
func (r *Runtime) Subscribe(e cluster.Epoch, s Subscription) (added bool, err error) {
	if err := r.state.CheckEpoch(e); err != nil {
		return false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.state.Subscriptions {
		if r.state.Subscriptions[i].Filter == s.Filter &&
			r.state.Subscriptions[i].Share == s.Share {
			r.state.Subscriptions[i] = s
			return false, nil
		}
	}
	r.state.Subscriptions = append(r.state.Subscriptions, s)
	return true, nil
}

// HasSubscription 报告会话是否已持有该订阅。
//
// 给配额判定用：要在占用配额之前知道这是不是一条新订阅，而 Subscribe
// 的时机太晚——那时 SUBACK 的原因码已经定了。
func (r *Runtime) HasSubscription(filter, share string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.state.Subscriptions {
		if r.state.Subscriptions[i].Filter == filter &&
			r.state.Subscriptions[i].Share == share {
			return true
		}
	}
	return false
}

// Unsubscribe 移除一条订阅，返回是否确实移除了。
func (r *Runtime) Unsubscribe(e cluster.Epoch, filter, share string) (bool, error) {
	if err := r.state.CheckEpoch(e); err != nil {
		return false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	subs := r.state.Subscriptions
	for i := range subs {
		if subs[i].Filter == filter && subs[i].Share == share {
			r.state.Subscriptions = append(subs[:i], subs[i+1:]...)
			return true, nil
		}
	}
	return false, nil
}

// SubscriptionsSnapshot 返回订阅集的副本。
//
// 订阅集与在途表、待发队列的改动都在本类型的锁下。投递跑在发布者的
// 协程上，确认跑在订阅者自己的读协程上，两边都要改在途表——不进这把锁
// 就是竞态。接管从新连接的协程读被抢占连接的状态，走的也是这些快照。
// 别名表仍由持有连接的读协程独占，不在此列。
func (r *Runtime) SubscriptionsSnapshot() []Subscription {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.state.Subscriptions) == 0 {
		// 返回 nil 而不是空切片：调用方会把它直接赋给 State.Subscriptions，
		// 而会话状态要能序列化后往返相等（TST-058），空切片与 nil
		// 在 JSON 里不是同一个值。
		return nil
	}
	return append([]Subscription(nil), r.state.Subscriptions...)
}

// ReplaceSubscriptions 整体替换订阅集。
//
// 只有接管会用到：新连接要用被抢占连接的内存订阅集覆盖掉从存储恢复出来
// 的那份（理由见 broker 的 conn.adoptLive）。普通的订阅变更一律走
// Subscribe 与 Unsubscribe——它们逐条判定是否新增，调用方据此占配额。
//
// subs 的底层数组由本会话接管，调用方不得继续持有它：
// SubscriptionsSnapshot 返回的本来就是一份新副本，再拷一次是白花。
func (r *Runtime) ReplaceSubscriptions(e cluster.Epoch, subs []Subscription) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.Subscriptions = subs
	return nil
}

// AddInflight 追加一条出站未确认消息。负载与属性会被复制，
// 调用方可以继续使用原来的缓冲。
func (r *Runtime) AddInflight(e cluster.Epoch, m InflightMsg) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	m.Payload = append([]byte(nil), m.Payload...)
	m.Props = append([]byte(nil), m.Props...)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.Inflight = append(r.state.Inflight, m)
	return nil
}

// RemoveInflight 按报文标识移除一条在途消息。没找到返回 false。
func (r *Runtime) RemoveInflight(e cluster.Epoch, id uint16) bool {
	if err := r.state.CheckEpoch(e); err != nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.state.Inflight {
		if r.state.Inflight[i].PacketID == id {
			r.state.Inflight = append(r.state.Inflight[:i], r.state.Inflight[i+1:]...)
			return true
		}
	}
	return false
}

// InflightHas 报告报文标识是否已在在途表里。分配新标识时用来避开它。
func (r *Runtime) InflightHas(id uint16) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.state.Inflight {
		if r.state.Inflight[i].PacketID == id {
			return true
		}
	}
	return false
}

// InflightByID 返回一条在途消息的副本。
func (r *Runtime) InflightByID(id uint16) (InflightMsg, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.state.Inflight {
		if r.state.Inflight[i].PacketID == id {
			return cloneInflight(r.state.Inflight[i]), true
		}
	}
	return InflightMsg{}, false
}

// InflightLen 返回在途未确认的条数。
//
// 调用方用它判断「停下来之后还会不会有确认到来」，所以不能用
// len(InflightSnapshot()) 代替——那是一次深拷贝。
func (r *Runtime) InflightLen() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.state.Inflight)
}

// InflightSnapshot 返回在途表的深拷贝。
func (r *Runtime) InflightSnapshot() []InflightMsg {
	r.mu.Lock()
	defer r.mu.Unlock()
	return cloneInflightSlice(r.state.Inflight)
}

// ReplaceInflight 用快照替换在途表。只有接管会用到。
//
// msgs 的底层数组由本会话接管，调用方不得继续持有它。
func (r *Runtime) ReplaceInflight(e cluster.Epoch, msgs []InflightMsg) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.Inflight = msgs
	return nil
}

// NoteRetry 记录一次重投：重试次数加一，并打上 DUP。
//
// 不再收「发送时刻」：那个参数当初只用来写 InflightMsg.SentUnixMs，而那个
// 字段没有任何读取方（见 state.go 末尾的说明）。三个调用方为它各算一次
// Now()，算完没人用。
func (r *Runtime) NoteRetry(e cluster.Epoch, id uint16) bool {
	if err := r.state.CheckEpoch(e); err != nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.state.Inflight {
		if r.state.Inflight[i].PacketID == id {
			r.state.Inflight[i].Retries++
			r.state.Inflight[i].Dup = true
			return true
		}
	}
	return false
}

// MarkInflight 改一条在途消息的阶段（QoS 2 收到 PUBREC 之后）。
func (r *Runtime) MarkInflight(e cluster.Epoch, id uint16, st InflightState) bool {
	if err := r.state.CheckEpoch(e); err != nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.state.Inflight {
		if r.state.Inflight[i].PacketID == id {
			r.state.Inflight[i].State = st
			return true
		}
	}
	return false
}

// PushQueued 把一条消息放进待发队列。负载、属性与订阅标识会被复制。
func (r *Runtime) PushQueued(e cluster.Epoch, m QueuedMsg) error {
	return r.PushQueuedBounded(e, m, 100)
}

func (r *Runtime) PushQueuedBounded(e cluster.Epoch, m QueuedMsg, limit int) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if limit <= 0 {
		limit = 100
	}
	if len(r.state.Queued) >= limit {
		return ErrQueuedFull
	}
	if r.detached {
		return ErrDetached
	}
	// 字节数增量维护，不每次重新遍历整条队列。
	//
	// 重新遍历会让入队 N 条累计 O(N²)，而这一步在**发布路径**上——
	// 正是离线队列拆成单条记录要避开的那个形状。
	charge := int64(queuedBytes(m))
	if r.queuedBytes+charge > MaxQueuedBytes {
		return ErrQueuedFull
	}
	if r.queueBudget != nil && !r.queueBudget.reserve(charge) {
		return ErrQueuedFull
	}
	r.queuedBytes += charge
	m.Payload = append([]byte(nil), m.Payload...)
	m.Props = append([]byte(nil), m.Props...)
	m.SubIDs = append([]uint32(nil), m.SubIDs...)
	r.state.Queued = append(r.state.Queued, m)
	return nil
}

// CheckQueuedLimit 对恢复回来的与新来的待发消息适用同一组上限。
// 多个分组让调用方把在线积压与离线检查点分别计入。
func CheckQueuedLimit(limit int, groups ...[]QueuedMsg) error {
	return CheckQueuedAdmission(limit, 0, 0, groups...)
}

// CheckQueuedAdmission 合并「已经在存储里的离线队列」与「在线积压」做准入。
//
// 两边都计入条数与字节上限。字节那一条也要合并，否则离线队列能积到
// **恢复不回来**的程度：重连时 ClaimQueued 把整批搬进内存，那时 CONNECT
// 路径上的校验会拒绝连接，于是设备永远连不上，只能靠运维介入。入队时就
// 拦住比那个结局好。
//
// offlineCount 与 offlineBytes 由调用方给出聚合值，不要求调用方把队列
// 解码一遍：持久实现按**键**数条数、按 value 长度累加字节，两者都在一次
// 前缀扫描里拿到。这很重要——这条判定在发布路径上，而离线队列拆成一条
// 消息一条记录的全部理由就是让入队是一次小写入；按 value 解码会把累计
// O(N²) 的解码成本加回来，集群下还落在分片的 apply 侧（CLU-125 已归因
// apply 侧就是建连吞吐的瓶颈）。
//
// **代价写明**：离线侧量的是存储占用（JSON，负载走 base64），在线侧量的是
// 结构化估算，两者同量级但不相等。所以这个上限是一道粗粒度的保护而不是
// 精确配额，判据不要卡在边界上。
func CheckQueuedAdmission(limit, offlineCount, offlineBytes int, online ...[]QueuedMsg) error {
	if limit <= 0 {
		limit = 100
	}
	if offlineCount > limit || offlineBytes > MaxQueuedBytes {
		return ErrQueuedFull
	}
	count, bytes := offlineCount, offlineBytes
	for _, msgs := range online {
		for _, m := range msgs {
			count++
			bytes += queuedBytes(m)
			if count > limit || bytes > MaxQueuedBytes {
				return ErrQueuedFull
			}
		}
	}
	return nil
}

func queuedBytes(m QueuedMsg) int {
	return 128 + len(m.Topic) + len(m.Payload) + len(m.Props) + 4*len(m.SubIDs)
}

// PopQueued 取出待发队列的第一条。
func (r *Runtime) PopQueued(e cluster.Epoch) (QueuedMsg, bool) {
	if err := r.state.CheckEpoch(e); err != nil {
		return QueuedMsg{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.state.Queued) == 0 {
		return QueuedMsg{}, false
	}
	m := r.state.Queued[0]
	n := int64(queuedBytes(m))
	r.queuedBytes -= n
	if r.queueBudget != nil {
		r.queueBudget.release(n)
	}
	r.state.Queued[0] = QueuedMsg{}
	r.state.Queued = r.state.Queued[1:]
	return m, true
}

// TakeQueued 取走全部待发消息，会话里的队列清空。
func (r *Runtime) TakeQueued(e cluster.Epoch) []QueuedMsg {
	if err := r.state.CheckEpoch(e); err != nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	q := r.state.Queued
	r.releaseQueueBudget()
	r.state.Queued = nil
	return q
}

// QueuedSnapshot 返回待发队列的深拷贝。
func (r *Runtime) QueuedSnapshot() []QueuedMsg {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.state.Queued) == 0 {
		return nil
	}
	out := make([]QueuedMsg, len(r.state.Queued))
	for i, m := range r.state.Queued {
		m.Payload = append([]byte(nil), m.Payload...)
		m.Props = append([]byte(nil), m.Props...)
		m.SubIDs = append([]uint32(nil), m.SubIDs...)
		out[i] = m
	}
	return out
}

// ReplaceQueued 用快照替换待发队列。只有接管会用到。
func (r *Runtime) ReplaceQueued(e cluster.Epoch, msgs []QueuedMsg) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var next int64
	for _, m := range msgs {
		next += int64(queuedBytes(m))
	}
	if r.queueBudget != nil {
		delta := next - r.queuedBytes
		if delta > 0 && !r.queueBudget.reserve(delta) {
			return ErrQueuedFull
		}
		if delta < 0 {
			r.queueBudget.release(-delta)
		}
	}
	r.queuedBytes = next
	r.state.Queued = msgs
	return nil
}

// CloneState 返回会话状态的深拷贝，拷贝期间与在途表、队列的改动互斥。
//
// 落盘可能发生在连接自己的读协程或发布者的投递协程上。
// 直接把 State 指针交给存储会让编码与追加撞在同一片切片上。
func (r *Runtime) CloneState() *State {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.state.Clone()
}

func cloneInflight(m InflightMsg) InflightMsg {
	m.Payload = append([]byte(nil), m.Payload...)
	m.Props = append([]byte(nil), m.Props...)
	return m
}

func cloneInflightSlice(in []InflightMsg) []InflightMsg {
	if len(in) == 0 {
		return nil
	}
	out := make([]InflightMsg, len(in))
	for i := range in {
		out[i] = cloneInflight(in[i])
	}
	return out
}

// SetOnClose 注册断开回调，用于触发遗嘱与生命周期事件。
func (r *Runtime) SetOnClose(fn func(cluster.EvictReason)) {
	r.mu.Lock()
	r.onClose = fn
	r.mu.Unlock()
}

// Close 断开连接并解绑。幂等：重复调用不会重复触发回调。
//
// 状态本身不在此处销毁——它依过期间隔由会话存储决定去留。
func (r *Runtime) Close(nowUnixMs int64, why cluster.EvictReason) error {
	var err error
	r.closeOnce.Do(func() {
		r.mu.Lock()
		conn, fn := r.conn, r.onClose
		r.conn = nil
		r.detached = true
		r.releaseQueueBudget()
		r.queueBudget = nil
		r.state.DisconnectUnixMs = nowUnixMs
		r.mu.Unlock()

		if conn != nil {
			err = conn.Close()
		}
		if fn != nil {
			fn(why)
		}
	})
	return err
}

// Detached 报告运行时是否已解绑。
func (r *Runtime) Detached() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.detached
}

// Store 是会话状态的持久化接口。
//
// 单机默认实现把状态留在内存（节点故障即丢失，该行为须在文档首屏声明，
// 见 PRD ARCH-005）；可选的复制后端在 v0.4 提供。
// 接口在 v0.1 就要存在，因为"从哪里恢复会话"会影响接管流程的形状。
type Store interface {
	// SaveQueuedBounded 把新的在线积压与存储里那份离线队列合并做限额判定，
	// 判定与写入在同一个事务里。st.Queued 必须为 nil（nil 的约定是「这次不
	// 碰队列」）；被拒时检查点必须一个字节都没动。
	SaveQueuedBounded(ctx context.Context, st *State, limit int) error
	// SaveResumed 在替换之前先核对「我们读到的那份是否还在」，两步在同一个
	// 事务（或同一条复制命令）里。expected 为 nil 表示要求那条记录仍然不存在。
	// liveEpoch 非零表示这是一次本地接管，此时改用 epoch 比较——存储里那份
	// 不得比被接管的运行时更新。
	SaveResumed(ctx context.Context, st, expected *State, liveEpoch cluster.Epoch) error
	// AppendQueuedBounded 按权威的在线积压与离线队列判限额，并只在 epoch 仍然
	// 匹配时在同一个事务里追加。
	//
	// 两种拒绝合并成同一个 ErrQueuedFull：队列真的满了，以及这个 clientId 的
	// epoch 已被一次重连推高。调用方对两者的处置相同（记成「这一份没入队」），
	// 所以不值得为区分它们在接口上开第二个错误——注意 epoch 那一支的含义是
	// 「设备正在上线」，消息该走在线投递。
	AppendQueuedBounded(clientID string, msg QueuedMsg, limit int, epoch cluster.Epoch) error
	// MarkDisconnected 只在一条 epoch **恰好相等**的既有记录上改断开时刻。
	// 协议状态与两条队列都必须保留——它的用处正是「不要把运行时那份写回去」。
	MarkDisconnected(clientID string, epoch cluster.Epoch, nowMs int64) error
	// ClaimQueued 把离线队列原子地挪进给定会话的 PendingQueued 检查点。
	// 返回之后崩溃不得丢消息——所以「存检查点」与「删离线记录」必须同一个事务。
	ClaimQueued(st *State) ([]QueuedMsg, error)
	// Load 取出会话状态。
	Load(ctx context.Context, clientID string) (*State, bool, error)
	// Save 保存会话状态。实现须校验 epoch，拒绝来自已被接管会话的写入。
	Save(ctx context.Context, st *State) error
	// Replace 原子地删掉既有记录并写入 st。与 Save 一样，
	// 实现须校验 epoch，拒绝来自已被接管会话的替换。
	//
	// 持久会话的 clean start 用它，而不是 Delete 再 Save：后者在集群下
	// 是**两条**复制日志，而且中间那一瞬存储里没有这个会话——此时另一个
	// 节点的读会判定"没有会话"。一条命令就没有那个中间态。
	Replace(ctx context.Context, st *State) error
	// Delete 删除会话状态。
	Delete(ctx context.Context, clientID string, e cluster.Epoch) error
	// Expire 清理已过期的会话，返回清理条数。
	Expire(ctx context.Context, nowUnixMs int64) (int, error)
	// AppendQueued 往离线队列尾部追加一条消息。
	//
	// 单独一个方法而不是"改 State.Queued 再 Save"：后者在发布路径上
	// 要把整份会话重新编码落盘（N 条累计 O(N²)），集群下还要把上百 KB
	// 的会话提进复制日志。
	AppendQueued(clientID string, m QueuedMsg) error
	// TakeQueued 取出并清空离线队列，重连时补发用。
	TakeQueued(clientID string) ([]QueuedMsg, error)
}

// SetDisconnectTime 在运行时的锁下写断开时刻，与检查点快照串行。
func (r *Runtime) SetDisconnectTime(now int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.DisconnectUnixMs = now
}

// BindQueueBudget 把恢复回来的积压记进节点预算，之后才允许新的投递。
// 顺序反了的话，一份已恢复的积压会先被投递再被记账，预算就超了。
func (r *Runtime) BindQueueBudget(b *QueueBudget) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.queueBudget != nil {
		return nil
	}
	// 直接用 queuedBytes：它从 NewRuntime 起就等于队列总字节，不必再遍历
	// 一遍（遍历过还得记得把结果同时写回这个字段，而漏写正是上一版的缺陷）。
	if b != nil && !b.reserve(r.queuedBytes) {
		return ErrQueuedFull
	}
	r.queueBudget = b
	return nil
}

// releaseQueueBudget 把本运行时占的预算全额归还并把记账归零。
//
// 调用方必须在此之后让队列也变空或交给别人（TakeQueued 清空、AdoptQueued
// 转交、Close 之后不再有入队）——否则记账与队列内容就不一致了。
func (r *Runtime) releaseQueueBudget() {
	if r.queueBudget != nil {
		r.queueBudget.release(r.queuedBytes)
	}
	r.queuedBytes = 0
}

// AdoptQueued 在本地接管时把现有积压**连同它已占的预算**一起转过来。
// 不转预算而是重新计一遍的话，同一份积压被记两次，一次正常的交接会因为
// 「预算不足」被拒。
func (r *Runtime) AdoptQueued(e cluster.Epoch, prev *Runtime) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	if r == prev {
		return nil
	}
	prev.mu.Lock()
	defer prev.mu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.queueBudget != nil && r.queueBudget != prev.queueBudget {
		return ErrQueuedFull
	}
	r.releaseQueueBudget()
	r.queueBudget = prev.queueBudget
	// 队列与它的字节记账必须一起过来。只转预算占用、不转 queuedBytes 的那
	// 一版让接管后的每会话上限按空队列判（见 queuedBytes 的不变量说明）。
	r.queuedBytes = prev.queuedBytes
	prev.queuedBytes = 0
	r.state.Queued = prev.state.Queued
	prev.state.Queued = nil
	return nil
}

// storedBytes 估算一批消息在存储里占多少字节。
//
// 内存实现没有编码过程，所以用结构化估算加一个 base64 的膨胀系数（JSON
// 把负载编成 base64，约 4/3）。它与持久实现用的 len(value) 同量级但不相
// 等——CheckQueuedAdmission 的注释写明了这是一道粗粒度保护。三个实现必须
// 用同一个数量级的度量，否则 broker 的用例在内存实现上全绿而集群里是另一
// 套语义（与 MemStore.checkWriteEpoch 同一条理由）。
func storedBytes(msgs []QueuedMsg) int {
	n := 0
	for _, m := range msgs {
		n += queuedBytes(m) + (len(m.Payload)+len(m.Props))/3
	}
	return n
}
