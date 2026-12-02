// Package retainedsync 把保留消息同步到其他节点，并与它们对账。
//
// 为什么它自己一个包：这件事原先是 internal/server 上的九个方法加七个
// 字段，而那个结构体同时还是 HTTP 管理面、复制组装配与全部后台协程的
// 宿主。于是"保留消息跨节点"这件事没有边界——它能看见整个节点，而想单独
// 验证它就得先装一个完整的 Server。
//
// 搬出来之后它只需要四样东西：一个路由器（本地的保留表在那里）、一个往
// 对端发消息的出口、一个冷层（装载用，可以没有）、一个时钟。宿主从中换到
// 的是：对账的判定可以在不起任何监听的情况下验（见 reconciler 那几条
// 用例），而宿主只剩下"在通告循环里调三个方法"。
//
// 三条路合起来才是完整的同步，缺一条的后果各不相同：
//
//   - 事件广播（MQTT-122）：写入或清除时把那一条推给全部对端。它在发布
//     路径上，所以只入队不等网络（契约 05），队列满就丢并计数；
//   - 新对端出现时的全量 dump（CLU-108）：新节点加入、或重启后计数器
//     落后时把它抬上来；
//   - 摘要对账（MQTT-163）：稳态下丢掉的那条广播靠它自愈。没有它，
//     那个节点一直缺这一条，直到该主题下一次发布，而两边都不报错。
package retainedsync

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/router"
)

const (
	// batchLimit 是一条 mesh 消息里最多装多少条保留消息。
	//
	// dump 不能一条消息装下整个集合（CLU-108）：集合可能上万条、每条
	// KB 级，而 mesh 与消息帧共用同一条 TLS 连接——一条巨型消息会把正常
	// 的投递堵在后面。按条数而不是字节数分片，是因为条数在发送侧是现成的。
	batchLimit = 64

	// sweepInterval 是回收周期。
	//
	// 五分钟：墓碑的 TTL 是一小时，过期判定本来就在读侧即时生效，所以
	// 这里只是回收内存，不需要密集。
	sweepInterval = 5 * time.Minute

	// mismatchRounds 是判定"真的分歧"所需的连续不等轮数。
	//
	// 摘要不等在正常运行里**随时**发生：一次发布到达对端要一个广播往返，
	// 而通告周期比它短。所以一轮不等什么也不说明，拉全量更是浪费。取 3
	// 是因为稳态下的分歧不会自己消失，而瞬态的至多持续一轮。
	mismatchRounds = 3

	// resyncMinIntervalMs 是对同一个对端两次请求全量之间的最小间隔。
	//
	// 没有它，一个真的修不好的分歧（比如对端的集合里有一条本节点永远
	// 算不出同样摘要的记录）会变成每三轮一次全量 dump，而 dump 与消息
	// 帧共用同一条 TLS 连接。限速把它退化成"偶尔一次"，而指标仍然在涨，
	// 于是问题可见但不伤运行。
	//
	// 单位是毫秒而不是 Duration：判据用的是注入的那个时钟，测试要能把
	// 一分钟拨过去而不是真的等一分钟。
	resyncMinIntervalMs int64 = 60 * 1000

	// queueSize 是待广播队列的长度。
	//
	// 有界是硬要求而不是调优：入队发生在发布路径上，而那条路径不许等
	// 网络（契约 05）。满了只能丢——丢的后果由摘要对账兜住。
	queueSize = 1024
)

// Mesh 是往对端发消息的出口。集群模式下由复制组提供。
//
// 只声明用到的两个方法，而不是直接依赖 cluster.TLSGroup：本包不需要知道
// 复制组还能做别的什么，而窄接口让它在测试里是二十行的替身。
type Mesh interface {
	SendMesh(to cluster.NodeID, p cluster.MeshPayload) error
	// Peers 是当前的对端列表。广播要发给全部对端，而成员是会变的。
	Peers() []cluster.NodeID
}

// ColdStore 是保留消息的持久层：装载进内存，以及接住写穿透。
//
// 两件事在同一个接口上，因为它们必须是同一个库——装载从 A 读、写穿透写到
// B 的后果是重启之后保留消息回到上一次装载时的样子，而没有任何位置报错。
type ColdStore interface {
	router.RetainedSink
	LoadInto(*router.RetainedStore) (int, router.Version, error)
}

// Options 是装配参数。
type Options struct {
	// Router 必须非 nil：本地的保留表与 Lamport 计数器都在它身上。
	Router *router.Router
	// Mesh 为 nil 表示单机。那时广播、dump 与对账全都不发生，而回收
	// 照旧——墓碑在单机下也会产生（清除走的是同一条路）。
	Mesh Mesh
	// Cold 为 nil 表示不从持久层装载（测试里的内存实例）。
	Cold ColdStore
	// NowMs 是注入的时钟（Unix 毫秒）。
	NowMs func() int64
	// Logger 为 nil 时不记日志。
	Logger *slog.Logger
}

// Syncer 是一个节点上的保留消息同步器。
type Syncer struct {
	rt   *router.Router
	mesh Mesh
	cold ColdStore
	now  func() int64
	log  *slog.Logger

	// queue 是待广播的变更。见 queueSize 的说明。
	queue chan cluster.RetainedUpdate

	// mu 保护与接收协程共享的那三样。通告循环与 mesh 的接收路径是两个
	// 协程：摘要在后者记下、在前者比较。
	mu          sync.Mutex
	peerDigest  map[cluster.NodeID]router.RetainedDigest
	dumpWanted  map[cluster.NodeID]bool
	mismatchCnt map[cluster.NodeID]int
	lastSyncMs  map[cluster.NodeID]int64
	// lastLocal 是上一轮本节点自己的摘要，见 BeginRound。
	lastLocal    router.RetainedDigest
	hasLastLocal bool

	drops      atomic.Uint64
	mismatches atomic.Uint64
	resyncs    atomic.Uint64
	sendFailed atomic.Uint64
}

// New 装配一个同步器。
func New(opt Options) *Syncer {
	if opt.Router == nil {
		panic("retainedsync: 缺少 router")
	}
	if opt.NowMs == nil {
		opt.NowMs = func() int64 { return 0 }
	}
	if opt.Logger == nil {
		opt.Logger = slog.New(slog.DiscardHandler)
	}
	s := &Syncer{
		rt: opt.Router, mesh: opt.Mesh, cold: opt.Cold,
		now: opt.NowMs, log: opt.Logger,
		peerDigest:  map[cluster.NodeID]router.RetainedDigest{},
		dumpWanted:  map[cluster.NodeID]bool{},
		mismatchCnt: map[cluster.NodeID]int{},
		lastSyncMs:  map[cluster.NodeID]int64{},
	}
	if opt.Mesh != nil {
		s.queue = make(chan cluster.RetainedUpdate, queueSize)
	}
	return s
}

// Attach 把本同步器接到路由层的保留表上。
//
// 顺序是先装载、后挂钩：装载走 Replace 本来就不触发复制，但顺序写成这样
// 是为了让这件事不依赖 Replace 的实现细节。SeedVersion 不是可选的——计数
// 器从 0 重新开始会让新发布的保留消息拿到版本 1，而覆盖判定是"版本更大
// 才覆盖"，于是新消息被恢复出来的旧消息挡住并静默丢失。
// 返回装载的条数与版本水位：水位进启动日志，它是排查"保留消息重启后
// 变了"的第一个数。
func (s *Syncer) Attach() (int, router.Version, error) {
	n := 0
	var maxVer router.Version
	if s.cold != nil {
		loaded, v, err := s.cold.LoadInto(s.rt.Retained())
		if err != nil {
			return 0, router.Version{}, err
		}
		n, maxVer = loaded, v
		s.rt.SeedVersion(maxVer)
	}
	if s.mesh != nil {
		s.rt.Retained().SetReplicator(s.Broadcast)
	}
	if s.cold != nil {
		s.rt.Retained().SetSink(s.cold)
	}
	return n, maxVer, nil
}

// Reload 从持久层重新装载保留消息（CLU-107）。
//
// Raft 快照安装是整库替换，而冷层、会话与 retained 在同一个 bbolt 里；
// 装载只在启动时跑一次。于是装完快照后磁盘上的 retained 已经是 leader
// 的，而内存里还是自己的——这个不一致今天就在，只是 retained 不跨节点
// 所以没人看得见，接上之后它的表现是"重启后 retained 变了"。
func (s *Syncer) Reload() (int, error) {
	if s.cold == nil {
		return 0, nil
	}
	n, maxVer, err := s.cold.LoadInto(s.rt.Retained())
	if err != nil {
		return 0, err
	}
	s.rt.SeedVersion(maxVer)
	return n, nil
}

// Broadcast 把一条保留消息的变更排进待广播队列。
//
// 它在**发布路径**上被调用（路由层的复制钩子），所以只入队不阻塞：
// 契约 05 禁止发布路径等网络。队列满就丢并计数——丢一条的后果是那个主题
// 在部分节点上缺失，而这正是摘要对账要自愈的那件事（MQTT-163）。
func (s *Syncer) Broadcast(topic string, m *router.Message) {
	if s.queue == nil || topic == "" {
		return
	}
	u := cluster.RetainedUpdate{
		Topic: topic, Payload: m.Payload, Props: m.Props, QoS: m.QoS,
		Counter: m.Version.Counter, Node: m.Version.Node,
		ExpiryUnixMs: m.ExpiryUnixMs, StoredAtUnixMs: m.StoredAtUnixMs,
	}
	select {
	case s.queue <- u:
	default:
		s.drops.Add(1)
	}
}

// RunBroadcast 把排队的保留消息变更批量广播出去。
//
// 批量而不是一条一发：设备批量上线时 retained 发布是突发的，一条一个
// mesh 消息会把那条 TLS 连接打满。
func (s *Syncer) RunBroadcast(ctx context.Context) {
	if s.queue == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case first, ok := <-s.queue:
			if !ok {
				return
			}
			s.sendBatch(s.collect(first))
		}
	}
}

// flushOnce 把队首那一批发出去，队列为空时返回假。
//
// 它存在只为让测试不必起协程再赌时序：判据是"排出来的那一批发给了谁"，
// 而那与"这件事是不是在另一个协程上做的"无关。
func (s *Syncer) flushOnce() bool {
	if s.queue == nil {
		return false
	}
	select {
	case first := <-s.queue:
		s.sendBatch(s.collect(first))
		return true
	default:
		return false
	}
}

// collect 从 first 起攒满一批。
func (s *Syncer) collect(first cluster.RetainedUpdate) []cluster.RetainedUpdate {
	batch := []cluster.RetainedUpdate{first}
	for drained := false; !drained && len(batch) < batchLimit; {
		select {
		case next := <-s.queue:
			batch = append(batch, next)
		default:
			drained = true
		}
	}
	return batch
}

// sendBatch 把一批变更发给全部对端。
//
// 一个对端失败不影响其他对端：它们各自的缺失各自由对账补上，而为了一个
// 慢节点放弃其余节点会把一次发送失败放大成全网缺这一批。
func (s *Syncer) sendBatch(batch []cluster.RetainedUpdate) {
	p := cluster.MeshPayload{Retained: batch}
	for _, peer := range s.mesh.Peers() {
		if err := s.mesh.SendMesh(peer, p); err != nil {
			s.sendFailed.Add(1)
			s.log.Debug("保留消息广播失败",
				"对端", string(peer), "条数", len(batch),
				"错误", err.Error())
		}
	}
}

// RunSweep 周期性回收过期的保留消息与到期的墓碑。
//
// 回收不分单机与集群：过期的保留消息两边都要回收，而墓碑在单机下也会
// 产生（清除走的是同一条路）。
func (s *Syncer) RunSweep(ctx context.Context) {
	t := time.NewTicker(sweepInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n := s.rt.Retained().Sweep(); n > 0 {
				s.log.Debug("已回收保留消息", "条数", n)
			}
		}
	}
}

// ApplyRemote 把远端送来的保留消息更新合并进本地。
func (s *Syncer) ApplyRemote(ups []cluster.RetainedUpdate) {
	store := s.rt.Retained()
	for _, u := range ups {
		if u.Topic == "" {
			continue
		}
		v := router.Version{Counter: u.Counter, Node: u.Node}
		// Lamport 的接收规则：先把本地计数器抬到不低于对端（MQTT-123）。
		// 不抬的后果是一个刚重启的节点发出的新 retained 被对端更老的那条
		// 盖掉，而它自己不知道。
		s.rt.SeedVersion(v)
		// 走 Apply 而不是 Set：再广播回去会让两个节点之间无限弹
		// （与帧的"不再转发"同理，CLU-077）。
		store.Apply(u.Topic, &router.Message{
			Topic: u.Topic, Payload: u.Payload, Props: u.Props,
			QoS: u.QoS, Retain: true,
			ExpiryUnixMs: u.ExpiryUnixMs, StoredAtUnixMs: u.StoredAtUnixMs,
		}, v)
	}
}

// Dump 把本节点的保留消息全量发给一个对端。
//
// 两个触发条件共用这一条路：新对端出现（CLU-108），以及对端按摘要请求
// 补齐（MQTT-163）。只该有一个实现——分开写的话，分片、日志与失败处置
// 早晚会只改一边。
//
// **含墓碑**：漏掉墓碑的话"补齐"反而会把已清除的主题复活（MQTT-124）。
// 这一条由 router.RetainedStore.All 保证。
func (s *Syncer) Dump(peer cluster.NodeID) {
	if s.mesh == nil {
		return
	}
	all := s.rt.Retained().All()
	if len(all) == 0 {
		return
	}
	sent := 0
	batch := make([]cluster.RetainedUpdate, 0, batchLimit)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := s.mesh.SendMesh(peer, cluster.MeshPayload{Retained: batch}); err != nil {
			s.sendFailed.Add(1)
			s.log.Debug("保留消息全量发送失败",
				"对端", string(peer), "条数", len(batch), "错误", err.Error())
			return
		}
		sent += len(batch)
	}
	for _, m := range all {
		batch = append(batch, cluster.RetainedUpdate{
			Topic: m.Topic, Payload: m.Payload, Props: m.Props, QoS: m.QoS,
			Counter: m.Version.Counter, Node: m.Version.Node,
			ExpiryUnixMs: m.ExpiryUnixMs, StoredAtUnixMs: m.StoredAtUnixMs,
		})
		if len(batch) == batchLimit {
			flush()
			batch = batch[:0]
		}
	}
	flush()
	s.log.Info("已向对端发送保留消息全量",
		"对端", string(peer), "条数", sent, "总数", len(all))
}

// OnAnnounce 处理一条通告里与保留消息有关的部分。
//
// 它跑在 mesh 的**接收**路径上，所以只记不算：扫整个集合或者按对端发
// 全量都不能在这里做。真正的比对与 dump 在通告循环里（BeginRound 与
// TakeDumpRequests）。
func (s *Syncer) OnAnnounce(from cluster.NodeID, p cluster.MeshPayload) {
	if len(p.Retained) > 0 {
		s.ApplyRemote(p.Retained)
	}
	if from == "" {
		return
	}
	s.mu.Lock()
	// 带过摘要才记。没带过的是旧版本的节点，对它判定分歧等于每轮都判定
	// 一次——空集合的摘要正是条数 0、和 0，而旧节点根本不填这两个字段。
	if p.RetainedDigestSet {
		s.peerDigest[from] = router.RetainedDigest{
			Entries: p.RetainedEntries, Sum: p.RetainedDigest,
		}
	}
	if p.RetainedSync {
		s.dumpWanted[from] = true
	}
	s.mu.Unlock()
}

// TakeDumpRequests 取走并清空对端发来的全量请求。
func (s *Syncer) TakeDumpRequests() map[cluster.NodeID]bool {
	s.mu.Lock()
	reqs := s.dumpWanted
	s.dumpWanted = map[cluster.NodeID]bool{}
	s.mu.Unlock()
	return reqs
}

// Forget 在对端离开成员列表之后忘掉它的一切（CLU-101）。
func (s *Syncer) Forget(peer cluster.NodeID) {
	s.mu.Lock()
	delete(s.peerDigest, peer)
	delete(s.dumpWanted, peer)
	delete(s.mismatchCnt, peer)
	delete(s.lastSyncMs, peer)
	s.mu.Unlock()
}

// Round 是通告循环的一轮对账。
//
// 它由 BeginRound 产生，只在那一个协程里用。摘要每轮算一次而不是每个
// 对端算一次：它要扫整个集合。
type Round struct {
	sy     *Syncer
	digest router.RetainedDigest
	// stable 表示本地集合这一轮没变。见 BeginRound。
	stable bool
}

// BeginRound 算出本轮的摘要并开始一轮对账。
//
// 本地集合这一轮变过就是**不稳定**，那时任何不等都可能只是传播窗口。
// 少了这一条的后果不是误报一次，而是持续误报：一个每轮都有 retained
// 写入的集群里摘要几乎永远不等，于是每三轮就对每个对端拉一次全量，而
// 集合其实一直在收敛。表现是"集群一忙起来内网流量就翻几倍"。
func (s *Syncer) BeginRound() Round {
	d := s.rt.Retained().Digest()
	s.mu.Lock()
	stable := s.hasLastLocal && s.lastLocal.Equal(d)
	s.lastLocal, s.hasLastLocal = d, true
	if !stable {
		clear(s.mismatchCnt)
	}
	s.mu.Unlock()
	return Round{sy: s, digest: d, stable: stable}
}

// Fill 把本轮的摘要填进一条待发送的通告。
func (r Round) Fill(p *cluster.MeshPayload) {
	p.RetainedDigestSet = true
	p.RetainedDigest = r.digest.Sum
	p.RetainedEntries = r.digest.Entries
}

// WantsDumpFrom 判断这一轮要不要请求某个对端补一份全量。
//
// 调用它有副作用（记一次不等、记一次请求时刻），所以每个对端每轮只许
// 调一次。
func (r Round) WantsDumpFrom(peer cluster.NodeID) bool {
	s := r.sy
	s.mu.Lock()
	defer s.mu.Unlock()
	remote, known := s.peerDigest[peer]
	if !known {
		return false
	}
	if r.digest.Equal(remote) {
		delete(s.mismatchCnt, peer)
		return false
	}
	s.mismatches.Add(1)
	if !r.stable {
		return false
	}
	// 计数停在阈值上，不继续涨：被限速挡住的那些轮如果照样累加，这个数
	// 就是"分歧持续了多久"而不是判据，而判据只需要知道它到没到。
	if n := s.mismatchCnt[peer]; n < mismatchRounds {
		s.mismatchCnt[peer] = n + 1
	}
	if s.mismatchCnt[peer] < mismatchRounds {
		return false
	}
	nowMs := s.now()
	// 限速窗口内不请求，但**计数留着**：分歧一直在，窗口一开就该立刻再
	// 补一次，而不是重新数三轮——那会让每次补齐之间多出三个通告周期。
	if at, ok := s.lastSyncMs[peer]; ok && nowMs-at < resyncMinIntervalMs {
		return false
	}
	s.mismatchCnt[peer] = 0
	s.lastSyncMs[peer] = nowMs
	s.resyncs.Add(1)
	s.log.Info("保留消息摘要持续不一致，请求对端补一份全量",
		"对端", string(peer),
		"本地条数", r.digest.Entries, "对端条数", remote.Entries)
	return true
}

// Stats 是暴露给指标的那几个数。
type Stats struct {
	// Drops 是因队列满而丢弃的广播数（MQTT-126）。
	Drops uint64
	// SendFailures 是广播或 dump 发送失败的次数。
	SendFailures uint64
	// Mismatches **正常非零**：一次发布到达对端要一个广播往返，而通告
	// 周期比它短，于是稳定运行的集群里这个数也在慢慢涨。
	Mismatches uint64
	// Resyncs 才意味着稳态下真的丢过增量。两个数不能合成一个——合了就
	// 只能在"看起来一直有问题"和"看不出有问题"之间选一个。
	Resyncs uint64
}

// Stats 返回当前计数。
func (s *Syncer) Stats() Stats {
	return Stats{
		Drops:        s.drops.Load(),
		SendFailures: s.sendFailed.Load(),
		Mismatches:   s.mismatches.Load(),
		Resyncs:      s.resyncs.Load(),
	}
}
