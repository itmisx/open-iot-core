package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itmisx/open-iot-core/internal/metrics"

	"github.com/lni/dragonboat/v4"
	dbconfig "github.com/lni/dragonboat/v4/config"
	sm "github.com/lni/dragonboat/v4/statemachine"
)

// 分区组（CLU-006）。会话与离线队列按 clientId 哈希分到若干个分片，
// 每个分片是一条独立的 raft 日志。
//
// 为什么要分片：会话的写入频率跟着消息走，而单条 raft 日志的写入是
// 每秒数千（见 03-cluster.md）。分片把它摊到 N 条独立日志上，吞吐随
// N 线性增长——这正是换到 dragonboat 的理由，它的多分片共享同一套
// 传输与批量落盘，起 N 个 NodeHost 就把这个收益白扔了。
//
// 为什么**不**分放置：每个分片都由全部节点承载（副本因子等于节点数）。
// 于是 CONNECT 时读会话仍然是本地读——契约 05 要求连接路径不发 RPC，
// 而"先问哪个节点有这个会话"恰好是一次 RPC。分片在这里只为并行写入。
//
// 分片号从 shardSessionBase 起，与元数据组（1）错开。

const (
	// shardSessionBase 是会话分片的起始号。
	//
	// 从 16 起而不是 2：留出低位号给后续可能的其他用途（比如把影子
	// 也挪出元数据组），免得那时要改已经落盘的分片号——分片号是写进
	// 数据目录的，改它等于让既有部署认不出自己的日志。
	shardSessionBase uint64 = 16
	// defaultSessionShards 是默认分片数。
	//
	// 8 是个折中：心跳与 fsync 的放大随分片数线性增长（dragonboat 会
	// 按对端合批，但不是零成本），而 8 条日志已经把单组的每秒数千抬到
	// 万级。真要更高再加，分片数是配置项。
	defaultSessionShards uint64 = 8
)

// ShardOptions 是会话分片组的构造参数。
type ShardOptions struct {
	State *PlacementState
	// PlacementSource 必须在元数据读屏障后返回权威记录，不得回显 RPC 输入。
	PlacementSource func(context.Context) (PlacementState, error)
	// ConfirmSourceFence checks authorized and locally applied fence state; caller adds leader barriers.
	ConfirmSourceFence  func(context.Context, uint64, NodeID, uint64) error
	ConfirmIngressFence func(context.Context, NodeID, uint64) error
	// PlacementCapabilities 仅声明服务层实际装配的额外能力；缺省不推断服务围栏。
	PlacementCapabilities func() []string
	// PlacementParticipants 返回权威控制面服务成员；协商仍包含全部新旧数据节点。
	PlacementParticipants func(context.Context) ([]NodeID, error)
	// PlacementAuthorize 在控制动作与本地成员变更前检查持久协商证据。
	// 服务装配时必须提供；能力探测不调用它，避免首次协商循环依赖。
	PlacementAuthorize func(context.Context, PlacementState) error
	// PrepareMetadataVotersAuthorize须核对复制的全参与者能力证据，不能
	// 仅凭远端请求允许不可逆提高本地读取版本。
	PrepareMetadataVotersAuthorize func(context.Context, PlacementState) error
	// 零本地副本接入须先核验全组复制证据，再持久化最低读取版本。
	PrepareDataAccessAuthorize func(context.Context, PlacementState) error
	// PlacementOmissions returns freshly verified permanent fences, never mere unreachable nodes.
	PlacementOmissions func(context.Context, PlacementState) (map[NodeID]uint64, error)
	// PrepareReplica 在状态机 Open 内调用；fresh 为新生命期。实现须把
	// 身份标记与物化状态重置原子提交，且同身份重试不得再次清空。
	PrepareReplica func(shard, replica uint64, fresh bool) error
	// Layout 非空时配置只提供本地身份，实际放置来自已提交的复制布局。
	Layout *ShardLayout
	// Base 是本组第一个 Dragonboat shard ID。0 保持会话历史值 16。
	Base uint64
	// LayoutName 是独立的持久化布局文件名。空值保持 session-layout.json。
	LayoutName string
	// Label 只用于启动错误。空值为“会话”。
	Label string
	// Count 是分片数。0 取默认值。
	Count uint64
	// ReplicationFactor 是每个 cell 的副本数。0 保持历史行为：所有节点
	// 承载全部分片，于是读一定是本地读。
	//
	// 非零值参与初始放置，静态布局守卫拒绝直接改配置重算。
	// 在线变更通过版本 2 复制布局逐副本迁移，不能绕过身份与路由交接。
	//
	// 校验与取值建议在 config.ReplicationConfig 那两个字段上，不在这里
	// 重复一遍——两处说法里总有一处会旧，这一行原先就是那个旧的。
	ReplicationFactor int
	// Replicas 与 Peers 同元数据组：共识层按副本号认成员。
	Replicas map[NodeID]uint64
	Peers    map[NodeID]string
	// Bootstrap 为真时用 Peers 建组，否则以 join 方式启动。
	Bootstrap bool

	// ApplyBatch 整批应用已提交日志，非空时**取代** Apply（CLU-125）。
	//
	// 分批的全部意义是 fsync 的次数：逐条交给状态机时每条一次事务提交，
	// 而每个分片只有一个 apply 协程、循环里是串行的，于是可合并的并发度
	// 等于分片数。实测单副本 8 分片 187 条/秒，而同一条路径上换成不落盘
	// 的状态机是 13772 条/秒——余量全在这里（见 docs/baseline/throughput.md）。
	//
	// 实现方要保证的两件事与 Apply 相同，只是作用域变成整批：批内后一条
	// 要看得见前一条的效果（CLU-115），每条的判定值要逐条回填（CLU-116）。
	// 出错即整批不生效，并由本组按致命错误处理。
	ApplyBatch func(shard uint64, ents []ShardEntry) error
	// Apply 应用一条已提交日志。shard 是分片号。
	//
	// 与元数据组同一条规矩（CLU-109）：返回前必须把状态与 index 一起
	// 落盘，否则重启后 AppliedIndex 报的位置与实际不符。
	//
	// 第一个返回值回给 Propose 的调用方，用来回报围栏判定（见
	// metaMachine.apply 的说明）。
	Apply func(shard, index uint64, data []byte) (uint64, error)
	// AppliedIndex 回报某个分片已持久化到哪一条。
	AppliedIndex func(shard uint64) uint64
	SnapshotTo   func(shard uint64, w io.Writer) error
	RestoreFrom  func(shard uint64, r io.Reader) error
	// ReadSession 为未承载该分片的 Access 节点提供只读会话快照。
	// 返回的是上层自描述编码，cluster 不解释内容，避免反向依赖 store/session。
	ReadSession func(clientID string) ([]byte, bool, error)
	// WithOwnershipSource serializes a local ownership mutation with applied source fences.
	WithOwnershipSource func(shard uint64, source string, grant func() error) error
	// MergeProposals 允许当前 shard leader 把来自多个 Access 节点的物理
	// 提案再次合并。返回值 widths 描述合并结果位图中每个输入占几位；
	// consumed 是实际消费的输入前缀。nil 表示关闭 leader 侧二级合批。
	MergeProposals func(items [][]byte) (merged []byte, widths []uint8, consumed int, err error)
	// MergeMaxItems 是一次二级合批最多查看的输入数。0 取默认值 64。
	//
	// widths 的总和可以超过 64：按条的判定位走状态机的
	// ShardEntry.ResultBits（CLU-193）。**单个输入自己那一段仍必须不超过
	// 64 位**，因为跨节点回传的是切好的 uint64。加宽是这一类状态机吞吐
	// 的主要杠杆：天花板是物理日志条数也就是 fsync 次数，而不是单条
	// 日志的大小。
	MergeMaxItems int
	// MergeIgnoresResult 表示合并提案的调用方不读取状态机的返回值
	// （例如影子，它按 pending ID 在本地交付结果）。这类状态机连
	// ResultBits 都不必填；每个请求仍分别等待同一条 Raft 日志完成，
	// 错误也逐请求返回。
	MergeIgnoresResult bool
	ApplyTimeout       time.Duration
}

// ShardGroup 是一组会话分片。
type ShardGroup struct {
	reconcileCursor   atomic.Uint64
	lifecycleMu       sync.Mutex
	lifecycleClosed   bool
	runningReplicas   map[uint64]uint64
	replicaOptions    *ShardOptions
	routing           atomic.Pointer[shardRoutingSnapshot]
	awaitingPlacement bool
	nh                *dragonboat.NodeHost
	base              uint64
	count             uint64
	replica           uint64
	applyTO           time.Duration
	applied           func(shard uint64) uint64
	// transport 复用集群已有的 TLS 长连接池；replicaNode 把
	// Dragonboat 的数字副本号还原为对端节点 ID。
	transport   *TLSGroup
	replicaNode map[uint64]NodeID
	// leaderCache 按本组offset缓存最近一次权威leader副本号。非副本
	// Access节点靠Ready的状态探针填充它，使影子RPC稳态直达leader，
	// 不必每次写先敲放置表首项或额外做一次状态查询。
	leaderCache []atomic.Uint64
	// leaderProbe 把非副本 Access 的冷路径解析限制为每分片单飞。
	// 并发请求共享一个有界完成信号，不各自建链，也不产生拒绝风暴。
	leaderProbe []atomic.Pointer[leaderProbeState]
	// placement 把当前 RF=all 也表达成显式放置表。后续切 RF=3 时，
	// 启动哪些本地副本、读请求发给谁和 leader 均衡都必须读同一张表，
	// 不能各自再算一遍。
	placement           sessionPlacement
	read                func(clientID string) ([]byte, bool, error)
	withOwnershipSource func(uint64, string, func() error) error
	readRemote          func(shard uint64, clientIDs []string) ([]sessionReadResult, error)
	readMu              sync.Mutex
	readWG              sync.WaitGroup
	readLane            map[uint64]*sessionReadLane
	readStop            bool
	claimReadMu         sync.Mutex
	claimReads          map[claimedSessionKey]sessionReadResult
	merge               func(items [][]byte) ([]byte, []uint8, int, error)
	mergeMax            int
	mergeNoValue        bool
	mergeMu             sync.Mutex
	mergeWG             sync.WaitGroup
	mergeLane           map[uint64]*leaderProposalLane
	mergeStop           bool
	mergeReqFree        []*leaderProposalRequest

	stats shardStats
}

type leaderProposalRequest struct {
	data []byte
	done chan leaderProposalResult
}

type leaderProbeState struct {
	done chan struct{}
}

const leaderResolveTimeout = 3 * time.Second

type leaderProposalResult struct {
	value uint64
	err   error
}

type leaderProposalLane struct {
	running bool
	pending []*leaderProposalRequest
	// items/batch 由本 lane 唯一worker复用，避免每个物理Raft提案分配
	// 临时切片。会话长度64；不使用返回位图的影子可配置到256。
	items [][]byte
	batch []*leaderProposalRequest
}

type sessionReadRequest struct {
	clientID string
	done     chan sessionReadResult
}

type sessionReadResult struct {
	data  []byte
	found bool
	err   error
}

type claimedSessionKey struct {
	clientID string
	epoch    Epoch
}

type sessionReadLane struct {
	running bool
	pending []*sessionReadRequest
}

const (
	sessionReadBatchMax   = 256
	sessionReadBatchDelay = 200 * time.Microsecond
	// Claim 成功到 CONNECT 消费预读结果之间通常只有几个微秒。上限只为
	// 防御调用方 Claim 后不再 Load；达到上限时退回原有远程读，不影响正确性。
	claimedSessionCacheMax = 8192
)

const (
	leaderProposalMergeDelay      = time.Millisecond
	leaderProposalRequestCacheMax = 4096
	leaderProposalMergeDefaultMax = 64
	leaderProposalMergeHardMax    = 1024
)

// shardStats 是提案侧的观测（OBS-148）。
//
// 为什么按 leader 的位置分：dragonboat 对跟随者上发起的提案是**转发**
// 给 leader（raft.handleFollowerPropose 把消息改投 leader），不是就地
// 拒绝——所以提案在哪个节点发起都能成功，但代价不同：本节点是 leader
// 时只有一轮复制，不是时要先过一次自定义传输层再加一轮复制。
// CLU-126 要排除的假设之一正是这一跳，而它此前没有任何信号。
type shardStats struct {
	// local/remote/unknown 按发起提案那一刻本节点是否为该分片 leader 分类。
	// unknown 是还没选出 leader（选举中或刚起）。
	local             atomic.Uint64
	remote            atomic.Uint64
	unknown           atomic.Uint64
	fail              atomic.Uint64
	safeRerouteLocal  atomic.Uint64
	safeRerouteRemote atomic.Uint64
	raft              atomic.Uint64
	readLogical       atomic.Uint64
	readBatches       atomic.Uint64
	readErrors        atomic.Uint64
	readClaimed       atomic.Uint64
	mergeQueued       atomic.Int64
	mergeInFlight     atomic.Int64
	mergePeakQueued   atomic.Int64
	mergePeakInFlight atomic.Int64
	// mergeAccessBatches/mergeLogical/mergePhysical 把 leader 二次合批的
	// 实际宽度暴露出来。仅有 raft 总数无法判断日志偏小究竟发生在 Access
	// 合批、leader 合批，还是来自不能合并的维护命令。
	mergeAccessBatches atomic.Uint64
	mergeLogical       atomic.Uint64
	mergePhysical      atomic.Uint64
	mergeFull          atomic.Uint64
	mergeDrained       atomic.Uint64
	mergeBlocked       atomic.Uint64
	// dur 可能为 nil：包内有几处只为 ShardOf 构造空的 ShardGroup。
	// 两个用到它的地方各自判一次，免得那种构造法变成一个 nil 解引用。
	dur *metrics.Histogram
}

// observe 记一次提案耗时。
func (st *shardStats) observe(ms float64) {
	if st.dur != nil {
		st.dur.Observe(ms)
	}
}

// snapshot 读出耗时分布；没有直方图时给一个空读数。
func (st *shardStats) snapshot() metrics.Snapshot {
	if st.dur == nil {
		return metrics.Snapshot{}
	}
	return st.dur.Snapshot()
}

func raiseAtomicPeak(peak *atomic.Int64, value int64) {
	for old := peak.Load(); value > old; old = peak.Load() {
		if peak.CompareAndSwap(old, value) {
			return
		}
	}
}

// ShardStats 是分片组提案侧的读数。
type ShardStats struct {
	ProposeLocal             uint64
	ProposeRemote            uint64
	ProposeUnknown           uint64
	ProposeErrors            uint64
	SafeRerouteLocal         uint64
	SafeRerouteRemote        uint64
	RaftProposals            uint64
	SessionReadLogical       uint64
	SessionReadBatches       uint64
	SessionReadErrors        uint64
	SessionReadClaimed       uint64
	LeaderMergeQueued        int64
	LeaderMergeInFlight      int64
	LeaderMergePeakQueued    int64
	LeaderMergePeakInFlight  int64
	LeaderMergeAccessBatches uint64
	LeaderMergeLogical       uint64
	LeaderMergePhysical      uint64
	LeaderMergeFull          uint64
	LeaderMergeDrained       uint64
	LeaderMergeBlocked       uint64
	// Duration 是提案到应用返回的耗时分布，单位毫秒。
	Duration metrics.Snapshot
}

// ShardLeadership 是本节点承载的一个分片当前看到的 leader 状态。
// 非本地副本不返回：调用方抓齐所有节点即可得到完整布局，同时不会让
// 每个 Access 节点为不承载的分片额外发状态 RPC。
type ShardLeadership struct {
	Shard        uint64
	Leader       NodeID
	Ready        bool
	IsLeader     bool
	AppliedIndex uint64
}

// LocalLeadership 返回本节点各本地副本的 leader 视图，供运维指标和
// 故障注入脚本精确选择目标。该方法只读 Dragonboat 本地状态，不走网络。
func (s *ShardGroup) LocalLeadership() []ShardLeadership {
	route := s.routingView()
	out := make([]ShardLeadership, 0, s.count)
	for i := uint64(0); i < s.count; i++ {
		shard := s.shardBase() + i
		if !route.placement.contains(shard, route.local(shard)) {
			continue
		}
		leaderReplica, _, ready, err := s.nh.GetLeaderID(shard)
		applied := uint64(0)
		if s.applied != nil {
			applied = s.applied(shard)
		}
		if err != nil || !ready {
			out = append(out, ShardLeadership{Shard: shard, AppliedIndex: applied})
			continue
		}
		out = append(out, ShardLeadership{
			Shard: shard, Leader: route.node(shard, leaderReplica), Ready: true,
			IsLeader: leaderReplica == route.local(shard), AppliedIndex: applied,
		})
	}
	return out
}

// Stats 返回提案侧读数（OBS-148）。
func (s *ShardGroup) Stats() ShardStats {
	return ShardStats{
		ProposeLocal:             s.stats.local.Load(),
		ProposeRemote:            s.stats.remote.Load(),
		ProposeUnknown:           s.stats.unknown.Load(),
		ProposeErrors:            s.stats.fail.Load(),
		SafeRerouteLocal:         s.stats.safeRerouteLocal.Load(),
		SafeRerouteRemote:        s.stats.safeRerouteRemote.Load(),
		RaftProposals:            s.stats.raft.Load(),
		SessionReadLogical:       s.stats.readLogical.Load(),
		SessionReadBatches:       s.stats.readBatches.Load(),
		SessionReadErrors:        s.stats.readErrors.Load(),
		SessionReadClaimed:       s.stats.readClaimed.Load(),
		LeaderMergeQueued:        s.stats.mergeQueued.Load(),
		LeaderMergeInFlight:      s.stats.mergeInFlight.Load(),
		LeaderMergePeakQueued:    s.stats.mergePeakQueued.Load(),
		LeaderMergePeakInFlight:  s.stats.mergePeakInFlight.Load(),
		LeaderMergeAccessBatches: s.stats.mergeAccessBatches.Load(),
		LeaderMergeLogical:       s.stats.mergeLogical.Load(),
		LeaderMergePhysical:      s.stats.mergePhysical.Load(),
		LeaderMergeFull:          s.stats.mergeFull.Load(),
		LeaderMergeDrained:       s.stats.mergeDrained.Load(),
		LeaderMergeBlocked:       s.stats.mergeBlocked.Load(),
		Duration:                 s.stats.snapshot(),
	}
}

// PlacementFingerprint 返回本节点当前持久化分片布局的稳定标识。
// 它用于一次性本地数据迁移标记；包含 replica ID，因此同一布局
// 不同节点不会共用一个逻辑标识。
func (s *ShardGroup) PlacementFingerprint() string {
	route := s.routingView()
	h := sha256.New()
	var word [8]byte
	put := func(v uint64) {
		binary.BigEndian.PutUint64(word[:], v)
		_, _ = h.Write(word[:])
	}
	put(s.base)
	put(s.count)
	put(route.legacyReplica)
	for i := uint64(0); i < s.count; i++ {
		shard := s.base + i
		put(shard)
		if route.localIDs != nil {
			put(route.local(shard))
		}
		members := route.placement.members(shard)
		put(uint64(len(members)))
		for _, member := range members {
			put(member)
		}
	}
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:16])
}

// nowMonotonic 返回一个只用于测量时长的时间点。
//
// contract:allow-time-now 只做提案耗时的差值计算，不参与任何排序或
// 版本比较（契约 08 禁的是用墙上时钟定序）。调用方传入的 Duration
// 仍然是超时的唯一来源。
func nowMonotonic() time.Time { return time.Now() }

// ShardOf 返回某个 clientId 所属的分片号。
//
// FNV-1a：纯函数、无状态，所以每个节点算出的是同一个分片——这一点是
// 必须的，而不是优化。换成带随机种子的哈希（Go 的 map 哈希就是）会让
// 不同节点把同一个会话算到不同分片上，表现是"会话时有时无"。
func (s *ShardGroup) ShardOf(clientID string) uint64 {
	return ShardFor(s.shardBase(), s.count, clientID)
}

// ShardFor 是持久化分片布局使用的稳定哈希。装配层可在组启动返回前用它
// 过滤快照，避免恢复回调捕获一个尚未赋值的 *ShardGroup。
func ShardFor(base, count uint64, key string) uint64 {
	return shardForBytes(base, count, []byte(key))
}

func shardForBytes(base, count uint64, key []byte) uint64 {
	if count == 0 {
		return base
	}
	var h uint64 = 14695981039346656037
	for _, b := range key {
		h ^= uint64(b)
		h *= 1099511628211
	}
	return base + h%count
}

func (s *ShardGroup) shardBase() uint64 {
	if s.base != 0 {
		return s.base
	}
	return shardSessionBase
}

// ShardCount 返回分片数。
func (s *ShardGroup) ShardCount() uint64 { return s.count }

// ShardIDs 返回全部分片号。
func (s *ShardGroup) ShardIDs() []uint64 {
	out := make([]uint64, 0, s.count)
	for i := uint64(0); i < s.count; i++ {
		out = append(out, s.shardBase()+i)
	}
	return out
}

// PreferredNode 返回 clientId 所属分片的首选节点。它是确定性放置目标，
// 不是瞬时 Raft leader；后续 Access/Core 路由先用它定位 session cell，
// cell 内部再按当前任期决定真正 leader。
func (s *ShardGroup) PreferredNode(clientID string) (NodeID, bool) {
	route := s.routingView()
	shard := s.ShardOf(clientID)
	replica, ok := route.placement.leader(shard)
	if !ok {
		return "", false
	}
	node := route.node(shard, replica)
	return node, node != ""
}

// Owner/IsLocal/Shard/Count 使独立状态机组可直接作为按 key 的 Partitioner。
// Owner 是持久布局的首选副本，不是瞬时 leader；IsLocal 表示本节点
// 是否承载任一副本，因此 RF=3 的二级副本也可直接读和提案。
func (s *ShardGroup) Owner(key string) NodeID {
	node, _ := s.PreferredNode(key)
	return node
}

func (s *ShardGroup) IsLocal(key string) bool {
	return s.HasLocalReplica(key)
}

func (s *ShardGroup) Shard(key string) uint32 {
	return uint32(s.ShardOf(key) - s.shardBase())
}

func (s *ShardGroup) Count() int { return int(s.count) }

// ReplicaNodes 返回 clientId 所属分片的放置节点，首项是首选节点。
func (s *ShardGroup) ReplicaNodes(clientID string) []NodeID {
	route := s.routingView()
	shard := s.ShardOf(clientID)
	members := route.placement.members(shard)
	out := make([]NodeID, 0, len(members))
	for _, replica := range members {
		if node := route.node(shard, replica); node != "" {
			out = append(out, node)
		}
	}
	return out
}

func (s *ShardGroup) rememberLeader(shard, leader uint64) {
	s.rememberLeaderIn(s.routingView(), shard, leader)
}

func (s *ShardGroup) rememberLeaderIn(route shardRoutingSnapshot, shard, leader uint64) {
	if leader == 0 || shard < s.shardBase() {
		return
	}
	off := shard - s.shardBase()
	if off >= uint64(len(route.leaderCache)) || !route.placement.contains(shard, leader) {
		return
	}
	route.leaderCache[off].Store(leader)
}

// LeaderNode 返回当前已知的权威leader。缓存为空时只做幂等状态查询，
// 不发送写；选举窗口返回false，让上层快速拒绝而不是把写挂进旧任期。
func (s *ShardGroup) LeaderNode(clientID string) (NodeID, bool) {
	route := s.routingView()
	shard := s.ShardOf(clientID)
	off := shard - s.shardBase()
	// 本节点承载该分片时，NodeHost 的当前任期视图是权威来源，必须先于
	// 缓存。旧顺序会在本节点曾是 leader、换届后仍缓存自己时把 follower
	// 误判成 leader；影子层随后走本地 Apply，leader 已提交后又同步等待这个
	// follower 追平，最坏正好卡满10秒 apply预算。非副本才需要跨节点探针
	// 缓存，因为它的 NodeHost 根本不认识这个 shard。
	if route.placement.contains(shard, route.local(shard)) && s.nh != nil {
		leader, _, ready, err := s.nh.GetLeaderID(shard)
		if err == nil && ready {
			s.rememberLeaderIn(route, shard, leader)
			return route.node(shard, leader), route.node(shard, leader) != ""
		}
		return "", false
	}
	if off < uint64(len(route.leaderCache)) {
		if leader := route.leaderCache[off].Load(); leader != 0 {
			if node := route.node(shard, leader); node != "" {
				return node, true
			}
		}
	}
	if s.transport == nil {
		return "", false
	}
	if off >= uint64(len(s.leaderProbe)) {
		return "", false
	}
	probe := &leaderProbeState{done: make(chan struct{})}
	if !s.leaderProbe[off].CompareAndSwap(nil, probe) {
		probe = s.leaderProbe[off].Load()
		if probe != nil {
			timer := time.NewTimer(leaderResolveTimeout)
			select {
			case <-probe.done:
				timer.Stop()
			case <-timer.C:
			}
		}
		// 单飞发起者若找到 leader 已写入缓存；否则本次快速失败，
		// 下一条独立请求再开启新一轮，避免同一批等待者同时重试。
		if leader := route.leaderCache[off].Load(); leader != 0 {
			if node := route.node(shard, leader); node != "" {
				return node, true
			}
		}
		return "", false
	}
	defer func() {
		s.leaderProbe[off].CompareAndSwap(probe, nil)
		close(probe.done)
	}()
	members := route.placement.members(shard)
	type statusResult struct {
		replica uint64
		leader  uint64
		ready   bool
		err     error
	}
	// 状态查询是幂等的：并行问全部放置副本，用第一个有效的权威视图。
	// 这是故障窗口冷路径，稳态直接命中 leaderCache，不增加写入扇出。
	quorum := len(members)/2 + 1
	deadline := time.NewTimer(leaderResolveTimeout)
	defer deadline.Stop()
	for {
		results := make(chan statusResult, len(members))
		probes := 0
		for _, replica := range members {
			node := route.node(shard, replica)
			if node == "" {
				continue
			}
			probes++
			go func() {
				leader, ready, err := s.transport.forwardShardStatus(node, shard)
				results <- statusResult{replica: replica, leader: leader, ready: ready, err: err}
			}()
		}
		responses := 0
		round := time.NewTimer(250 * time.Millisecond)
	roundLoop:
		for responses < probes {
			var result statusResult
			select {
			case result = <-results:
			case <-round.C:
				break roundLoop
			case <-deadline.C:
				return "", false
			}
			responses++
			if result.err == nil && result.ready && route.placement.contains(shard, result.leader) &&
				result.leader == result.replica {
				// follower 在换届窗口可能仍暂存旧 leader；只接受
				// 新 leader 对自己身份的自证。
				round.Stop()
				s.rememberLeaderIn(route, shard, result.leader)
				leaderNode := route.node(shard, result.leader)
				return leaderNode, leaderNode != ""
			}
			if responses >= quorum {
				break roundLoop
			}
		}
		round.Stop()
		// 多数副本尚未看到可自证的 leader，留在同一次单飞中低频
		// 重探，不唤醒所有设备形成同步重试波。
		retry := time.NewTimer(100 * time.Millisecond)
		select {
		case <-retry.C:
		case <-deadline.C:
			retry.Stop()
			return "", false
		}
	}
}

// ForgetLeader 只在目标仍是缓存值时失效它，避免并发请求把刚学到的新
// leader清掉。模糊写失败不能重试当前请求，但必须让下一条独立请求重查。
func (s *ShardGroup) ForgetLeader(clientID string, target NodeID) {
	route := s.routingView()
	shard := s.ShardOf(clientID)
	off := shard - s.shardBase()
	if off >= uint64(len(route.leaderCache)) {
		return
	}
	for replica, node := range route.nodeMap(shard) {
		if node == target {
			route.leaderCache[off].CompareAndSwap(replica, 0)
			return
		}
	}
}

// HasLocalReplica 报告本节点是否承载 clientId 所属分片。
func (s *ShardGroup) HasLocalReplica(clientID string) bool {
	route := s.routingView()
	shard := s.ShardOf(clientID)
	return route.placement.contains(shard, route.local(shard))
}

// HasLocalReplicaBytes 是大规模存储迁移的零分配版本；key 只在调用期间有效。
func (s *ShardGroup) HasLocalReplicaBytes(key []byte) bool {
	route := s.routingView()
	shard := shardForBytes(s.shardBase(), s.count, key)
	return route.placement.contains(shard, route.local(shard))
}

// ReadSession 从放置副本读取一份会话快照。读是幂等的，首选副本不可达时
// 可以依次尝试其余副本；写入仍只走当前 Raft leader。
func (s *ShardGroup) ReadSession(clientID string) ([]byte, bool, error) {
	route := s.routingView()
	shard := s.ShardOf(clientID)
	if route.placement.contains(shard, route.local(shard)) {
		return s.readLocalSession(shard, clientID)
	}
	if s.transport == nil || s.readRemote == nil {
		return nil, false, ErrNotMember
	}
	res := s.queueRemoteSessionRead(shard, clientID)
	return res.data, res.found, res.err
}

// cacheClaimedSession 暂存远程 Claim 应答顺带返回的 session cell 快照。
// epoch 是键的一部分，避免同 clientId 并发重连互相拿走对方的快照。
func (s *ShardGroup) cacheClaimedSession(clientID string, epoch Epoch, res sessionReadResult) {
	if clientID == "" || !epoch.Valid() || res.err != nil {
		return
	}
	s.claimReadMu.Lock()
	defer s.claimReadMu.Unlock()
	if s.claimReads == nil {
		s.claimReads = make(map[claimedSessionKey]sessionReadResult)
	}
	if len(s.claimReads) >= claimedSessionCacheMax {
		return
	}
	s.claimReads[claimedSessionKey{clientID: clientID, epoch: epoch}] = res
}

// TakeClaimedSession 取走 Claim RPC 携带的一次性会话快照。
// cached=false 时调用方必须走正常 ReadSession；缺失会话本身是 cached=true、
// found=false，正是新设备风暴里省掉第二次 RPC 的主要情形。
func (s *ShardGroup) TakeClaimedSession(clientID string, epoch Epoch) (
	data []byte, found, cached bool, err error,
) {
	key := claimedSessionKey{clientID: clientID, epoch: epoch}
	s.claimReadMu.Lock()
	res, ok := s.claimReads[key]
	if ok {
		delete(s.claimReads, key)
	}
	s.claimReadMu.Unlock()
	if !ok {
		return nil, false, false, nil
	}
	s.stats.readLogical.Add(1)
	s.stats.readClaimed.Add(1)
	return res.data, res.found, true, res.err
}

func (s *ShardGroup) readRemoteSessions(shard uint64, clientIDs []string) ([]sessionReadResult, error) {
	route := s.routingView()
	out := make([]sessionReadResult, len(clientIDs))
	pending := make([]int, len(clientIDs))
	lastErr := make([]error, len(clientIDs))
	for i := range pending {
		pending[i] = i
	}
	for _, replica := range route.placement.members(shard) {
		if len(pending) == 0 {
			return out, nil
		}
		node := route.node(shard, replica)
		if node == "" {
			continue
		}
		ids := make([]string, len(pending))
		for i, original := range pending {
			ids[i] = clientIDs[original]
		}
		results, err := s.transport.forwardSessionReadBatch(node, shard, ids)
		if err != nil {
			for _, original := range pending {
				lastErr[original] = err
			}
			continue
		}
		next := make([]int, 0, len(pending))
		for i, original := range pending {
			if results[i].err != nil {
				lastErr[original] = results[i].err
				next = append(next, original)
				continue
			}
			out[original] = results[i]
		}
		pending = next
	}
	for _, original := range pending {
		if lastErr[original] == nil {
			lastErr[original] = ErrNotLeader
		}
		out[original].err = lastErr[original]
	}
	return out, nil
}

func (s *ShardGroup) queueRemoteSessionRead(shard uint64, clientID string) sessionReadResult {
	s.stats.readLogical.Add(1)
	req := &sessionReadRequest{clientID: clientID, done: make(chan sessionReadResult, 1)}
	s.readMu.Lock()
	if s.readStop {
		s.readMu.Unlock()
		return sessionReadResult{err: ErrClosed}
	}
	lane := s.readLane[shard]
	if lane == nil {
		lane = &sessionReadLane{}
		s.readLane[shard] = lane
	}
	lane.pending = append(lane.pending, req)
	if !lane.running {
		lane.running = true
		s.readWG.Add(1)
		go s.runSessionReadLane(shard, lane)
	}
	s.readMu.Unlock()
	return <-req.done
}

func (s *ShardGroup) runSessionReadLane(shard uint64, lane *sessionReadLane) {
	defer s.readWG.Done()
	for {
		time.Sleep(sessionReadBatchDelay)
		s.readMu.Lock()
		if len(lane.pending) == 0 {
			lane.running = false
			s.readMu.Unlock()
			return
		}
		n := len(lane.pending)
		if n > sessionReadBatchMax {
			n = sessionReadBatchMax
		}
		batch := append([]*sessionReadRequest(nil), lane.pending[:n]...)
		lane.pending = lane.pending[n:]
		s.readMu.Unlock()

		ids := make([]string, len(batch))
		for i := range batch {
			ids[i] = batch[i].clientID
		}
		results, err := s.readRemote(shard, ids)
		s.stats.readBatches.Add(1)
		if err != nil || len(results) != len(batch) {
			s.stats.readErrors.Add(uint64(len(batch)))
			if err == nil {
				err = errors.New("cluster: 会话批量读取应答数量不符")
			}
			for _, req := range batch {
				req.done <- sessionReadResult{err: err}
			}
			continue
		}
		for i, req := range batch {
			if results[i].err != nil {
				s.stats.readErrors.Add(1)
			}
			req.done <- results[i]
		}
	}
}

func (s *ShardGroup) readLocalSession(shard uint64, clientID string) ([]byte, bool, error) {
	route := s.routingView()
	if s.ShardOf(clientID) != shard || !route.placement.contains(shard, route.local(shard)) {
		return nil, false, ErrNotMember
	}
	if s.read == nil {
		return nil, false, errors.New("cluster: 会话读取处理器未配置")
	}
	return s.read(clientID)
}

// Propose 把一条命令提交到 clientId 所属的分片，返回状态机的判定值。
//
// 用 NoOP session 而不是 dragonboat 的客户端会话（它提供恰好一次语义）：
// 本项目的会话命令本来就是幂等的——save 是整块覆盖，delete 与 take 是
// 删一批键，enqueue 的序号在 apply 时由当前状态推出。客户端会话要额外
// 一次注册往返，换的是本项目不需要的那个保证。
func (s *ShardGroup) Propose(clientID string, data []byte) (uint64, error) {
	return s.ProposeShard(s.ShardOf(clientID), data)
}

// ProposeShard 把一条命令提交到指定分片。
//
// 直接按分片号提交的用处是那些**没有 clientId 可言**的命令：会话过期
// 清理是全库扫描，它的归属不是某个设备，而是"这个分片负责的那一批"。
func (s *ShardGroup) ProposeShard(shard uint64, data []byte) (uint64, error) {
	route := s.routingView()
	start := nowMonotonic()
	// Access 节点可能不承载这个 session cell。此时本地 NodeHost 根本
	// 不认识 shard，不能用 GetLeaderID；按持久化放置表逐个问副本。
	// 只有明确的 ErrNotLeader 证明命令未被接收，才允许换下一个目标。
	// ErrNoQuorum/超时可能是“已提交但应答丢失”，重发会造成重复写。
	if !route.placement.contains(shard, route.local(shard)) {
		s.stats.remote.Add(1)
		value, err := s.proposePlaced(shard, data)
		if errors.Is(err, ErrNotLeader) || errors.Is(err, ErrRequestUnsent) || errors.Is(err, ErrDraining) {
			value, err = s.proposeAfterLeaderChange(shard, 0, data)
		}
		s.stats.observe(float64(nowMonotonic().Sub(start).Microseconds()) / 1000)
		if err != nil {
			s.stats.fail.Add(1)
			return 0, err
		}
		return value, nil
	}

	// leader 的位置在提案**之前**取：之后取到的是这一轮
	// 复制结束时的状态，而要归因的是这条提案走了哪条路。
	leader, _, ok, leaderErr := s.nh.GetLeaderID(shard)
	if leaderErr == nil && ok {
		s.rememberLeaderIn(route, shard, leader)
	}
	var value uint64
	var err error
	switch {
	case leaderErr != nil || !ok:
		s.stats.unknown.Add(1)
		// 选举窗口里的这条新请求还没有发送。不能直接 SyncPropose：
		// Dragonboat 会把它挂在“暂无leader”的旧视图上，即使约1秒后
		// 完成换届也要等满 apply timeout。等权威视图出现再提交，既不
		// 重发也不会把每个客户端各挂住一条请求。
		value, err = s.proposeAfterLeaderChange(shard, 0, data)
	case leader == route.local(shard):
		s.stats.local.Add(1)
		value, err = s.proposeLocalLeader(shard, data)
		if errors.Is(err, ErrRequestUnsent) {
			// 入队时本节点还是leader，等leader合批器真正准备提交时可能
			// 已经完成转移。提交前复查在调用Dragonboat之前再做一次；
			// 这条错误因此能证明请求尚未发送，可以安全等权威视图稳定后
			// 重路由。普通ErrNotLeader/超时仍可能已经提交，绝不重试。
			// 等待侧对“本副本再次当选”另有出口，见 proposeAfterLeaderChange。
			s.stats.safeRerouteLocal.Add(1)
			value, err = s.proposeAfterLeaderChange(shard, leader, data)
		}
	default:
		s.stats.remote.Add(1)
		to := route.node(shard, leader)
		if s.transport == nil {
			err = ErrNotLeader
		} else if to == "" {
			// leader 已交给目标副本，但目标路由尚未发布；本次尚未发送。
			value, err = s.proposeAfterLeaderChange(shard, 0, data)
		} else {
			value, err = s.forwardRoutedShard(route, shard, leader, data)
			if errors.Is(err, ErrRequestUnsent) || errors.Is(err, ErrDraining) {
				// 旧 leader 已经不可拨达且这条请求确定没有发出去。
				// 等本地视图真正进入新一届再提交；立刻 SyncPropose 会把
				// 请求挂在旧任期上，实测即使约1秒后选出新 leader，也要
				// 等满10秒 apply timeout 才释放，造成整条 shard 断流。
				// 不能在模糊的 ErrNoQuorum 上走这里，否则应答丢失会把
				// 同一条命令应用两遍。
				s.stats.safeRerouteRemote.Add(1)
				value, err = s.proposeAfterLeaderChange(shard, leader, data)
			}
		}
	}
	s.stats.observe(float64(nowMonotonic().Sub(start).Microseconds()) / 1000)
	if err != nil {
		s.stats.fail.Add(1)
		return 0, err
	}
	return value, nil
}

func (s *ShardGroup) proposePlaced(shard uint64, data []byte) (uint64, error) {
	route := s.routingView()
	if s.transport == nil {
		return 0, ErrNotLeader
	}
	var lastErr error
	for _, replica := range route.placement.members(shard) {
		to := route.node(shard, replica)
		if to == "" {
			continue
		}
		value, err := s.forwardRoutedShard(route, shard, replica, data)
		if err == nil {
			s.rememberLeaderIn(route, shard, replica)
			return value, nil
		}
		lastErr = err
		if !errors.Is(err, ErrNotLeader) && !errors.Is(err, ErrRequestUnsent) &&
			!errors.Is(err, ErrDraining) {
			return 0, err
		}
	}
	if lastErr == nil {
		lastErr = ErrNotLeader
	}
	return 0, lastErr
}

// proposeAfterLeaderChange 重查本地 NodeHost 的权威 leader 视图，
// 再把一条“已证明尚未发送”的命令交给可用 leader。故障窗口才走这条冷路径，
// 10ms 轮询不会进入正常写入热路径，也不会为每条成功更新增加 timer。
//
// oldLeader 传 0 表示“还没有权威视图”，等到任何一个 leader 出现即可。
// 传本副本号则另有一条出口：**换届的结果完全可能是本副本再次当选**
// （复查失败最常见的形态是“此刻无 leader”，而不是“已经换人”）。
// 只认“离开 oldLeader”会在那一支上等一个不会发生的变化，白白挂满
// applyTimeout（默认 10 秒）才失败——比不重路由的立刻失败更糟。
// 远端身份不变时等待一轮后也可重试；任何不确定提交错误仍立即返回。
func (s *ShardGroup) proposeAfterLeaderChange(shard, oldLeader uint64, data []byte) (uint64, error) {
	deadline := time.NewTimer(s.applyTO)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer deadline.Stop()
	defer ticker.Stop()
	// A remote leader can recover without changing its replica ID. Only known
	// unsent requests reach this loop; retry that identity after a bounded wait.
	retryUnchanged := false
	for {
		// 本地身份可能在等待期间被迁出；每轮重读已发布路由，不能继续
		// 等待一个已经停止的本地 Raft 副本报告 leader。
		route := s.routingView()
		if !route.placement.contains(shard, route.local(shard)) {
			value, err := s.proposePlaced(shard, data)
			if !errors.Is(err, ErrNotLeader) && !errors.Is(err, ErrRequestUnsent) && !errors.Is(err, ErrDraining) {
				return value, err
			}
		} else {
			leader, _, ready, err := s.nh.GetLeaderID(shard)
			if err == nil && ready && leader != 0 &&
				(leader != oldLeader || leader == route.local(shard) || retryUnchanged) {
				s.rememberLeaderIn(route, shard, leader)
				if leader == route.local(shard) {
					value, proposeErr := s.proposeLocalLeader(shard, data)
					if !errors.Is(proposeErr, ErrRequestUnsent) {
						return value, proposeErr
					}
				}
				to := route.node(shard, leader)
				if leader != route.local(shard) && to != "" && s.transport != nil {
					value, forwardErr := s.forwardRoutedShard(route, shard, leader, data)
					switch {
					case forwardErr == nil:
						return value, nil
					case errors.Is(forwardErr, ErrNotLeader),
						errors.Is(forwardErr, ErrRequestUnsent),
						errors.Is(forwardErr, ErrDraining):
						// 明确未接收，稍后重查权威视图。相同身份也可能
						// 已恢复；不能只等副本 ID 变化。
						oldLeader = leader
						retryUnchanged = false
					default:
						return 0, forwardErr
					}
				}
			}
		}
		select {
		case <-ticker.C:
			retryUnchanged = true
		case <-deadline.C:
			return 0, ErrNotLeader
		}
	}
}

// widthsFitUint64 判断每个请求自己那一段是否装得进 uint64。
func widthsFitUint64(widths []uint8) bool {
	for _, width := range widths {
		if width > 64 {
			return false
		}
	}
	return true
}

// sliceResultBits 取判定位里 [offset, offset+width) 这一段，低位对齐返回。
//
// bits 非空时以它为准（合并提案的权威位图，不受 64 条限制）；为空时退回
// 状态机那个 uint64，这样不填 ResultBits 的状态机行为不变。
func sliceResultBits(value uint64, bits []byte, offset, width uint) uint64 {
	if width == 0 {
		return 0
	}
	if len(bits) == 0 {
		if width >= 64 {
			return value
		}
		return (value >> offset) & ((uint64(1) << width) - 1)
	}
	var part uint64
	for i := uint(0); i < width && i < 64; i++ {
		at := offset + i
		if int(at/8) >= len(bits) {
			break
		}
		if bits[at/8]&(1<<(at%8)) != 0 {
			part |= uint64(1) << i
		}
	}
	return part
}

// syncPropose 在本 NodeHost 上提交并统一 Dragonboat 的就绪/超时错误。
//
// 第二个返回值是状态机的**按条**判定位图，只有合并提案用得上
// （CLU-193）；不填它的状态机返回 nil。
func (s *ShardGroup) syncPropose(shard uint64, data []byte) (uint64, []byte, error) {
	s.stats.raft.Add(1)
	ctx, cancel := context.WithTimeout(context.Background(), s.applyTO)
	defer cancel()
	res, err := s.nh.SyncPropose(ctx, s.nh.GetNoOPSession(shard), data)
	if err != nil {
		return 0, nil, shardProposalError(err)
	}
	return res.Value, res.Data, nil
}

func shardProposalError(err error) error {
	// Dragonboat 明确 dropped 的提案尚未进入日志（包括 leader transfer
	// 窗口）；超时没有这项保证，必须继续保留结果不确定的错误语义。
	if errors.Is(err, dragonboat.ErrShardNotReady) {
		return ErrRequestUnsent
	}
	if errors.Is(err, dragonboat.ErrTimeout) {
		return ErrNoQuorum
	}
	return err
}

// proposeLocalLeader 是跨节点路由的接收端。它不再路由，且只在
// 本副本仍是 leader 时才提交，防止两个过期 leader 视图互相弹回。
func (s *ShardGroup) proposeLocalLeader(shard uint64, data []byte) (uint64, error) {
	route := s.routingView()
	leader, _, ok, err := s.nh.GetLeaderID(shard)
	if err != nil || !ok || leader != route.local(shard) {
		// 与合批出队时的复查同一个判据：还没进 SyncPropose，这条命令
		// 可以严格证明没有被任何日志接受。转发到达时 leader 已经换人
		// 是换届期最常见的一种，压成 ErrNotLeader 会和“提交了但应答
		// 丢了”混在一起，于是发起方只能整批拒掉 CONNECT。
		return 0, ErrRequestUnsent
	}
	if s.merge == nil {
		value, _, err := s.syncPropose(shard, data)
		return value, err
	}
	s.mergeMu.Lock()
	if s.mergeStop {
		s.mergeMu.Unlock()
		return 0, ErrClosed
	}
	var req *leaderProposalRequest
	if n := len(s.mergeReqFree); n > 0 {
		req = s.mergeReqFree[n-1]
		s.mergeReqFree = s.mergeReqFree[:n-1]
	} else {
		req = &leaderProposalRequest{done: make(chan leaderProposalResult, 1)}
	}
	// 调用方同步等待提案结果，合并器可在此期间直接引用 data。
	req.data = data
	lane := s.mergeLane[shard]
	if lane == nil {
		lane = &leaderProposalLane{
			items: make([][]byte, s.mergeMax),
			batch: make([]*leaderProposalRequest, s.mergeMax),
		}
		s.mergeLane[shard] = lane
	}
	lane.pending = append(lane.pending, req)
	queued := s.stats.mergeQueued.Add(1)
	raiseAtomicPeak(&s.stats.mergePeakQueued, queued)
	if !lane.running {
		lane.running = true
		s.mergeWG.Add(1)
		go s.runLeaderProposalLane(shard, lane)
	}
	s.mergeMu.Unlock()
	result := <-req.done
	req.data = nil
	s.mergeMu.Lock()
	if len(s.mergeReqFree) < leaderProposalRequestCacheMax {
		s.mergeReqFree = append(s.mergeReqFree, req)
	}
	s.mergeMu.Unlock()
	return result.value, result.err
}

func (s *ShardGroup) runLeaderProposalLane(shard uint64, lane *leaderProposalLane) {
	defer s.mergeWG.Done()
	for {
		time.Sleep(leaderProposalMergeDelay)
		s.mergeMu.Lock()
		if len(lane.pending) == 0 {
			lane.running = false
			s.mergeMu.Unlock()
			return
		}
		limit := len(lane.pending)
		if limit > s.mergeMax {
			limit = s.mergeMax
		}
		items := lane.items[:limit]
		for i := 0; i < limit; i++ {
			items[i] = lane.pending[i].data
		}
		s.mergeMu.Unlock()

		merged, widths, consumed, mergeErr := s.merge(items)
		if consumed < 1 || consumed > len(items) || len(widths) != consumed {
			merged, widths, consumed = items[0], nil, 1
			if mergeErr == nil {
				mergeErr = errors.New("cluster: 提案合并器返回了无效结果")
			}
		}
		s.mergeMu.Lock()
		batch := lane.batch[:consumed]
		copy(batch, lane.pending[:consumed])
		lane.pending = lane.pending[consumed:]
		s.stats.mergeQueued.Add(-int64(consumed))
		s.mergeMu.Unlock()

		if mergeErr != nil {
			for _, req := range batch {
				req.done <- leaderProposalResult{err: mergeErr}
			}
			clear(items)
			clear(batch)
			continue
		}
		logical := uint64(0)
		for _, width := range widths {
			logical += uint64(width)
		}
		// 合法的单项 merger 也必须给出宽度；防御自定义 merger 没给时，
		// 至少仍把它记作一个逻辑命令，不能让观测值悄悄少算。
		if logical == 0 {
			logical = 1
		}
		// 单个请求自己那一段仍必须装得进 uint64：跨节点回传的就是这个
		// 值（一个 Access 批最多 16 条，所以正常不会触发）。整条日志的
		// 总位数可以超过 64——那一段由状态机的 ResultBits 带回。
		if !s.mergeNoValue && !widthsFitUint64(widths) {
			err := errors.New("cluster: 单个合并请求的判定位超过64条")
			for _, req := range batch {
				req.done <- leaderProposalResult{err: err}
			}
			clear(items)
			clear(batch)
			continue
		}
		s.stats.mergeAccessBatches.Add(uint64(consumed))
		s.stats.mergeLogical.Add(logical)
		s.stats.mergePhysical.Add(1)
		switch {
		case logical >= uint64(s.mergeMax):
			s.stats.mergeFull.Add(1)
		case consumed == len(items):
			s.stats.mergeDrained.Add(1)
		default:
			s.stats.mergeBlocked.Add(1)
		}
		// 单项不改写，保留状态机完整的uint64返回值；多项会话提案按
		// widths拆判定位。影子通过pending ID交付结果，不读这些位，
		// 显式配置mergeNoValue后统一回0。
		if consumed == 1 {
			inFlight := s.stats.mergeInFlight.Add(1)
			raiseAtomicPeak(&s.stats.mergePeakInFlight, inFlight)
			value, _, err := s.syncProposeIfLeader(shard, batch[0].data)
			s.stats.mergeInFlight.Add(-1)
			batch[0].done <- leaderProposalResult{value: value, err: err}
			clear(items)
			clear(batch)
			continue
		}
		inFlight := s.stats.mergeInFlight.Add(1)
		raiseAtomicPeak(&s.stats.mergePeakInFlight, inFlight)
		value, bits, err := s.syncProposeIfLeader(shard, merged)
		s.stats.mergeInFlight.Add(-1)
		if s.mergeNoValue {
			for _, req := range batch {
				req.done <- leaderProposalResult{err: err}
			}
			clear(items)
			clear(batch)
			continue
		}
		// 超过 64 位的那一段只能来自 ResultBits。拿不到就**报错**而不是
		// 当作“都没被围栏拦”：那样会把一次围栏静默变成一次覆盖，而
		// 覆盖是契约 01 要拦的那件事（CLU-193）。
		if logical > 64 && err == nil && uint64(len(bits))*8 < logical {
			err = fmt.Errorf("cluster: 合并提案 %d 条但状态机只回了 %d 字节判定位",
				logical, len(bits))
		}
		offset := uint(0)
		for i, req := range batch {
			width := uint(widths[i])
			part := sliceResultBits(value, bits, offset, width)
			req.done <- leaderProposalResult{value: part, err: err}
			offset += width
		}
		clear(items)
		clear(batch)
	}
}

func (s *ShardGroup) syncProposeIfLeader(shard uint64, data []byte) (uint64, []byte, error) {
	route := s.routingView()
	leader, _, ok, err := s.nh.GetLeaderID(shard)
	if err != nil || !ok || leader != route.local(shard) {
		// 尚未进入SyncPropose，调用方可明确知道没有任何日志被接受。
		// 与SyncPropose返回的超时/NotLeader分开，否则上层要么丢掉一条
		// 本可安全重路由的CONNECT，要么冒险重放一条可能已提交的写。
		return 0, nil, ErrRequestUnsent
	}
	return s.syncPropose(shard, data)
}

// Barrier 等某个分片追平到当前已提交的位置。
func (s *ShardGroup) Barrier(clientID string, timeout time.Duration) error {
	route := s.routingView()
	if timeout <= 0 {
		timeout = s.applyTO
	}
	shard := s.ShardOf(clientID)
	if !route.placement.contains(shard, route.local(shard)) {
		if s.transport == nil {
			return ErrNotMember
		}
		var lastErr error
		for _, replica := range route.placement.members(shard) {
			node := route.node(shard, replica)
			if node == "" {
				continue
			}
			if err := s.transport.forwardShardBarrier(node, shard, timeout); err == nil {
				return nil
			} else {
				lastErr = err
			}
		}
		if lastErr == nil {
			lastErr = ErrNotMember
		}
		return lastErr
	}
	return s.barrierLocal(shard, timeout)
}

func (s *ShardGroup) barrierLocal(shard uint64, timeout time.Duration) error {
	route := s.routingView()
	if !route.placement.contains(shard, route.local(shard)) {
		return ErrNotMember
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return retryReadBarrier(ctx, func() error { return syncBarrier(ctx, s.nh, shard) })
}

// Ready 报告所有分片是否都已选出 leader。
//
// 启动时要等它：分片没就绪时 Propose 返回 ErrNotLeader，而那条错误
// 在连接路径上会变成"设备连不上"。
func (s *ShardGroup) Ready() bool {
	return s.routingReady(context.Background(), false)
}

// RemoteAccessReady 验证当前已发布路由可服务，但不要求本节点在本组拥有副本。
// 宿主只能在另一数据组已经就绪时使用它；单凭元数据接纳不能开放设备入口。
// 它要问别的节点，没有多数派时很慢，所以接收 ctx 供关闭时叫停。
func (s *ShardGroup) RemoteAccessReady(ctx context.Context) bool {
	return s.routingReady(ctx, true)
}

func (s *ShardGroup) routingReady(ctx context.Context, allowRemote bool) bool {
	route := s.routingView()
	if route.awaitingPlacement && !allowRemote {
		return false
	}
	info := s.nh.GetNodeHostInfo(dragonboat.NodeHostInfoOption{SkipLogInfo: true})
	// 一次探测只读一遍成员表：读它要多数派，逐副本去读会在失去多数派时把
	// 等待乘以副本数，而它们给出的是同一份地址（CLU-322）。
	var members []Member
	for i := uint64(0); i < s.count; i++ {
		shard := s.shardBase() + i
		if route.placement.contains(shard, route.local(shard)) {
			if !servingReplicaRecovered(info.ShardInfoList, shard, route.local(shard)) {
				return false
			}
			leader, _, ok, err := s.nh.GetLeaderID(shard)
			if err != nil || !ok {
				return false
			}
			s.rememberLeaderIn(route, shard, leader)
			continue
		}
		if s.transport == nil {
			return false
		}
		if members == nil {
			members = s.transport.membersContext(ctx)
		}
		if !s.remoteShardReady(ctx, members, shard) {
			return false
		}
	}
	return true
}

func (s *ShardGroup) remoteShardReady(ctx context.Context, members []Member, shard uint64) bool {
	route := s.routingView()
	for _, replica := range route.placement.members(shard) {
		node := route.node(shard, replica)
		if node == "" {
			continue
		}
		if ctx.Err() != nil {
			return false
		}
		if leader, ready, err := s.transport.forwardShardStatusAt(ctx, node, s.transport.addrIn(members, node), shard); err == nil && ready {
			s.rememberLeaderIn(route, shard, leader)
			return true
		}
	}
	return false
}

func (s *ShardGroup) localShardStatus(shard uint64) (uint64, bool, error) {
	route := s.routingView()
	if !route.placement.contains(shard, route.local(shard)) {
		return 0, false, ErrNotMember
	}
	info := s.nh.GetNodeHostInfo(dragonboat.NodeHostInfoOption{SkipLogInfo: true})
	if !servingReplicaRecovered(info.ShardInfoList, shard, route.local(shard)) {
		return 0, false, nil
	}
	leader, _, ok, err := s.nh.GetLeaderID(shard)
	if err == nil && ok {
		s.rememberLeaderIn(route, shard, leader)
	}
	return leader, ok, err
}

// 动态副本重启时先以最初 learner 角色恢复。已知 leader 并不表示历史
// 晋升已经重放，必须等对应身份的状态机与投票角色恢复后才对外报就绪。
func servingReplicaRecovered(infos []dragonboat.ShardInfo, shard, replica uint64) bool {
	for _, info := range infos {
		if info.ShardID == shard && info.ReplicaID == replica {
			return !info.Pending && !info.IsNonVoting && !info.IsWitness
		}
	}
	return false
}

// BalanceLeaders 请求当前 leader 把各分片转移到确定性的
// 目标副本。返回本节点发起的转移数。
//
// 只有「本节点当前是 leader」时才发请求：所有节点都可以在
// 就绪后调这个方法，但一个分片只会有一个发起者。转移是
// Dragonboat 自身的 Raft leader transfer，不改副本集、不停服。
func (s *ShardGroup) BalanceLeaders() (int, error) {
	return s.BalanceLeadersExcluding(nil)
}

// BalanceLeadersExcluding keeps fenced service nodes as replicas while moving
// leadership to an eligible placed replica. It does not change membership.
func (s *ShardGroup) BalanceLeadersExcluding(excluded map[NodeID]uint64) (int, error) {
	route := s.routingView()
	requested := 0
	var firstErr error
	for i := uint64(0); i < s.count; i++ {
		shard := s.shardBase() + i
		// Access-only nodes must also stop trusting a cached fenced leader.
		// Clearing only this matching value preserves a concurrent fresh probe.
		if i < uint64(len(route.leaderCache)) {
			cached := route.leaderCache[i].Load()
			if cached != 0 && excluded[route.node(shard, cached)] != 0 {
				route.leaderCache[i].CompareAndSwap(cached, 0)
			}
		}
		if !route.placement.contains(shard, route.local(shard)) {
			continue
		}
		leader, _, ok, err := s.nh.GetLeaderID(shard)
		target, placed := route.placement.leader(shard)
		if placed && excluded[route.node(shard, target)] != 0 {
			placed = false
			for _, candidate := range route.placement.members(shard) {
				node := route.node(shard, candidate)
				if node != "" && excluded[node] == 0 {
					target, placed = candidate, true
					break
				}
			}
		}
		if err != nil || !ok || !placed || leader != route.local(shard) || leader == target {
			continue
		}
		if err := s.nh.RequestLeaderTransfer(shard, target); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		requested++
	}
	return requested, firstErr
}

// LeadersBalanced 报告全部分片是否已落在目标 leader 上。
func (s *ShardGroup) LeadersBalanced() bool {
	route := s.routingView()
	for i := uint64(0); i < s.count; i++ {
		shard := s.shardBase() + i
		if !route.placement.contains(shard, route.local(shard)) {
			continue
		}
		leader, _, ok, err := s.nh.GetLeaderID(shard)
		target, placed := route.placement.leader(shard)
		if err != nil || !ok || !placed || leader != target {
			return false
		}
	}
	return true
}

// Close 停掉所有分片。
//
// 不关 NodeHost：它是元数据组的，由那边关（两者共享同一个实例，
// 这正是分片的意义所在）。
func (s *ShardGroup) Close() error {
	route := s.routingView()
	s.lifecycleMu.Lock()
	s.lifecycleClosed = true
	running := make(map[uint64]uint64, len(s.runningReplicas))
	for shard, id := range s.runningReplicas {
		running[shard] = id
	}
	managed := s.runningReplicas != nil
	s.lifecycleMu.Unlock()
	s.readMu.Lock()
	s.readStop = true
	s.readMu.Unlock()
	s.readWG.Wait()
	s.mergeMu.Lock()
	s.mergeStop = true
	s.mergeMu.Unlock()
	// 已入队的写不能丢：它可能已被 worker 交给 Raft。等它们拿到明确
	// 结果后再停副本；mergeStop 只阻止新的请求进入。
	s.mergeWG.Wait()
	if s.transport != nil {
		s.transport.unregisterShardGroup(s)
	}
	var firstErr error
	for i := uint64(0); i < s.count; i++ {
		shard := s.shardBase() + i
		replica := route.local(shard)
		if managed {
			replica = running[shard]
		}
		if replica == 0 || (!managed && !route.placement.contains(shard, replica)) {
			continue
		}
		// 副本号要传本节点真实的那个。传 0 会得到 "shard not found"
		// ——库不会据此去查，0 就是一个不存在的副本号。那个错误在停机
		// 路径上无害，但它会盖掉停机过程里真正的那个。
		if err := s.nh.StopReplica(shard, replica); err != nil &&
			firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// StartSessionShards 在元数据组的 NodeHost 上起会话分片。
//
// 必须在元数据组之后调：NodeHost 是它建的。共享一个 NodeHost 的好处
// 正是 dragonboat 的多分片模型——一套传输、一次批量落盘。
func (g *TLSGroup) StartSessionShards(opt ShardOptions) (*ShardGroup, error) {
	if opt.Base != 0 && opt.Base != shardSessionBase {
		return nil, errors.New("cluster: 会话分片起始号不可改变")
	}
	opt.Base = shardSessionBase
	if opt.LayoutName == "" {
		opt.LayoutName = sessionLayoutName
	}
	if opt.Label == "" {
		opt.Label = "会话"
	}
	return g.StartShardGroup(opt)
}

// StartShardGroup 在共享 NodeHost 上启动一个独立的分片状态机组。
// 不同组必须使用互不重叠的 shard ID 区间和不同的布局文件。
func (g *TLSGroup) StartShardGroup(opt ShardOptions) (*ShardGroup, error) {
	grp := g.g()
	if grp == nil {
		return nil, errors.New("cluster: 元数据组还没装配完成")
	}
	dg, ok := grp.(*dragonGroup)
	if !ok {
		return nil, errors.New("cluster: 当前复制组不支持分片")
	}
	if (opt.Apply == nil && opt.ApplyBatch == nil) || opt.AppliedIndex == nil ||
		opt.SnapshotTo == nil || opt.RestoreFrom == nil {
		return nil, errors.New("cluster: 分片组缺少状态机回调")
	}
	count := opt.Count
	if count == 0 {
		count = defaultSessionShards
	}
	base := opt.Base
	if base == 0 {
		base = shardSessionBase
	}
	if base <= metaShardID || count > ^uint64(0)-base {
		return nil, fmt.Errorf("cluster: 无效的分片区间 [%d,%d)", base, base+count)
	}
	if err := g.ensureShardRangeAvailable(base, count); err != nil {
		return nil, err
	}
	label := opt.Label
	if label == "" {
		label = "分片"
	}
	layoutName := opt.LayoutName
	if layoutName == "" {
		layoutName = sessionLayoutName
	}
	replica, ok := opt.Replicas[g.id]
	if !ok || replica == 0 {
		return nil, fmt.Errorf("cluster: 副本号映射里没有本节点 %q", g.id)
	}
	admitted := true
	if opt.Layout != nil {
		var err error
		opt, admitted, err = opt.Layout.options(opt, g.id)
		if err != nil {
			return nil, err
		}
	}

	initiallyAdmitted := admitted
	dynamic := opt.State != nil && opt.State.Generation > 1
	if opt.State != nil {
		if err := opt.State.Validate(); err != nil {
			return nil, err
		}
		if opt.State.Base != base || opt.State.Count != count {
			return nil, errors.New("cluster: 恢复布局分片范围不符")
		}
		if dynamic {
			if opt.PrepareReplica == nil {
				return nil, errors.New("cluster: 动态恢复缺少副本身份准备回调")
			}
			admitted = false
			serving := opt.State.Current
			if opt.State.RoutingTarget {
				serving = opt.State.Target
			}
			for _, members := range serving {
				if _, ok := members[g.id]; ok {
					admitted = true
					break
				}
			}
		}
	}
	placement, err := newShardPlacement(base, opt.Replicas, count, opt.ReplicationFactor)
	if err != nil {
		return nil, err
	}
	hasExisting := false
	for i := uint64(0); i < count; i++ {
		if dg.nh.HasNodeInfo(base+i, replica) {
			hasExisting = true
			break
		}
	}
	// 未分配数据分片的新成员只挂远程访问结构，继续保持不就绪。
	// 不在其磁盘写布局守卫，否则会把尚未迁移的节点伪装成初始副本。
	// 动态迁入节点从未承载初始布局，不能把其新身份日志误认成旧 RF=all
	// 日志。它通过复制布局及 PrepareReplica 验证身份；初始节点仍检查旧守卫。
	if admitted && (!dynamic || initiallyAdmitted) {
		if err := ensureShardLayout(g.dir, layoutName, label,
			makeSessionLayout(count, opt.ReplicationFactor, opt.Replicas),
			hasExisting); err != nil {
			return nil, err
		}
	} else if hasExisting && !dynamic {
		return nil, errors.New("cluster: 本地存在分片日志但复制布局不包含本节点")
	}
	s := &ShardGroup{
		awaitingPlacement: !admitted,
		runningReplicas:   make(map[uint64]uint64), replicaOptions: &opt,
		nh: dg.nh, base: base, count: count, replica: replica, applyTO: opt.ApplyTimeout,
		applied:             opt.AppliedIndex,
		placement:           placement,
		leaderCache:         make([]atomic.Uint64, count),
		leaderProbe:         make([]atomic.Pointer[leaderProbeState], count),
		read:                opt.ReadSession,
		withOwnershipSource: opt.WithOwnershipSource,
		readLane:            make(map[uint64]*sessionReadLane),
		merge:               opt.MergeProposals,
		mergeMax:            opt.MergeMaxItems,
		mergeNoValue:        opt.MergeIgnoresResult,
		mergeLane:           make(map[uint64]*leaderProposalLane),
		transport:           g, replicaNode: make(map[uint64]NodeID, len(opt.Replicas)),
	}
	if s.mergeMax == 0 {
		s.mergeMax = leaderProposalMergeDefaultMax
	}
	if s.mergeMax < 1 || s.mergeMax > leaderProposalMergeHardMax {
		return nil, fmt.Errorf("cluster: leader提案合批上限%d超出1到%d",
			s.mergeMax, leaderProposalMergeHardMax)
	}
	s.readRemote = s.readRemoteSessions
	for id, n := range opt.Replicas {
		if n != 0 {
			s.replicaNode[n] = id
		}
	}
	s.stats.dur = metrics.NewHistogram(metrics.LatencyBuckets()...)
	if s.applyTO <= 0 {
		s.applyTO = 10 * time.Second
	}

	s.routing.Store(initialRoutingSnapshot(s))
	if dynamic {
		route, err := routingSnapshotForState(*opt.State, g.id, opt.State.RoutingTarget)
		if err != nil {
			return nil, err
		}
		route.awaitingPlacement = !admitted
		s.routing.Store(route)
	}
	for i := uint64(0); i < count; i++ {
		shard := base + i
		if dynamic {
			local, exists := opt.State.Current[shard][g.id]
			fresh := false
			if !exists {
				local, exists = opt.State.Target[shard][g.id]
				fresh = exists
			}
			if !exists {
				continue
			}
			retired, err := replicaRetired(g.dir, shard, local.ID)
			if err != nil {
				_ = s.Close()
				return nil, err
			}
			if retired {
				_, retained := opt.State.Target[shard][g.id]
				if !opt.State.RoutingTarget || retained {
					_ = s.Close()
					return nil, errors.New("cluster: 复制布局要求恢复已退役身份")
				}
				continue
			}
			machine := newShardMachine(opt, shard, local.ID, fresh)
			create := func(uint64, uint64) sm.IOnDiskStateMachine { return machine }
			// Dragonboat 会校验持久化 bootstrap 信息，既有初始副本必须
			// 重放原始参数；不能因为布局已升级就把 bootstrap 改成 join。
			bootstrap := false
			initial := map[uint64]dragonboat.Target{}
			if dg.nh.HasNodeInfo(shard, local.ID) && local.ID == opt.Replicas[g.id] && placement.contains(shard, local.ID) {
				bootstrap = opt.Bootstrap
				if opt.ReplicationFactor != 0 {
					starter, _ := placement.leader(shard)
					bootstrap = local.ID == starter
				}
				if bootstrap {
					for _, member := range placement.members(shard) {
						initial[member] = opt.Peers[s.replicaNode[member]]
					}
				}
			}
			// 动态加入的身份最初都是 learner；即使布局已经完成，也必须
			// 保持该启动角色，交由历史晋升日志恢复投票权，否则重放会 panic。
			startedAsLearner := local.ID != opt.Replicas[g.id] || !placement.contains(shard, local.ID)
			if err := dg.nh.StartOnDiskReplica(initial, !bootstrap, create, shardReplicaConfig(dg.nh, shard, local.ID, fresh || startedAsLearner)); err != nil {
				_ = s.Close()
				return nil, fmt.Errorf("cluster: 恢复分片 %d 身份 %d: %w", shard, local.ID, err)
			}
			s.runningReplicas[shard] = local.ID
			continue
		}
		if !placement.contains(shard, replica) {
			continue
		}
		// RF=all 保持历史冷启动方式。选择性放置时，每个分片的首选
		// 副本是唯一冷启动发起者；否则 node.mode=bootstrap 恰好不在
		// 某个分片里时，没有任何节点会创建那条 Raft 日志。
		starter, _ := placement.leader(shard)
		bootstrap := opt.Bootstrap
		if opt.ReplicationFactor != 0 {
			bootstrap = replica == starter
		}
		initial := map[uint64]dragonboat.Target{}
		if bootstrap {
			for _, member := range placement.members(shard) {
				id := s.replicaNode[member]
				addr, has := opt.Peers[id]
				if id == "" || !has || addr == "" {
					_ = s.Close()
					return nil, fmt.Errorf("cluster: %s分片 %d 的副本 %d 缺少节点地址", label, shard, member)
				}
				initial[member] = addr
			}
		}
		machine := newShardMachine(opt, shard, replica, false)
		cfg := shardReplicaConfig(dg.nh, shard, replica, false)
		create := func(uint64, uint64) sm.IOnDiskStateMachine { return machine }
		if err := dg.nh.StartOnDiskReplica(initial, !bootstrap, create, cfg); err != nil {
			_ = s.Close()
			return nil, fmt.Errorf("cluster: 启动%s分片 %d 失败: %w", label, shard, err)
		}
		s.runningReplicas[shard] = replica
	}
	if err := g.registerShardGroup(s); err != nil {
		_ = s.Close()
		return nil, err
	}
	if base == shardSessionBase {
		g.shardMu.Lock()
		if g.shards != nil && g.shards != s {
			g.shardMu.Unlock()
			_ = s.Close()
			return nil, errors.New("cluster: 会话分片组已经启动")
		}
		g.shards = s
		g.shardMu.Unlock()
	}
	return s, nil
}

// shardReplicaConfig 是全部数据分片共用的 raft 参数。
//
// 刻度数按 NodeHost 实际使用的 RTT 折算，与元数据组一致（CLU-321）。取自 nh 而不是
// 另传一个时长：分片就跑在这个 NodeHost 上，两处各说各的正是写死 10 与 1 时的
// 毛病——RTT 配成 5 毫秒，分片 50 毫秒收不到心跳就换 leader。
func shardReplicaConfig(nh *dragonboat.NodeHost, shard, replica uint64, nonVoting bool) dbconfig.Config {
	rtt := time.Duration(nh.NodeHostConfig().RTTMillisecond) * time.Millisecond
	heartbeat, election := raftTicks(rtt)
	return dbconfig.Config{
		ReplicaID: replica, ShardID: shard,
		ElectionRTT: election, HeartbeatRTT: heartbeat, CheckQuorum: true,
		// 迁移必须以刚读到的成员版本提交，不能让过期控制器修改新布局。
		OrderedConfigChange: true, IsNonVoting: nonVoting,
	}
}

// shardLeaderTargets 按 replica ID 排序后轮转分配分片 leader。
// 不用 map 迭代顺序：各节点必须为同一分片算出同一目标，
// 否则它们会反复把 leader 来回转移。
func shardLeaderTargets(replicas map[NodeID]uint64, count uint64) []uint64 {
	p, err := newSessionPlacement(replicas, count, 0)
	if err != nil {
		return nil
	}
	return p.leaders()
}
