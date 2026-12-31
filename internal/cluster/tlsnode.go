package cluster

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lni/dragonboat/v4"
	dbconfig "github.com/lni/dragonboat/v4/config"
)

/*
跨进程的复制组(CLU-060、CLU-096)。

一个节点对外只开**一个**端口、只用**一套**证书(CLU-076)。这条约束两次
换共识库(自写 → hashicorp/raft → dragonboat)之后都仍然成立，做法是在同一个
TLS 监听上按连接的第一个字节分流:

	'R' → 交给共识库的传输(选举、复制、快照、领导权转移)。现在是
	      dragonboat，而它的报文由 dragontransport.go 那层自定义传输承接,
	      不是库自带的那一套——理由见那个文件开头
	'O' → 本项目自己的请求(写入转发、mesh 消息帧、Admin 扇出查询)

分流而不是给 raft 另开一个端口，理由不只是"少开一个端口":部署清单里
每多一个端口就多一处要在 k8s Service、防火墙与证书 SAN 里对齐的东西,
而漏掉其中任何一处的现象都是"集群起不来",不指向真因。

证书的 CommonName 必须等于节点 ID,两个方向都查：服务端查客户端证书,
客户端查服务端证书。少查一个方向的后果是一个拿着合法证书的节点可以
冒充另一个节点的身份参与投票。
*/

const (
	// 连接的第一个字节标明这条连接是给谁的。
	//
	// 用一个字节而不是握个手:拿到连接的那一层(现在是
	// dragontransport.go)立刻开始说 raft 自己的帧，我们没有插入
	// 一轮握手的余地。
	markRaft byte = 'R'
	markOwn  byte = 'O'
)

// TLSOptions 是跨进程复制组的装配参数。
type TLSOptions struct {
	// ResolveMemberIdentity reads committed host metadata; empty means unknown.
	ResolveMemberIdentity func(context.Context, uint64) (NodeID, error)
	// ID 是本节点 ID,须与本节点证书的 CommonName 一致。
	ID NodeID
	// Addr 是监听地址，同时是告知对端的地址。
	Addr string
	// Replicas 是节点 ID 到副本号的映射（cluster.replication.replicas）。
	// 共识库按 uint64 认成员，而本项目的身份是字符串节点 ID（CLU-069）。
	Replicas map[NodeID]uint64
	// Peers 是**初始**成员：节点 ID 到地址。之后以日志里的成员变更为准
	// (CLU-090),所以这张表只在 bootstrap 那一次起作用。
	Peers map[NodeID]string
	// TLS 是节点之间的互信材料。
	TLS *tls.Config
	// Dir 是快照目录。
	Dir string

	// 状态机的三个回调，见 RaftOptions。
	Apply      func(index uint64, data []byte) error
	ApplyBatch func(entries []ShardEntry) error
	// AppliedIndex 回报已持久化到哪一条（CLU-109）：on-disk 状态机在
	// Open 时要这个数字，报 0 就是丢数据。
	AppliedIndex func() uint64
	SnapshotTo   func(w io.Writer) error
	RestoreFrom  func(r io.Reader) error

	// Bootstrap 为真时用 Peers 创建新集群。
	Bootstrap bool
	// NonVoting 是元数据副本的初始角色；重启须保留原值。
	NonVoting bool
	// Output 是库内部日志的出口。
	Output io.Writer

	// 下面几项为 0 时取默认值。
	HeartbeatTimeout   time.Duration
	ElectionTimeout    time.Duration
	LeaderLeaseTimeout time.Duration
	CommitTimeout      time.Duration
	ApplyTimeout       time.Duration
	SnapshotThreshold  uint64
	TrailingLogs       uint64
	SnapshotInterval   time.Duration
	// DialTimeout 是连对端的上限。0 表示 2 秒。
	DialTimeout time.Duration
	// RTT 是共识库的 tick 间隔（cluster.replication.rtt）。0 表示 100
	// 毫秒。心跳与选举的刻度数跟着它缩放，故障检测的时长不随它变
	// （见 newDragonGroup，CLU-132）。
	RTT time.Duration
}

// TLSGroup 是一个通过 TLS 与其它进程复制日志的节点。
type TLSGroup struct {
	// memberCtx 取消之后不再读成员表，改用 lastMembers（CLU-322）。测试直接
	// 构造的实例没有它，等同于永不叫停。
	memberCtx             context.Context
	stopMembers           context.CancelFunc
	lastMembers           atomic.Pointer[[]Member]
	resolveMemberIdentity func(context.Context, uint64) (NodeID, error)
	id                    NodeID
	dir                   string
	// group 是原子的：hraft.NewRaft 在返回**之前**就起了协程并开始拨号,
	// 而拨号要反查成员(idOf)。装配协程这边 g.group = group 的赋值与
	// 那些协程的读取是并发的——-race 当场抓到过这一条。
	group   atomic.Pointer[groupRef]
	ln      net.Listener
	tlsCfg  *tls.Config
	peers   map[NodeID]string
	dialTO  time.Duration
	applyTO time.Duration
	// reqTO 是本项目那条协议一次问答的上限（读写同一个值）。
	reqTO time.Duration
	// pool 是 markOwn 连接的池子（CLU-038）。见 peerpool.go。
	pool peerPool
	// controlPool 只给幂等的控制请求用，与写 RPC 互不拖累（CLU-324）。
	controlPool peerPool
	// ownAccepted 是入站的 markOwn 连接计数，见 intake 里的说明。
	ownAccepted   atomic.Int64
	draining      atomic.Bool
	nodeControlMu sync.RWMutex
	nodeQuiesce   func(context.Context) error
	// ownConns 只跟踪本项目协议的入站长连接，不含 Dragonboat 的 Raft
	// 连接。进入 drain 时主动关掉它们，让对端正在等待的写立刻解除；
	// 否则优雅停机会留下整整一个 reqTO 的黑洞窗口。
	ownMu     sync.Mutex
	ownConns  map[net.Conn]struct{}
	ownReject bool
	// ownClosed 由 Close 在关掉监听之后置位，此后不再登记任何入站连接。
	ownClosed bool
	ownActive int
	ownDone   chan struct{}
	// learned 是拨号时学到的"地址到节点 ID"。
	//
	// 新加入的节点配置里只有自己（peers 只需写自己，见 Peers 的说明），
	// 而它要回话的那个 leader 地址既不在 peers 里、也读不到成员列表
	// （读成员要先入组，入组又要先能回话）。于是拨号在地址未知时按
	// "链校验通过就认下它报的 CommonName"处理，并把结果记在这里——
	// 之后同一个地址就有名字了。
	//
	// 这不放宽 CLU-068：证书仍须由复制 CA 签出，拿设备证书照样冒充不了
	// 节点。放宽的只是"必须事先知道对面叫什么"，而那一条在加入那一刻
	// 本来就不可能成立。
	learnedMu sync.RWMutex
	learned   map[string]NodeID
	// dragon 是共识库的传输层，分流到 markRaft 的连接交给它。
	//
	// 装配期为空是正常状态：复制组要等注册表建好才能起（装快照要重建
	// 热视图），而监听在那之前就开着了。那段时间里进来的 raft 连接被
	// 直接关掉，对端会重试。
	dragon atomic.Pointer[dragonTransport]

	// mesh 消息的处理函数，见 meshnode.go。
	meshMu sync.RWMutex
	meshFn func(NodeID, MeshPayload) error

	// Admin 扇出查询的处理函数，见 query.go。
	queryMu sync.RWMutex
	queryFn QueryHandler

	// shadow handlers 只接收上层自描述字节，cluster 不依赖 shadow 包。
	// 读写分成两种 wire kind，因为只有只读请求可在坏连接上安全重试。
	shadowMu    sync.RWMutex
	shadowWrite func(NodeID, []byte) ([]byte, error)
	shadowRead  func([]byte) ([]byte, error)

	// shards 是会话分片组。放在 TLSGroup 上是为了让已有的
	// markOwn 协议能把一个合并好的提案直接送到分片 leader，
	// 省掉先交给本地 follower、再由 Dragonboat 转发的一跳。
	shardMu     sync.RWMutex
	shards      *ShardGroup
	shardGroups map[uint64]*ShardGroup
	// ownership 是分片 leader 内存所有权服务（CLU-008/009）。
	ownershipMu      sync.RWMutex
	ownership        *ShardOwnership
	ownershipIngress func(NodeID, func()) error

	closeOnce sync.Once
}

// wireMsg 是本项目自己那条协议的请求。
//
// raft 自己的报文(投票、追加、快照)**不在这里**:它们在同一条 TLS
// 连接上，但走 'R' 那一支交给 dragontransport.go。这里只剩六类本项目
// 的消息。
type wireMsg struct {
	Kind uint8
	From string
	// Data 是转发给 leader 的那条命令。
	Data []byte
	// Shard 是会话分片提案的分片号。
	Shard uint64
	// Mesh 承载消息面的负载(消息帧、兴趣通告、设备归属),见 meshnode.go。
	Mesh *MeshPayload
	// Query 是 Admin 面的扇出查询(契约 12),见 query.go。
	Query *wireQuery
	// Ownership 是不写日志的会话所有权 RPC。
	Ownership *wireOwnership
	// SessionRead 是未承载会话分片的 Access 节点发起的只读请求。
	SessionRead *wireSessionRead
}

type wireResp struct {
	OK  bool
	Err string
	// Value 是状态机返回的判定值。会话批量提案用它携带
	// stale bitmap，所以不能在跨节点路由时丢掉。
	Value uint64
	// Rows 是扇出查询的结果行，已经编码成字节。
	//
	// 不用 []any：gob 要求注册具体类型，而每种查询的行类型不同——
	// 让传输层认识每一种，等于把它和每个查询绑在一起。
	Rows [][]byte
	// NextCursor 是本节点的续读位置，空表示读完了。
	NextCursor string
	// Owner/PrevValue/Found 是所有权 Claim/Lookup 的返回值。
	Owner            string
	PrevValue        uint64
	Found            bool
	OwnershipResults []wireOwnershipResult
	// Data 是上层自描述编码的会话快照；Found 区分不存在与空内容。
	Data               []byte
	SessionReadResults []wireSessionReadResult
}

const (
	wirePropose uint8 = iota + 1
	wireMesh
	// wireQueryKind 与类型 wireQuery 区分开：同名会让「消息类型」与
	// 「消息载荷」撞在一个标识符上。
	wireQueryKind
	// wireShardPropose 只路由一跳，且与 wirePropose 一样不重试。
	wireShardPropose
	wireOwnershipKind
	wireSessionReadKind
	wireShardStatusKind
	wireShardBarrierKind
	wireShadowWriteKind
	wireShadowReadKind
	wireReplicaControlKind
	wireNodeQuiesceKind
	wireMetadataPrepareKind
)

type wireSessionRead struct {
	Shard     uint64
	ClientID  string
	ClientIDs []string
}

type wireSessionReadResult struct {
	Data  []byte
	Found bool
	Err   string
}

type wireOwnership struct {
	Op       uint8
	ClientID string
	Node     string
	Epoch    uint64
	Eviction *Eviction
	Claims   []wireOwnershipClaimItem
}

type wireOwnershipClaimItem struct {
	ClientID string
	Node     string
}

type wireOwnershipResult struct {
	Epoch     uint64
	PrevNode  string
	PrevEpoch uint64
	Had       bool
	Err       string
	// Claim 与 session cell 使用同一个 shard。非副本 Access 节点可在这次
	// 应答里顺带拿到只读快照，避免 CONNECT 随后再发一轮 SessionRead RPC。
	SessionData  []byte
	SessionFound bool
	SessionRead  bool
}

const (
	wireOwnershipClaim uint8 = iota + 1
	wireOwnershipRelease
	wireOwnershipLookup
	wireOwnershipEvict
	wireOwnershipClaimBatch
)

// ListenTLS 在 opt.Addr 上接受集群连接并启动复制组。
func ListenTLS(opt TLSOptions) (*TLSGroup, error) {
	switch {
	case opt.ID == "":
		return nil, errors.New("cluster: 缺少节点 ID")
	case opt.TLS == nil:
		return nil, errors.New("cluster: 缺少节点间互信材料")
	}
	serverCfg := opt.TLS.Clone()
	serverCfg.ClientAuth = tls.RequireAndVerifyClientCert
	if serverCfg.ClientCAs == nil {
		serverCfg.ClientCAs = serverCfg.RootCAs
	}
	ln, err := tls.Listen("tcp", opt.Addr, serverCfg)
	if err != nil {
		return nil, fmt.Errorf("cluster: 监听 %s 失败: %w", opt.Addr, err)
	}

	peers := make(map[NodeID]string, len(opt.Peers))
	for id, addr := range opt.Peers {
		peers[id] = addr
	}
	memberCtx, stopMembers := context.WithCancel(context.Background())
	g := &TLSGroup{
		memberCtx: memberCtx, stopMembers: stopMembers,
		id: opt.ID, dir: opt.Dir, ln: ln, tlsCfg: opt.TLS, peers: peers, resolveMemberIdentity: opt.ResolveMemberIdentity,
		dialTO: opt.DialTimeout, applyTO: opt.ApplyTimeout,
	}
	if g.dialTO <= 0 {
		g.dialTO = 2 * time.Second
	}
	if g.applyTO <= 0 {
		g.applyTO = 10 * time.Second
	}
	// 一次问答的上限要容得下对端那一侧最慢的那件事：wirePropose
	// 与 wireShardPropose 会在对端等一次共识提交，而那件事自己的
	// 上限就是 applyTO。只给 applyTO
	// 的话，一次正好用满额度的提交会在本侧先超时，于是「对端其实提交
	// 成功了而发起方报失败」——而那是最难查的一类不一致。
	g.reqTO = g.applyTO + g.dialTO

	group, derr := newDragonGroup(DragonOptions{
		ID: opt.ID, Dir: opt.Dir,
		Replicas: opt.Replicas, Peers: peers,
		Apply: opt.Apply, ApplyBatch: opt.ApplyBatch, AppliedIndex: opt.AppliedIndex,
		SnapshotTo: opt.SnapshotTo, RestoreFrom: opt.RestoreFrom,
		Transport:    g.DragonTransportFactory(),
		Bootstrap:    opt.Bootstrap,
		NonVoting:    opt.NonVoting,
		ApplyTimeout: opt.ApplyTimeout,
		RTT:          opt.RTT,
		RestartShard: func(ctx context.Context, shard, replica uint64) error {
			s := g.shardGroup(shard)
			if s == nil {
				return ErrNotMember
			}
			return s.restartReplica(ctx, shard, replica)
		},
	})
	if derr != nil {
		_ = ln.Close()
		return nil, derr
	}
	g.group.Store(&groupRef{g: group})
	go g.serve()
	return g, nil
}

// g 取当前的复制组。装配未完成时为 nil。
//
// 返回 nil 而不是阻塞等装配完成：拨号发生在库自己的协程上，让它在那里
// 等一个装配锁会把启动顺序变成"谁先拿到锁"。拿不到组就让这次拨号失败,
// 库会重试。
func (t *TLSGroup) g() replicationGroup {
	ref := t.group.Load()
	if ref == nil {
		return nil
	}
	return ref.g
}

// Addr 是实际监听地址。
func (g *TLSGroup) Addr() string {
	if g.ln == nil {
		return ""
	}
	return g.ln.Addr().String()
}

// Propose 提交一条命令。
//
// 非 leader 时转发给 leader 走本项目自己那条连接，而不是让调用方重试:
// 控制面的写入可以落在任何一个节点上(负载均衡器后面哪台都行),而
// 「这台不是 leader」是集群内部的事，不该变成 API 的错误(CLU-071)。
//
// 转发只做一跳：收到转发的节点若也不是 leader,直接把 ErrNotLeader 回去。
// 再转一次就可能在两个都以为对方是 leader 的节点之间来回弹。
func (g *TLSGroup) Propose(data []byte) error {
	if g.draining.Load() {
		return ErrDraining
	}
	grp := g.g()
	if grp == nil {
		return ErrNotLeader
	}
	err := grp.Propose(data)
	if !errors.Is(err, ErrNotLeader) {
		return err
	}
	lead := grp.LeaderID()
	if lead == "" || lead == g.id {
		return ErrNotLeader
	}
	return g.forward(lead, data)
}

// Barrier 等本节点把已提交的日志应用完。
func (g *TLSGroup) Barrier(timeout time.Duration) error {
	grp := g.g()
	if grp == nil {
		return ErrNotLeader
	}
	return grp.Barrier(timeout)
}

// IsLeader 报告本节点此刻是否是 leader。
func (g *TLSGroup) IsLeader() bool {
	grp := g.g()
	return grp != nil && grp.IsLeader()
}

// LeaderID 返回当前 leader,未知时为空。
func (g *TLSGroup) LeaderID() NodeID {
	grp := g.g()
	if grp == nil {
		return ""
	}
	if id := grp.LeaderID(); id != "" {
		return id
	}
	if dg, ok := grp.(*dragonGroup); ok {
		leader, _, valid, err := dg.nh.GetLeaderID(metaShardID)
		if err == nil && valid {
			for _, info := range dg.nh.GetNodeHostInfo(dragonboat.NodeHostInfoOption{SkipLogInfo: true}).ShardInfoList {
				if info.ShardID == metaShardID {
					return g.idOf(info.Replicas[leader])
				}
			}
		}
	}
	return ""
}

// AppliedIndex 本节点已应用到第几条日志。
func (g *TLSGroup) AppliedIndex() uint64 {
	grp := g.g()
	if grp == nil {
		return 0
	}
	return grp.AppliedIndex()
}

// Snapshot 立刻做一次快照，供运维与备份使用。
func (g *TLSGroup) Snapshot() error {
	grp := g.g()
	if grp == nil {
		return ErrNotLeader
	}
	return grp.Snapshot()
}

// Drain 标记排空。之后 Propose 返回 ErrDraining，并立即断开本项目协议的
// 入站连接。Raft 连接归 Dragonboat 管理，继续存活到 Close 以完成正常收尾。
func (g *TLSGroup) Drain() {
	g.draining.Store(true)
	g.ownMu.Lock()
	conns := make([]net.Conn, 0, len(g.ownConns))
	for c := range g.ownConns {
		conns = append(conns, c)
	}
	g.ownMu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// DrainGracefully 先停止接收新 RPC，再等已接收请求写完应答。等待期间保留
// Raft 与空闲应用连接，使既有写入得到确定结果，新请求得到明确拒绝。
// 超时只交回错误，不重放结果不确定的请求；最终 Close 负责强制收尾。
func (g *TLSGroup) DrainGracefully(ctx context.Context) error {
	g.ownMu.Lock()
	g.ownReject = true
	g.draining.Store(true)
	active := g.ownActive
	if active != 0 && g.ownDone == nil {
		g.ownDone = make(chan struct{})
	}
	done := g.ownDone
	g.ownMu.Unlock()
	if active == 0 {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 请求登记与排空关闸共用锁，避免 Wait 与新增在途请求之间出现空窗。
func (g *TLSGroup) beginOwnRequest() bool {
	g.ownMu.Lock()
	defer g.ownMu.Unlock()
	if g.ownReject {
		return false
	}
	g.ownActive++
	return true
}

func (g *TLSGroup) finishOwnRequest() {
	g.ownMu.Lock()
	defer g.ownMu.Unlock()
	g.ownActive--
	if g.ownActive == 0 && g.ownDone != nil {
		close(g.ownDone)
	}
}

// Close 停掉复制组与监听。
func (g *TLSGroup) Close() error {
	var err error
	g.closeOnce.Do(func() {
		g.Drain()
		if grp := g.g(); grp != nil {
			err = grp.Close()
		}
		if dt := g.dragon.Load(); dt != nil {
			_ = dt.Close()
		}
		g.pool.closeAll()
		g.controlPool.closeAll()
		if g.ln != nil {
			if cerr := g.ln.Close(); err == nil {
				err = cerr
			}
		}
		// Drain 与关闭监听之间仍可能接入一条连接。它会明确回复
		// ErrDraining；监听关闭后再扫一次，避免其空闲读协程残留。
		//
		// 只扫不够：还在握手的那条尚未登记，扫不到，随后照样登记进来，由
		// 这个已关闭的实例一直应答下去（CLU-317）。所以先关登记再扫，
		// 两者共用一把锁，一条连接要么被扫到，要么登记不上。
		g.ownMu.Lock()
		g.ownClosed = true
		g.ownMu.Unlock()
		g.Drain()
	})
	return err
}

// serve 接受连接并按第一个字节分流。
func (g *TLSGroup) serve() {
	for {
		c, err := g.ln.Accept()
		if err != nil {
			return
		}
		go g.intake(c)
	}
}

// intake 校验对端身份，读一个字节，把连接交给对应的协议。
func (g *TLSGroup) intake(c net.Conn) {
	peer, err := handshakePeer(c)
	if err != nil {
		_ = c.Close()
		return
	}
	var mark [1]byte
	if _, err := io.ReadFull(c, mark[:]); err != nil {
		_ = c.Close()
		return
	}
	switch mark[0] {
	case markRaft:
		// 交给库之后这条连接的生命周期归它管，这里不能 Close。
		if dt := g.dragon.Load(); dt != nil {
			dt.Incoming(c)
			return
		}
		// 传输层还没登记：复制组尚未装配完成。关掉让对端重试，而不是
		// 把连接挂着——挂着的那条在对端看来是"连上了但不回话"。
		_ = c.Close()
	case markOwn:
		// 数一下接了多少条本项目协议的连接。
		//
		// 唯一的读者是 peerpool_test.go 里那条「连接要复用」的回归用例：
		// 握手次数只有服务端数得到，而「每条消息一次握手」这个缺陷
		// （CLU-038）在功能上完全看不出来——它只在吞吐上显形，而那正是
		// 现有三套验收都不看的东西。
		g.ownMu.Lock()
		if g.ownClosed {
			g.ownMu.Unlock()
			_ = c.Close()
			return
		}
		if g.ownConns == nil {
			g.ownConns = make(map[net.Conn]struct{})
		}
		g.ownConns[c] = struct{}{}
		g.ownMu.Unlock()
		g.ownAccepted.Add(1)
		defer func() {
			g.ownMu.Lock()
			delete(g.ownConns, c)
			g.ownMu.Unlock()
			_ = c.Close()
		}()
		g.handleOwn(c, peer)
	default:
		_ = c.Close()
	}
}

// handshakePeer 完成握手并返回对端证书里的 CommonName。
func handshakePeer(c net.Conn) (string, error) {
	tc, ok := c.(*tls.Conn)
	if !ok {
		return "", nil
	}
	if err := tc.Handshake(); err != nil {
		return "", err
	}
	st := tc.ConnectionState()
	if len(st.PeerCertificates) == 0 {
		return "", errors.New("cluster: 对端没有证书")
	}
	return st.PeerCertificates[0].Subject.CommonName, nil
}

// handleOwn 处理一条连接上的请求，一问一答，直到对端关闭或空闲超时。
//
// 一条连接一个请求是接连接池之前的样子（CLU-038）。编解码器建在循环之外
// 是必须的，不是省事：gob 的类型定义每条流只发一次，每个请求新建一对的话
// 第二个请求就会解出「重复的类型定义」。
func (g *TLSGroup) handleOwn(c net.Conn, peer string) {
	dec := gob.NewDecoder(c)
	enc := gob.NewEncoder(c)
	for {
		// 空闲超时：对端进程消失时这条连接不会有任何事件，不设上限的话
		// 一个协程与一条连接就永久留在这里。上限明显大于客户端那侧的
		// 淘汰时限，见 peerServerIdleTimeout 的说明。
		//
		// contract:allow-time-now 空闲时限与写超时，契约列出的用途。
		if err := c.SetDeadline(time.Now().Add(peerServerIdleTimeout)); err != nil {
			return
		}
		var req wireMsg
		if err := dec.Decode(&req); err != nil {
			return // 对端正常关闭（io.EOF）、空闲超时，或者流坏了
		}
		// 声称的身份必须与证书一致：否则一个拿着合法证书的节点可以冒充
		// 另一个节点发消息（mesh 的驱逐通知就是以 From 为准的）。
		if peer != "" && peer != req.From {
			_ = enc.Encode(wireResp{Err: "node id"})
			return
		}
		err := func() error {
			accepted := g.beginOwnRequest()
			resp := wireResp{Err: ErrDraining.Error()}
			if accepted {
				defer g.finishOwnRequest()
				resp = g.dispatch(req)
			}
			// contract:allow-time-now 应答的写超时，同上。
			if err := c.SetDeadline(time.Now().Add(g.reqTO)); err != nil {
				return err
			}
			return enc.Encode(resp)
		}()
		if err != nil {
			return
		}
	}
}

func (g *TLSGroup) dispatch(req wireMsg) wireResp {
	switch req.Kind {
	case wireMesh:
		if req.Mesh == nil {
			return wireResp{Err: "empty mesh payload"}
		}
		return g.deliverMesh(NodeID(req.From), *req.Mesh)
	case wireQueryKind:
		if req.Query == nil {
			return wireResp{Err: "empty query"}
		}
		return g.runQuery(*req.Query)
	case wirePropose:
		if g.draining.Load() {
			return wireResp{Err: ErrDraining.Error()}
		}
		// 不再往下转：收到转发的节点若也不是 leader，回 ErrNotLeader。
		grp := g.g()
		if grp == nil {
			return wireResp{Err: ErrNotLeader.Error()}
		}
		if err := grp.Propose(append([]byte(nil), req.Data...)); err != nil {
			return wireResp{Err: err.Error()}
		}
		return wireResp{OK: true}
	case wireShardPropose:
		if g.draining.Load() {
			return wireResp{Err: ErrDraining.Error()}
		}
		shards := g.shardGroup(req.Shard)
		if shards == nil {
			return wireResp{Err: ErrNotLeader.Error()}
		}
		// 只允许当前 leader 在本地提交：如果路由期间发生了
		// leader 转移，返错给原调用方，绝不再转发一跳。
		value, err := shards.proposeLocalLeader(req.Shard, append([]byte(nil), req.Data...))
		if err != nil {
			return wireResp{Err: err.Error()}
		}
		return wireResp{OK: true, Value: value}
	case wireOwnershipKind:
		if req.Ownership == nil {
			return wireResp{Err: "empty ownership payload"}
		}
		if err := validateOwnershipSource(req.From, *req.Ownership); err != nil {
			return wireResp{Err: err.Error()}
		}
		g.ownershipMu.RLock()
		ownership := g.ownership
		ingress := g.ownershipIngress
		g.ownershipMu.RUnlock()
		if ownership == nil {
			return wireResp{Err: ErrNotLeader.Error()}
		}
		if ingress != nil {
			var response wireResp
			if err := ingress(NodeID(req.From), func() { response = ownership.dispatchWire(*req.Ownership) }); err != nil {
				return wireResp{Err: err.Error()}
			}
			return response
		}
		return ownership.dispatchWire(*req.Ownership)
	case wireSessionReadKind:
		if req.SessionRead == nil {
			return wireResp{Err: "empty session read"}
		}
		g.shardMu.RLock()
		shards := g.shards
		g.shardMu.RUnlock()
		if shards == nil {
			return wireResp{Err: ErrNotMember.Error()}
		}
		if len(req.SessionRead.ClientIDs) > 0 {
			if len(req.SessionRead.ClientIDs) > sessionReadBatchMax {
				return wireResp{Err: "session read batch too large"}
			}
			results := make([]wireSessionReadResult, len(req.SessionRead.ClientIDs))
			for i, clientID := range req.SessionRead.ClientIDs {
				if clientID == "" {
					results[i].Err = "empty session client id"
					continue
				}
				data, found, err := shards.readLocalSession(req.SessionRead.Shard, clientID)
				if err != nil {
					results[i].Err = err.Error()
					continue
				}
				results[i].Data, results[i].Found = data, found
			}
			return wireResp{OK: true, SessionReadResults: results}
		}
		if req.SessionRead.ClientID == "" {
			return wireResp{Err: "empty session read"}
		}
		data, found, err := shards.readLocalSession(req.SessionRead.Shard, req.SessionRead.ClientID)
		if err != nil {
			return wireResp{Err: err.Error()}
		}
		return wireResp{OK: true, Found: found, Data: data}
	case wireShardStatusKind:
		// drain后的本地Raft视图可能仍短暂显示自己是leader，但本节点已
		// 明确不再接写。继续把它报告给非副本Access会反复污染leader
		// 缓存，直到整个进程退出才恢复，实测形成约10秒黑洞。
		if g.draining.Load() {
			return wireResp{Err: ErrDraining.Error()}
		}
		shards := g.shardGroup(req.Shard)
		if shards == nil {
			return wireResp{Err: ErrNotMember.Error()}
		}
		leader, ready, err := shards.localShardStatus(req.Shard)
		if err != nil {
			return wireResp{Err: err.Error()}
		}
		return wireResp{OK: true, Found: ready, Value: leader}
	case wireShardBarrierKind:
		shards := g.shardGroup(req.Shard)
		if shards == nil {
			return wireResp{Err: ErrNotMember.Error()}
		}
		if err := shards.barrierLocal(req.Shard, g.reqTO); err != nil {
			return wireResp{Err: err.Error()}
		}
		return wireResp{OK: true}
	case wireReplicaControlKind:
		if g.draining.Load() {
			return wireResp{Err: ErrDraining.Error()}
		}
		shards := g.shardGroup(req.Shard)
		if shards == nil {
			return wireResp{Err: ErrNotMember.Error()}
		}
		ctx, cancel := context.WithTimeout(context.Background(), g.reqTO)
		defer cancel()
		data, err := shards.replicaControlResponse(ctx, req.Shard, req.Data)
		if err != nil {
			return wireResp{Err: err.Error()}
		}
		return wireResp{OK: true, Data: data}
	case wireMetadataPrepareKind:
		ctx, cancel := context.WithTimeout(context.Background(), g.reqTO)
		defer cancel()
		if err := g.dispatchMetadataPreparation(ctx, req.Data); err != nil {
			return wireResp{Err: err.Error()}
		}
		return wireResp{OK: true}
	case wireNodeQuiesceKind:
		g.nodeControlMu.RLock()
		fn := g.nodeQuiesce
		g.nodeControlMu.RUnlock()
		if fn == nil {
			return wireResp{Err: "node quiesce handler unavailable"}
		}
		ctx, cancel := context.WithTimeout(context.Background(), g.reqTO)
		defer cancel()
		if err := fn(ctx); err != nil {
			return wireResp{Err: err.Error()}
		}
		return wireResp{OK: true}
	case wireShadowWriteKind, wireShadowReadKind:
		if req.Kind == wireShadowWriteKind && g.draining.Load() {
			return wireResp{Err: ErrDraining.Error()}
		}
		g.shadowMu.RLock()
		write, read := g.shadowWrite, g.shadowRead
		g.shadowMu.RUnlock()
		var data []byte
		var err error
		if req.Kind == wireShadowReadKind {
			if read == nil {
				return wireResp{Err: "shadow handler unavailable"}
			}
			data, err = read(append([]byte(nil), req.Data...))
		} else {
			if write == nil {
				return wireResp{Err: "shadow handler unavailable"}
			}
			data, err = write(NodeID(req.From), append([]byte(nil), req.Data...))
		}
		if err != nil {
			return wireResp{Err: err.Error()}
		}
		return wireResp{OK: true, Data: data}
	default:
		return wireResp{Err: "unknown"}
	}
}

func (g *TLSGroup) shardGroup(shard uint64) *ShardGroup {
	g.shardMu.RLock()
	s := g.shardGroups[shard]
	g.shardMu.RUnlock()
	return s
}

func (g *TLSGroup) registerShardGroup(s *ShardGroup) error {
	g.shardMu.Lock()
	defer g.shardMu.Unlock()
	if g.shardGroups == nil {
		g.shardGroups = make(map[uint64]*ShardGroup)
	}
	for _, shard := range s.ShardIDs() {
		if old := g.shardGroups[shard]; old != nil && old != s {
			return fmt.Errorf("cluster: shard %d 已属于另一分片组", shard)
		}
	}
	for _, shard := range s.ShardIDs() {
		g.shardGroups[shard] = s
	}
	return nil
}

func (g *TLSGroup) ensureShardRangeAvailable(base, count uint64) error {
	g.shardMu.RLock()
	defer g.shardMu.RUnlock()
	for shard := base; shard < base+count; shard++ {
		if g.shardGroups[shard] != nil {
			return fmt.Errorf("cluster: shard %d 已属于另一分片组", shard)
		}
	}
	return nil
}

func (g *TLSGroup) unregisterShardGroup(s *ShardGroup) {
	g.shardMu.Lock()
	for _, shard := range s.ShardIDs() {
		if g.shardGroups[shard] == s {
			delete(g.shardGroups, shard)
		}
	}
	if g.shards == s {
		g.shards = nil
	}
	g.shardMu.Unlock()
}

// forward 把一条命令转发给 leader。
func (g *TLSGroup) forward(to NodeID, data []byte) error {
	resp, ok := g.roundTrip(to, wireMsg{
		Kind: wirePropose, From: string(g.id), Data: data,
	})
	if !ok {
		return ErrNoQuorum
	}
	return errFromWire(resp)
}

// SetShadowHandlers 注册上层影子 RPC。载荷由 server/shadow 自己编码，
// cluster 只负责认证连接、路由以及读写不同的重试语义。
func (g *TLSGroup) SetShadowHandlers(write, read func([]byte) ([]byte, error)) {
	var withSource func(NodeID, []byte) ([]byte, error)
	if write != nil {
		withSource = func(_ NodeID, raw []byte) ([]byte, error) { return write(raw) }
	}
	g.SetShadowHandlersWithSource(withSource, read)
}

// 来源来自已通过 mTLS 校验的 wire From，不读取载荷内自报的来源字段。
func (g *TLSGroup) SetShadowHandlersWithSource(write func(NodeID, []byte) ([]byte, error), read func([]byte) ([]byte, error)) {
	g.shadowMu.Lock()
	g.shadowWrite, g.shadowRead = write, read
	g.shadowMu.Unlock()
}

func (g *TLSGroup) ForwardShadowWrite(to NodeID, data []byte) ([]byte, error) {
	// 影子数据面不能让一条发往旧 leader 的模糊写占住 MQTT 连接
	// 整整一个 applyTO（默认 10 秒）。它仍然绝不自动重试：只是在一个拨号
	// 预算后把“可能已提交、应答丢失”交回设备，下一条独立更新再解析
	// 新 leader。正常提案 p99 远低于该预算；共识内部的 applyTO 不受影响。
	timeout := g.dialTO
	if timeout <= 0 || timeout > g.reqTO {
		timeout = g.reqTO
	}
	resp, ok, sent := g.roundTripTrackedTimeout(to, wireMsg{
		Kind: wireShadowWriteKind, From: string(g.id), Data: data,
	}, timeout)
	if !ok {
		if !sent {
			return nil, ErrRequestUnsent
		}
		return nil, ErrNoQuorum
	}
	if err := errFromWire(resp); err != nil {
		return nil, err
	}
	return append([]byte(nil), resp.Data...), nil
}

func (g *TLSGroup) ForwardShadowRead(to NodeID, data []byte) ([]byte, error) {
	resp, ok := g.roundTrip(to, wireMsg{
		Kind: wireShadowReadKind, From: string(g.id), Data: data,
	})
	if !ok {
		return nil, ErrNoQuorum
	}
	if err := errFromWire(resp); err != nil {
		return nil, err
	}
	return append([]byte(nil), resp.Data...), nil
}

// forwardShard 把已经在应用层合并好的会话提案直接送到
// 分片 leader。它不重试：连接断开时无法区分「未送达」与
// 「已提交但应答丢失」，自动重发会破坏写入语义。
func (g *TLSGroup) forwardShard(to NodeID, shard uint64, data []byte) (uint64, error) {
	return g.forwardShardAt(to, g.addrOf(to), shard, data)
}

func (g *TLSGroup) forwardShardAt(to NodeID, addr string, shard uint64, data []byte) (uint64, error) {
	resp, ok, sent := g.roundTripAt(to, addr, wireMsg{
		Kind: wireShardPropose, From: string(g.id), Shard: shard, Data: data,
	}, g.reqTO)
	if !ok {
		// 拨号前失败能证明请求没有到过旧 leader。把它与“写出后应答
		// 丢失”的模糊失败分开，上层才可以在换届期间安全地改走本地
		// NodeHost；两者都压成 ErrNoQuorum 会制造 503 重试风暴。
		if !sent {
			return 0, ErrRequestUnsent
		}
		return 0, ErrNoQuorum
	}
	if err := errFromWire(resp); err != nil {
		return 0, err
	}
	return resp.Value, nil
}

func (g *TLSGroup) forwardOwnership(to NodeID, own wireOwnership) (wireResp, error) {
	resp, ok, sent := g.roundTripTracked(to, wireMsg{
		Kind: wireOwnershipKind, From: string(g.id), Ownership: &own,
	})
	if !ok {
		if !sent {
			return wireResp{}, ErrRequestUnsent
		}
		return wireResp{}, ErrNoQuorum
	}
	if err := errFromWire(resp); err != nil {
		return wireResp{}, err
	}
	return resp, nil
}

func (g *TLSGroup) forwardOwnershipClaimBatch(to NodeID, claims []wireOwnershipClaimItem) ([]wireOwnershipResult, error) {
	resp, err := g.forwardOwnership(to, wireOwnership{Op: wireOwnershipClaimBatch, Claims: claims})
	if err != nil {
		return nil, err
	}
	if len(resp.OwnershipResults) != len(claims) {
		return nil, errors.New("cluster: 所有权批量应答数量不符")
	}
	return resp.OwnershipResults, nil
}

func (g *TLSGroup) forwardOwnershipRelease(to NodeID, clientID string, e Epoch) error {
	_, err := g.forwardOwnership(to, wireOwnership{
		Op: wireOwnershipRelease, ClientID: clientID, Epoch: uint64(e),
	})
	return err
}

func (g *TLSGroup) forwardOwnershipLookup(to NodeID, clientID string) (NodeID, Epoch, bool, error) {
	resp, err := g.forwardOwnership(to, wireOwnership{Op: wireOwnershipLookup, ClientID: clientID})
	if err != nil {
		return "", ZeroEpoch, false, err
	}
	return NodeID(resp.Owner), Epoch(resp.Value), resp.Found, nil
}

func (g *TLSGroup) forwardOwnershipEviction(to NodeID, ev Eviction) error {
	// Claim 已成功，驱逐只是加速旧连接回收。不能为了这个尽力通知
	// 再等一次元数据共识，尤其旧节点恰好是刚退役的元数据 leader。
	addr := g.peers[to]
	if addr == "" {
		g.learnedMu.RLock()
		for knownAddr, id := range g.learned {
			if id == to {
				addr = knownAddr
				break
			}
		}
		g.learnedMu.RUnlock()
	}
	resp, ok, _ := g.roundTripAt(to, addr, wireMsg{Kind: wireOwnershipKind, From: string(g.id),
		Ownership: &wireOwnership{Op: wireOwnershipEvict, Eviction: &ev}}, g.reqTO)
	if !ok {
		return ErrNoQuorum
	}
	return errFromWire(resp)
}

// addrOf 查一个节点的地址。
//
// 先查 raft 的成员列表：新加入的节点不出现在别人的配置文件里，
// 它的地址是随成员变更复制过来的（CLU-090）。
func (g *TLSGroup) addrOf(id NodeID) string {
	return g.addrIn(g.members(), id)
}

func (g *TLSGroup) addrIn(members []Member, id NodeID) string {
	for _, m := range members {
		if m.ID == id {
			return m.Addr
		}
	}
	return g.peers[id]
}

// members 是当前成员列表。装配未完成时回退到配置里的初始成员——
// 那正是第一次拨号需要的那份地址表。
func (g *TLSGroup) members() []Member {
	return g.membersContext(context.Background())
}

// StopMemberReads 叫停在途与之后的成员读，由节点关闭时调用（CLU-322）。
//
// 只管读，不要扩大到提案：这时对端转来的离线消息可能还在入队，取消就是丢消息。
//
// 读成员表要多数派。失去多数派时每次都等满期限，而后台循环里到处都在读，
// 关闭就得把它们逐个等完。叫停之后回最近一次读到的列表，不回启动配置：后加入
// 的节点的配置里只有它自己，退回去会让关闭期间的帧（遗嘱）找不到对端地址。
func (g *TLSGroup) StopMemberReads() {
	if g.stopMembers != nil {
		g.stopMembers()
	}
}

func (g *TLSGroup) membersContext(ctx context.Context) []Member {
	if g.memberCtx != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(g.memberCtx, cancel)()
	}
	if grp := g.g(); grp != nil {
		if m := grp.Members(ctx); len(m) > 0 {
			for i := range m {
				if id := g.idOf(m[i].Addr); id != "" {
					m[i].ID = id
				}
			}
			last := slices.Clone(m)
			g.lastMembers.Store(&last)
			return m
		}
		if last := g.lastMembers.Load(); last != nil && g.memberCtx != nil && g.memberCtx.Err() != nil {
			return slices.Clone(*last)
		}
	}
	out := make([]Member, 0, len(g.peers))
	for id, addr := range g.peers {
		out = append(out, Member{ID: id, Addr: addr})
	}
	return out
}

// peerIDs 是除自己之外的成员。
func (g *TLSGroup) peerIDs() []NodeID {
	members := g.members()
	out := make([]NodeID, 0, len(members))
	for _, m := range members {
		if m.ID != g.id {
			out = append(out, m.ID)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// dialPeer 连一个节点并校验它的身份。
func (g *TLSGroup) dialPeer(addr string, expect NodeID) (net.Conn, error) {
	return g.dialPeerContext(context.Background(), addr, expect)
}

func (g *TLSGroup) dialPeerContext(ctx context.Context, addr string, expect NodeID) (net.Conn, error) {
	raw, err := (&net.Dialer{Timeout: g.dialTO}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	cfg := g.tlsCfg.Clone()
	var discovered NodeID
	// 节点之间按 CommonName 认身份，不按主机名：复制地址可能是 IP，
	// 也可能在 k8s 里随 Pod 重建而变，而节点 ID 不变（CLU-060、CLU-069）。
	//
	// 要真的不校验主机名，只能走 InsecureSkipVerify；而这个开关一开，
	// Go 既不建链也不填 verifiedChains，**链的校验就得自己做**。
	// 少做这一步的后果正是 CLU-068 要防的那件事：任何一张自签证书都能
	// 冒充一个节点，等于把元数据写入权发给任何人。所以下面先用 RootCAs
	// 建链，再比 CommonName，两道都过才算。
	//
	// 原先的写法是 `ServerName = "localhost"` 加一个只比 CommonName 的
	// 回调。那并没有关掉主机名校验——InsecureSkipVerify 是 false，Go 的
	// 默认校验照样按 ServerName 去比 SAN，于是**每张节点证书的 SAN 里都
	// 必须有 localhost**，而这件事没有写在任何需求里。compose 的
	// gen-certs.sh 恰好那么签，所以 `make cluster-test` 一直是绿的；
	// k8s 的复制证书只含 Pod 的 DNS 名，于是 requestVote 的 TLS 握手
	// 全部失败，三个节点一致地报「选举未完成或对端不可达」——而那条
	// 错误指向网络，不指向证书（CLU-102）。
	roots := cfg.RootCAs
	cfg.InsecureSkipVerify = true
	cfg.ServerName = ""
	cfg.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return errors.New("cluster: 没有对端证书")
		}
		certs := make([]*x509.Certificate, 0, len(rawCerts))
		for _, raw := range rawCerts {
			c, perr := x509.ParseCertificate(raw)
			if perr != nil {
				return fmt.Errorf("cluster: 对端证书解不开: %w", perr)
			}
			certs = append(certs, c)
		}
		inter := x509.NewCertPool()
		for _, c := range certs[1:] {
			inter.AddCert(c)
		}
		// roots 为 nil 时 Verify 会回落到系统根，而复制链是自签的——
		// 那等于把它拒掉，是安全的方向，但错误会含混。显式判掉。
		if roots == nil {
			return errors.New("cluster: 没有复制 CA，无法校验对端证书")
		}
		if _, verr := certs[0].Verify(x509.VerifyOptions{
			Roots:         roots,
			Intermediates: inter,
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}); verr != nil {
			return fmt.Errorf("cluster: 对端证书不是复制 CA 签的: %w", verr)
		}
		cn := certs[0].Subject.CommonName
		if expect == "" {
			// 还不知道这个地址属于谁：链已经验过，把它报的名字记下来。
			// 见 TLSGroup.learned 的说明。
			if cn == "" {
				return errors.New("cluster: 对端证书没有 CommonName")
			}
			discovered = NodeID(cn)
			return nil
		}
		if cn != string(expect) {
			return fmt.Errorf("cluster: 对端身份是 %q，期望 %q", cn, expect)
		}
		return nil
	}
	conn := tls.Client(raw, cfg)
	handshakeCtx, cancel := context.WithTimeout(ctx, g.dialTO)
	defer cancel()
	if err := conn.HandshakeContext(handshakeCtx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	// 只有完整握手成功后才缓存身份，不能把仅通过证书链验证当作建链成功。
	if discovered != "" {
		g.learnedMu.Lock()
		if g.learned == nil {
			g.learned = map[string]NodeID{}
		}
		g.learned[addr] = discovered
		g.learnedMu.Unlock()
	}
	return conn, nil
}

// dialRaftConn 是共识库传输层的拨号出口。
//
// 它只是 dialRaft 的一层薄包装，存在的意义是让传输层不认识 TLSGroup
// （见 raftDialer）。拨号本身那套——按 CommonName 认身份、自己建链、
// 写分流标记——只有一份：CLU-102 那一轮的教训正是"三处证书装置各自演进"。
func (g *TLSGroup) dialRaftConn(target string) (net.Conn, error) {
	return g.dialRaft(target)
}

// DragonTransportFactory 返回接在本监听上的 dragonboat 传输层工厂。
//
// 调用它即把本组的 markRaft 分流改接到 dragonboat（见 intake）：工厂被
// dragonboat 在 NewNodeHost 内部调用，建好的传输层经 bound 回传并登记
// 在这里——否则入站连接没有去处，而症状是"选不出 leader"。
func (g *TLSGroup) DragonTransportFactory() dbconfig.TransportFactory {
	return &dragonTransportFactory{
		dial:  g.dialRaftConn,
		bound: func(t *dragonTransport) { g.dragon.Store(t) },
	}
}

// dialRaft 是 raft 传输用的拨号：连上之后写一个 'R'。
func (g *TLSGroup) dialRaft(addr string) (net.Conn, error) {
	// 对端身份按地址反查节点 ID：raft 只告诉我们地址。
	// expect 为空表示还不知道这个地址属于谁——新加入的节点要回话给
	// leader 时就是这种。那时按"链校验通过就认下它报的名字"处理，
	// 而不是直接失败：直接失败的后果是它永远入不了组，而错误说的是
	// "地址不属于任何已知成员"，看起来像配置写漏了。
	expect := g.idOf(addr)
	conn, err := g.dialPeer(addr, expect)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write([]byte{markRaft}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

// idOf 按地址反查节点 ID。
func (g *TLSGroup) idOf(addr string) NodeID {
	// Raft 拨号不能先等待 Raft 读屏障，否则首次加入与失去多数派时互相等待。
	// 完整 TLS 握手发现的新身份优先于不可变的启动地址簿；地址可能被新成员复用。
	g.learnedMu.RLock()
	id := g.learned[addr]
	g.learnedMu.RUnlock()
	if id != "" {
		return id
	}
	for id, a := range g.peers {
		if a == addr {
			return id
		}
	}
	return ""
}

// roundTrip 发一次本项目协议的请求并等应答，连接取自池（CLU-038）。
//
// 失败处理分两类，分界是这条请求**重发一次安不安全**：
//
//   - mesh 帧、扇出查询与会话读取可以重发。消息面本就是至少一次语义
//     （CLU-077 那条「收到的帧不再转发」正是按这个前提写的），后两者是
//     只读的。于是复用的连接坏掉时，换一条新连接再试一次——对端在空闲期
//     关掉连接是正常事件，不该让一次安全读取因此失败。
//   - wirePropose、wireShardPropose 与 wireOwnershipKind **不重试**。一次失败的
//     exchange 有两种可能：请求没到，
//     或者到了、应用了，而应答丢在路上。自动重发第二种就是把一条命令
//     应用两遍，而命令不带 ID，幂等窗口认不出它们是同一件事。这里返回
//     失败，上层照旧得到 ErrNoQuorum → 503 → 由调用方决定重试，与接池
//     之前的行为完全一样。
//
// 第二条是「复用一条已被对端关掉的连接」这件事必须罕见的理由，而那由
// peerIdleTimeout 明显小于 peerServerIdleTimeout 来保证。
func (g *TLSGroup) roundTrip(to NodeID, req wireMsg) (wireResp, bool) {
	resp, ok, _ := g.roundTripTracked(to, req)
	return resp, ok
}

// roundTripTracked 比 roundTrip 多回报请求是否可能已经写入连接。
// sent=false 只允许出现在没有目标地址或拨号失败时；Encode 一旦被调用，
// 即使它返回错误也可能已经写出部分帧，必须保守地视为已发送。
func (g *TLSGroup) roundTripTracked(to NodeID, req wireMsg) (wireResp, bool, bool) {
	return g.roundTripTrackedTimeout(to, req, g.reqTO)
}

func (g *TLSGroup) roundTripTrackedTimeout(to NodeID, req wireMsg,
	timeout time.Duration,
) (wireResp, bool, bool) {
	addr := g.addrOf(to)
	return g.roundTripAt(to, addr, req, timeout)
}

func (g *TLSGroup) roundTripAt(to NodeID, addr string, req wireMsg, timeout time.Duration) (wireResp, bool, bool) {
	if addr == "" {
		return wireResp{}, false, false
	}
	if pc := g.pool.take(to, addr); pc != nil {
		resp, err := pc.exchange(&req, timeout)
		if err == nil {
			g.pool.put(to, pc)
			return resp, true, true
		}
		pc.close()
		// 同一对端的一条长连接失效，通常意味着对端 drain、重启或
		// 地址后的进程已经更换。池中其余空闲连接属于同一代，继续
		// 逐条试用会让每条独立写都先遭遇一次模糊失败；一次最多256条，
		// 实测RF=3故障切换因此形成约10秒黑洞。当前请求仍不重试，
		// 这里只淘汰尚未承载请求的空闲连接，不改变写入语义。
		g.pool.drop(to)
		if !retryableKind(req.Kind) {
			return wireResp{}, false, true
		}
	}
	pc, err := g.dialOwn(to, addr)
	if err != nil {
		return wireResp{}, false, false
	}
	resp, err := pc.exchange(&req, timeout)
	if err != nil {
		pc.close()
		return wireResp{}, false, true
	}
	g.pool.put(to, pc)
	return resp, true, true
}

// retryableKind 报告这类请求能不能在新连接上重发一次。见 roundTrip。
func retryableKind(kind uint8) bool {
	return kind == wireMesh || kind == wireQueryKind || kind == wireSessionReadKind ||
		kind == wireShardStatusKind || kind == wireShardBarrierKind || kind == wireShadowReadKind
}

func (g *TLSGroup) forwardShardStatus(to NodeID, shard uint64) (uint64, bool, error) {
	return g.forwardShardStatusAt(context.Background(), to, g.addrOf(to), shard)
}

// forwardShardStatusAt 用调用方已经查到的地址探测，ctx 取消时立即放弃。
func (g *TLSGroup) forwardShardStatusAt(ctx context.Context, to NodeID, addr string, shard uint64) (uint64, bool, error) {
	// leader 状态是冷路径幂等查询，不应使用为共识提案预留的
	// applyTO+dialTO 长超时。故障后首个放置副本通常恰好是旧 leader，
	// 若让它的半开连接占满 10 秒，后面已健康的副本根本没机会回答。
	// 也刻意不用写 RPC 那个连接池：正常写可能还在那条连接上等模糊结果，
	// leader 发现若再依赖它就形成循环等待。它走控制连接池，因为没有副本的
	// 节点每个就绪周期都要探测，每次新握手会成为常驻开销（CLU-324）。
	if addr == "" {
		return 0, false, ErrNoQuorum
	}
	resp, err := g.controlExchange(ctx, to, addr, &wireMsg{
		Kind: wireShardStatusKind, From: string(g.id), Shard: shard,
	}, g.dialTO)
	if err != nil {
		return 0, false, ErrNoQuorum
	}
	if err := errFromWire(resp); err != nil {
		return 0, false, err
	}
	return resp.Value, resp.Found, nil
}

func (g *TLSGroup) forwardShardBarrier(to NodeID, shard uint64, timeout time.Duration) error {
	// roundTrip 使用组级 reqTO；timeout 目前只决定调用方允许的语义上限，
	// 服务端仍受同一个有界请求超时保护。
	_ = timeout
	resp, ok := g.roundTrip(to, wireMsg{Kind: wireShardBarrierKind, From: string(g.id), Shard: shard})
	if !ok {
		return ErrNoQuorum
	}
	return errFromWire(resp)
}

func (g *TLSGroup) forwardSessionReadBatch(to NodeID, shard uint64,
	clientIDs []string,
) ([]sessionReadResult, error) {
	resp, ok := g.roundTrip(to, wireMsg{
		Kind: wireSessionReadKind, From: string(g.id),
		SessionRead: &wireSessionRead{Shard: shard, ClientIDs: clientIDs},
	})
	if !ok {
		return nil, fmt.Errorf("cluster: 无法从 %s 批量读取会话", to)
	}
	if err := errFromWire(resp); err != nil {
		return nil, err
	}
	if len(resp.SessionReadResults) != len(clientIDs) {
		return nil, errors.New("cluster: 会话批量读取应答数量不符")
	}
	out := make([]sessionReadResult, len(resp.SessionReadResults))
	for i := range resp.SessionReadResults {
		item := resp.SessionReadResults[i]
		out[i] = sessionReadResult{
			data: append([]byte(nil), item.Data...), found: item.Found,
		}
		if item.Err != "" {
			out[i].err = errFromWire(wireResp{Err: item.Err})
		}
	}
	return out, nil
}

// dialOwn 拨一条本项目协议的连接。
//
// 编解码器在这里建好并跟着连接走，不跟着请求走——理由见 peerpool.go 开头
// 那段的第二条（gob 的类型定义一条流只发一次）。
func (g *TLSGroup) dialOwn(to NodeID, addr string) (*peerConn, error) {
	return g.dialOwnContext(context.Background(), to, addr)
}

func (g *TLSGroup) dialOwnContext(ctx context.Context, to NodeID, addr string) (*peerConn, error) {
	conn, err := g.dialPeerContext(ctx, addr, to)
	if err != nil {
		return nil, err
	}
	// 从握手到分流标记写出都属于建链；短探测期限不能在这里失效。
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if _, err := conn.Write([]byte{markOwn}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &peerConn{
		c: conn, enc: gob.NewEncoder(conn), dec: gob.NewDecoder(conn), addr: addr,
	}, nil
}

func errFromWire(resp wireResp) error {
	switch resp.Err {
	case "":
		if resp.OK {
			return nil
		}
		return ErrNoQuorum
	case ErrNotLeader.Error():
		return ErrNotLeader
	case ErrNoQuorum.Error():
		return ErrNoQuorum
	case ErrRequestUnsent.Error():
		return ErrRequestUnsent
	case ErrDraining.Error():
		return ErrDraining
	case ErrStaleEpoch.Error():
		return ErrStaleEpoch
	case ErrClosed.Error():
		return ErrClosed
	case ErrNotMember.Error():
		return ErrNotMember
	case ErrHandoffPending.Error():
		return ErrHandoffPending
	default:
		return errors.New(resp.Err)
	}
}
