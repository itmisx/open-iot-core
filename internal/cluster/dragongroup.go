package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/lni/dragonboat/v4"
	dbconfig "github.com/lni/dragonboat/v4/config"
	"github.com/lni/dragonboat/v4/raftio"
	sm "github.com/lni/dragonboat/v4/statemachine"
)

// metaShardID 是元数据复制组的分片号。
//
// 固定为 1：当前只有一个组（分区组是后面那一步，CLU-006）。写成常量而
// 不是配置项——它是协议标识不是旋钮，配错了的表现是"节点之间看不见
// 对方的日志"，而那在日志里像网络问题。
const metaShardID uint64 = 1

// barrierQuery 是 Barrier 用的只读查询标记，见 metaMachine.Lookup。
type barrierQuery struct{}

// DragonOptions 是 dragonGroup 的构造参数。
//
// 字段与 RaftOptions 刻意保持对应，使换库在装配层只是换一个构造函数。
type DragonOptions struct {
	ID  NodeID
	Dir string
	// Replicas 是节点 ID 到副本号的映射（cluster.replication.replicas）。
	// 须含本节点自己，且与 Peers 的键集合相同——校验在配置层做。
	Replicas map[NodeID]uint64
	Peers    map[NodeID]string

	// Apply 由状态机调用，index 是 raft 日志序号。
	Apply func(index uint64, data []byte) error
	// ApplyBatch 整批应用一次 Dragonboat Update；非空时取代 Apply。
	ApplyBatch func(entries []ShardEntry) error
	// AppliedIndex 回报已持久化到哪一条（CLU-109）。
	AppliedIndex func() uint64
	SnapshotTo   func(w io.Writer) error
	RestoreFrom  func(r io.Reader) error

	// Transport 是接在本项目 TLS 监听上的传输层工厂。
	Transport dbconfig.TransportFactory

	Bootstrap    bool
	NonVoting    bool
	RTT          time.Duration
	ElectionRTT  uint64
	HeartbeatRTT uint64
	ApplyTimeout time.Duration

	// RestartShard 重启本节点上某个数据分片的副本；分片归 ShardGroup 管，
	// 而心跳是否停住只有这一层看得见（CLU-330）。
	RestartShard func(ctx context.Context, shard, replica uint64) error
}

// RTT 的默认值与按它折算出来的两个时长。
//
// 这三个数一起定住了故障检测的行为：选举超时 1 秒、心跳 100 毫秒。
// RTT 变了之后由 ticksFor 保持这两个时长不变（见 newDragonGroup）。
const (
	defaultRTT               = 100 * time.Millisecond
	defaultElectionTimeout   = time.Second
	defaultHeartbeatInterval = 100 * time.Millisecond
)

// electionHeartbeatRatio 是选举超时至少要是心跳间隔的多少倍。
//
// 10 是 dragonboat 自己的建议值，也是默认配置的实际比例（10 : 1）。
// 它是下限而不是等号：RTT 大到一个 tick 就超过心跳间隔时，两者都会被
// 钳到 1 个刻度，于是"一次心跳晚到就触发选举"——那比慢一点严重得多。
const electionHeartbeatRatio = 10

// ticksFor 把一个时长折算成 tick 数，至少 1。
//
// 钳到 1 的那一支是必须的：0 在库那边表示"取默认值"，而这里的 0 意思
// 恰好相反（时长比一个 tick 还短）。
func ticksFor(d, rtt time.Duration) uint64 {
	n := uint64(d / rtt)
	if n == 0 {
		return 1
	}
	return n
}

// raftTicks 按 RTT 折算出心跳与选举的刻度数。
//
// 两者一起算，因为它们之间有约束（见 electionHeartbeatRatio）。默认
// RTT 下结果恰好是历史上的 1 与 10——既有部署的行为一个字节都不变，
// 由 TestTicksForKeepsTimeoutsConstant 钉住。
func raftTicks(rtt time.Duration) (heartbeat, election uint64) {
	heartbeat = ticksFor(defaultHeartbeatInterval, rtt)
	election = ticksFor(defaultElectionTimeout, rtt)
	if min := heartbeat * electionHeartbeatRatio; election < min {
		election = min
	}
	return heartbeat, election
}

func isolatedApplyEngineConfig() dbconfig.EngineConfig {
	engine := dbconfig.GetDefaultEngineConfig()
	engine.ApplyShards = shardSessionBase + 64
	return engine
}

// dragonGroup 是建在 dragonboat 上的元数据复制组。
//
// 方法面与 RaftGroup 一一对应（Propose/IsLeader/LeaderID/AppliedIndex/
// Barrier/Members/AddMember/RemoveMember/Snapshot/Close），所以上层
// （TLSGroup 与装配层）不感知换了哪一个实现——这正是 LANG-015 要的
// "可模块级替换"。
type dragonGroup struct {
	nh          *dragonboat.NodeHost
	self        NodeID
	replica     uint64
	applyTO     time.Duration
	identityDir string

	// byID 与 byReplica 是两个方向的身份映射。
	//
	// 共识层按 uint64 认成员，本项目按字符串节点 ID（并与证书
	// CommonName 绑死，CLU-069）。两张表都留着，是因为两个方向都要用：
	// 加成员时要把 ID 换成号，报 leader 时要把号换回 ID。
	mu        sync.RWMutex
	byID      map[NodeID]uint64
	byReplica map[uint64]NodeID

	appliedIndex func() uint64

	startMeta    func() error
	restartShard func(context.Context, uint64, uint64) error
	stopWatch    context.CancelFunc
	watchWG      sync.WaitGroup
}

// capturingFactory 留下库在 NewNodeHost 内部建好的传输层。
type capturingFactory struct {
	dbconfig.TransportFactory
	built *dragonTransport
}

func (f *capturingFactory) Create(nhc dbconfig.NodeHostConfig, msgs raftio.MessageHandler, chunks raftio.ChunkHandler) raftio.ITransport {
	tr := f.TransportFactory.Create(nhc, msgs, chunks)
	f.built, _ = tr.(*dragonTransport)
	return tr
}

// newDragonGroup 建起复制组。
func newDragonGroup(opt DragonOptions) (*dragonGroup, error) {
	if opt.Bootstrap && opt.NonVoting {
		return nil, errors.New("cluster: 非投票元数据副本不能 bootstrap")
	}
	replica, ok := opt.Replicas[opt.ID]
	if !ok || replica == 0 {
		return nil, fmt.Errorf("cluster: 副本号映射里没有本节点 %q", opt.ID)
	}
	g := &dragonGroup{
		self: opt.ID, replica: replica, identityDir: opt.Dir,
		applyTO:      opt.ApplyTimeout,
		byID:         make(map[NodeID]uint64, len(opt.Replicas)),
		byReplica:    make(map[uint64]NodeID, len(opt.Replicas)),
		appliedIndex: opt.AppliedIndex,
		restartShard: opt.RestartShard,
	}
	if g.applyTO <= 0 {
		g.applyTO = 10 * time.Second
	}
	for id, n := range opt.Replicas {
		g.byID[id] = n
		g.byReplica[n] = id
	}

	if err := g.restoreMemberIdentities(); err != nil {
		return nil, err
	}

	// RTT 是库的 tick 间隔，心跳与选举超时都按它的倍数计。
	//
	// 默认 100 毫秒是个保守值（选举超时 1 秒）。同机房里它偏粗：
	// 一次心跳最快也要 100 毫秒，而真实 RTT 是百微秒级。调小它的代价
	// 是 tick 的 CPU 开销，收益要实测——判据是
	// tests/bench/connect-stage-ab.sh 的 session_write 那一段
	// （CLU-132）。
	rtt := opt.RTT
	if rtt <= 0 {
		rtt = defaultRTT
	}
	nhc := dbconfig.NodeHostConfig{
		NodeHostDir:    opt.Dir,
		RTTMillisecond: uint64(rtt / time.Millisecond),
		// 地址即本节点的复制地址。它必须跨重启稳定：dragonboat 把它记进
		// 数据目录，换了地址再打开会直接报"不是这个目录的主人"。
		RaftAddress: opt.Peers[opt.ID],
	}
	transport := &capturingFactory{TransportFactory: opt.Transport}
	nhc.Expert.TransportFactory = transport
	// 默认按 shardID % 16 分配应用线程，使影子2与会话18共用线程。
	// learner重放会独占整批应用，阻塞另一条日志的在线检查点。配置允许
	// 最多64个会话分片（16..79），因此用有界80个槽覆盖全部正式分片。
	// 只改运行时ApplyShards；ExecShards参与持久化日志分区，必须保留。
	nhc.Expert.Engine = isolatedApplyEngineConfig()

	nh, err := dragonboat.NewNodeHost(nhc)
	if err != nil {
		return nil, fmt.Errorf("cluster: 建 NodeHost 失败: %w", err)
	}
	g.nh = nh
	if err := ensureMetadataRole(opt.Dir, opt.NonVoting, nh.HasNodeInfo(metaShardID, replica)); err != nil {
		nh.Close()
		return nil, err
	}

	machine := &metaMachine{
		// 元数据组不用返回值：提案方从本地视图读 revision。
		apply: func(index uint64, data []byte) (uint64, error) {
			return 0, opt.Apply(index, data)
		},
		applyBatch:   opt.ApplyBatch,
		appliedIndex: opt.AppliedIndex,
		snapshotTo:   opt.SnapshotTo,
		restoreFrom:  opt.RestoreFrom,
	}
	cfg := dbconfig.Config{
		ReplicaID: replica, ShardID: metaShardID,
		ElectionRTT: opt.ElectionRTT, HeartbeatRTT: opt.HeartbeatRTT,
		CheckQuorum: true,
		// 收不到消息却发得出去的节点会反复竞选：每次都抬高任期、骗走一张选票，
		// 健康的多数派因此迟迟选不出 leader（CLU-333）。先问一轮就竞选不起来。
		PreVote:             true,
		IsNonVoting:         opt.NonVoting,
		OrderedConfigChange: true,
	}
	// 心跳与选举的刻度数跟着 RTT 缩放，使**实际时长不随 RTT 变**。
	//
	// 这一步不能省：两者的单位是 tick，所以把 RTT 从 100 毫秒调到 5
	// 毫秒、而刻度数留在 10 与 1 时，选举超时从 1 秒变成 50 毫秒、心跳
	// 从 100 毫秒变成 5 毫秒。后果不是"更快",而是**节点一忙就开始换
	// leader**——50 毫秒内收不到心跳在一台正在压测的机器上太常见了，
	// 而每次换届都要重放未提交的日志。调小 RTT 的目的是让提案的调度
	// 粒度变细，不是让故障检测变激进，所以这里按时长折算刻度数。
	if cfg.ElectionRTT == 0 || cfg.HeartbeatRTT == 0 {
		hb, el := raftTicks(rtt)
		if cfg.HeartbeatRTT == 0 {
			cfg.HeartbeatRTT = hb
		}
		if cfg.ElectionRTT == 0 {
			cfg.ElectionRTT = el
		}
	}

	// bootstrap 给初始成员，join 给空表加 join=true。
	//
	// 两者不能混：带着初始成员去 join，这个节点会以为自己本来就在组里，
	// 于是不等别人同意就开始竞选——而它的日志是空的。
	initial := map[uint64]dragonboat.Target{}
	if opt.Bootstrap {
		for id, addr := range opt.Peers {
			n, ok := g.byID[id]
			if !ok {
				nh.Close()
				return nil, fmt.Errorf("cluster: 成员 %q 没有副本号", id)
			}
			initial[n] = addr
		}
	}
	create := func(uint64, uint64) sm.IOnDiskStateMachine { return machine }
	g.startMeta = func() error { return nh.StartOnDiskReplica(initial, !opt.Bootstrap, create, cfg) }
	if err := g.startMeta(); err != nil {
		nh.Close()
		return nil, fmt.Errorf("cluster: 启动复制组失败: %w", err)
	}
	if transport.built != nil {
		ctx, cancel := context.WithCancel(context.Background())
		g.stopWatch = cancel
		every := electionHeartbeatRatio * max(defaultHeartbeatInterval, rtt)
		g.watchWG.Add(1)
		go func() {
			defer g.watchWG.Done()
			g.watchLearners(ctx, every, transport.built)
		}()
	}
	return g, nil
}

func (g *dragonGroup) ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), g.applyTO)
}

// Propose 提一条命令并等它被提交与应用。
func (g *dragonGroup) Propose(data []byte) error {
	ctx, cancel := g.ctx()
	defer cancel()
	_, err := g.nh.SyncPropose(ctx, g.nh.GetNoOPSession(metaShardID), data)
	if err != nil {
		if errors.Is(err, dragonboat.ErrShardNotReady) ||
			errors.Is(err, dragonboat.ErrTimeout) {
			// 没有 leader 或还没追平时按"不是 leader"回报：上层据此
			// 转发或回 503，与换库之前的行为一致。
			return ErrNotLeader
		}
		return err
	}
	return nil
}

// IsLeader 报告本节点是不是 leader。
func (g *dragonGroup) IsLeader() bool {
	leader, _, valid, err := g.nh.GetLeaderID(metaShardID)
	return err == nil && valid && leader == g.replica
}

// LeaderID 返回当前 leader 的节点 ID，未知时为空。
func (g *dragonGroup) LeaderID() NodeID {
	leader, _, valid, err := g.nh.GetLeaderID(metaShardID)
	if err != nil || !valid {
		return ""
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.byReplica[leader]
}

// AppliedIndex 返回本节点已应用到的日志序号。
//
// 取自状态机而不是库：这个数字要与视图 revision 一致（CLU-059 比的就是
// 它），而库那边的 applied 是它自己的记账。
func (g *dragonGroup) AppliedIndex() uint64 {
	if g.appliedIndex == nil {
		return 0
	}
	return g.appliedIndex()
}

// Barrier 等本节点追平到当前已提交的位置。
//
// 走一次 linearizable read（read index），而不是提一条空日志：后者会
// 把屏障本身写进日志，于是"确认追平"这件事自己撑大了日志。
func (g *dragonGroup) Barrier(timeout time.Duration) error {
	if timeout <= 0 {
		timeout = g.applyTO
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return syncBarrier(ctx, g.nh, metaShardID)
}

// Members 返回当前成员列表。
func (g *dragonGroup) Members(ctx context.Context) []Member {
	members, _ := g.readMembers(ctx, false)
	return members
}

func (g *dragonGroup) readMembers(ctx context.Context, strictIdentity bool) ([]Member, error) {
	ctx, cancel := context.WithTimeout(ctx, g.applyTO)
	defer cancel()
	ms, err := syncMembership(ctx, g.nh, metaShardID)
	if err != nil {
		return nil, err
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]Member, 0, len(ms.Nodes)+len(ms.NonVotings))
	appendMembers := func(nodes map[uint64]string, nonVoting bool) {
		for replica, addr := range nodes {
			id := g.byReplica[replica]
			if id == "" && !strictIdentity {
				// 映射里没有这个副本号：它是本节点启动之后加进来的成员。
				// 用号当名字而不是丢掉——丢掉会让成员数对不上，而那正是
				// 多数派算术的依据。
				id = NodeID(fmt.Sprintf("replica-%d", replica))
			}
			out = append(out, Member{ID: id, Addr: addr, NonVoting: nonVoting, replicaID: replica, membershipVersion: ms.ConfigChangeID})
		}
	}
	appendMembers(ms.Nodes, false)
	appendMembers(ms.NonVotings, true)
	return out, nil
}

// AddMember 把一个节点加进成员列表（CLU-090）。只有 leader 能做。
func (g *dragonGroup) AddMember(id NodeID, addr string, replicaID uint64) error {
	return g.addMember(id, addr, replicaID, false, 0, nil)
}

func (g *dragonGroup) AddNonVotingMember(id NodeID, addr string, replicaID uint64) error {
	return g.addMember(id, addr, replicaID, true, 0, nil)
}

func (g *dragonGroup) addMember(id NodeID, addr string, replicaID uint64, nonVoting bool, voterLimit uint64, authorize func() (uint64, error)) error {
	if !g.IsLeader() {
		return ErrNotLeader
	}
	replica := replicaID
	if replica == 0 {
		// 没给就查本节点的配置：初始成员都在那里。
		g.mu.RLock()
		replica = g.byID[id]
		g.mu.RUnlock()
	}
	if replica == 0 {
		return fmt.Errorf("cluster: 节点 %q 没有副本号，加入时必须给出 replicaId", id)
	}
	for _, m := range g.Members(context.Background()) {
		if m.ID == id {
			return ErrAlreadyMember
		}
	}
	ctx, cancel := g.ctx()
	defer cancel()
	// 计数与变更绑定同一个成员版本；并发请求不能各自看到剩余名额后都加入。
	ms, err := syncMembership(ctx, g.nh, metaShardID)
	if err != nil {
		return err
	}
	// 策略读取排在成员版本之后；若期间发生删除，旧版本加入将被 Raft 拒绝。
	if authorize != nil {
		voterLimit, err = authorize()
		if err != nil {
			return err
		}
	}
	if !nonVoting && voterLimit != 0 && uint64(len(ms.Nodes)) >= voterLimit {
		return fmt.Errorf("cluster: 已达到元数据投票成员上限 %d，请使用非投票角色", voterLimit)
	}
	if nonVoting {
		err = g.nh.SyncRequestAddNonVoting(ctx, metaShardID, replica, addr, ms.ConfigChangeID)
	} else {
		err = g.nh.SyncRequestAddReplica(ctx, metaShardID, replica, addr, ms.ConfigChangeID)
	}
	if err != nil {
		return err
	}
	// 记住新成员的号：之后报 leader、列成员都要用它反查节点 ID。
	return g.rememberMemberIdentity(replica, id)
}

// RemoveMember 把一个节点移出成员列表。只有 leader 能做。
func (g *dragonGroup) RemoveMember(id NodeID) error {
	if !g.IsLeader() {
		return ErrNotLeader
	}
	g.mu.RLock()
	replica, ok := g.byID[id]
	g.mu.RUnlock()
	if !ok {
		return fmt.Errorf("cluster: 节点 %q 没有副本号，无法移出", id)
	}
	ctx, cancel := g.ctx()
	defer cancel()
	ms, err := syncMembership(ctx, g.nh, metaShardID)
	if err != nil {
		return err
	}
	if _, voting := ms.Nodes[replica]; voting && len(ms.Nodes) == 1 {
		return ErrLastMember
	}
	return g.nh.SyncRequestDeleteReplica(ctx, metaShardID, replica, ms.ConfigChangeID)
}

// Snapshot 主动做一次快照。
func (g *dragonGroup) Snapshot() error {
	ctx, cancel := g.ctx()
	defer cancel()
	_, err := g.nh.SyncRequestSnapshot(ctx, metaShardID, dragonboat.SnapshotOption{})
	if err != nil && errors.Is(err, dragonboat.ErrRejected) {
		// 两次快照之间没有新日志时库会拒绝。那不是错误：调用方要的是
		// "现在有一份快照"，而它已经有了。
		return nil
	}
	return err
}

// Close 停掉复制组。
func (g *dragonGroup) Close() error {
	// 先停守护再关 NodeHost：反过来它可能正要启动一个副本。
	if g.stopWatch != nil {
		g.stopWatch()
		g.watchWG.Wait()
	}
	g.nh.Close()
	return nil
}

// 删除以本次权威读取里的副本号和成员版本为条件，不依赖接纳者的内存名字表。
func (g *dragonGroup) removeKnownMember(ctx context.Context, member Member) error {
	if !g.IsLeader() {
		return ErrNotLeader
	}
	ms, err := syncMembership(ctx, g.nh, metaShardID)
	if err != nil {
		return err
	}
	address, voting := ms.Nodes[member.replicaID]
	if !voting {
		address = ms.NonVotings[member.replicaID]
	}
	if member.replicaID == 0 || address == "" || address != member.Addr || ms.ConfigChangeID != member.membershipVersion {
		return errors.New("cluster: 成员删除依据已过期，须重新读取")
	}
	if voting && len(ms.Nodes) == 1 {
		return ErrLastMember
	}
	return g.nh.SyncRequestDeleteReplica(ctx, metaShardID, member.replicaID, member.membershipVersion)
}

func (g *dragonGroup) rememberMemberIdentity(replica uint64, id NodeID) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if old := g.byReplica[replica]; old != "" && old != id {
		return errors.New("cluster: 副本身份与已知映射冲突")
	}
	if old := g.byID[id]; old != 0 && old != replica {
		return errors.New("cluster: 节点身份对应多个副本号")
	}
	if replica == 0 || id == "" {
		return errors.New("cluster: invalid metadata identity")
	}
	if g.byReplica[replica] == id && g.byID[id] == replica {
		return nil
	}
	if err := g.persistMemberIdentity(replica, id); err != nil {
		return err
	}
	if g.byReplica == nil {
		g.byReplica = map[uint64]NodeID{}
	}
	if g.byID == nil {
		g.byID = map[NodeID]uint64{}
	}
	g.byReplica[replica], g.byID[id] = id, replica
	return nil
}
