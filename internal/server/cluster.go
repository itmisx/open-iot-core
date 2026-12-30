package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/itmisx/open-iot-core/internal/authz"
	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/node"
	"github.com/itmisx/open-iot-core/internal/store"
)

// metaStore 是 server 用到的元数据层。
//
// 比 meta.Store 多一个 MarkConfirmed：视图陈旧度是节点自己的事
// （CLU-023 的 fail-closed 判定读它），而「什么时候算追平」在单机与
// 集群下由不同的人决定。
type metaStore interface {
	meta.Store
	MarkConfirmed(nowUnixMs int64)
	// Hydrate 用冷层的内容重建热视图，不写日志（CLU-098）。
	// 启动时由 hydrateHotAtBoot 调用，见那里的说明（P2）。
	Hydrate(rev meta.Revision, emit func(apply func(meta.Command) error) error) error
}

// defaultPumpInterval 是追平已提交日志的默认间隔。
//
// 200 毫秒是个折中：跟随者上的吊销要在 max_view_staleness 之内生效
// （CLU-049 要求全集群在那个窗口内断开在用连接），而每次追平都是一次
// 本地读，没有网络开销。
const defaultPumpInterval = 200 * time.Millisecond

// buildMetaStore 按节点模式装出元数据层。
func (s *Server) buildMetaStore(kv *store.SwapKV, env authz.Env) (metaStore, error) {
	// 读回上次落盘的 applied index（P1）。
	//
	// **只在集群模式下做。** 单机的 revision 来自 SingleReplica 的日志
	// 序号，而那个日志每次重启都从 0 起；把盘上的 revision 喂给它，
	// 新命令会拿到比视图当前值更小的序号——视图 revision 倒退，而
	// 就绪度与变更通知都按它判断。单机本来也没有"跳过已应用日志"这件事
	// 要做，它的热视图由 registry.Restore 经写入路径重建。
	//
	// 读不到当 0：首次启动、以及从本条改动之前的数据目录升上来的节点
	// 都是这种。那时日志会被整条重放，与改动之前的行为相同。
	var initialRev meta.Revision
	clustered := s.cfg.Node.Mode != config.ModeStandalone
	if clustered {
		if raw, err := kv.Get(store.MetaRevisionKey()); err == nil {
			initialRev = meta.DecodeRevision(raw)
		}
	}
	s.initialRev = initialRev
	revKey := []byte(nil)
	if clustered {
		revKey = store.MetaRevisionKey()
	}
	local := meta.NewLocalStore(meta.LocalOptions{
		Now:  s.now,
		Cold: kv,
		ApplyRecords: func(records []meta.RecordOp) error {
			ops := make([]store.Op, len(records))
			for i, record := range records {
				kind := store.OpSet
				if record.Delete {
					kind = store.OpDelete
				}
				ops[i] = store.Op{Kind: kind, Key: record.Key, Value: record.Value}
			}
			return kv.Batch(ops, true)
		},
		InTransaction: func(fn func(meta.Transaction) error) error {
			return kv.InTx(true, func(tx store.Tx) error { return fn(tx) })
		},
		RevisionKey:     revKey,
		InitialRevision: initialRev,
		Compile: func(name string, doc []byte) (any, error) {
			return authz.CompileJSON(name, doc, env)
		},
		// 影子命令的 apply：单机下不会有带影子载荷的命令（影子直接写
		// 本地存储），集群下每个节点都要执行它。
		ApplyShadow:   s.applyShadowCommand,
		ApplyShadowTx: s.applyShadowCommandTx,
	})
	if s.cfg.Node.Mode == config.ModeStandalone {
		return local, nil
	}

	rep := &s.cfg.Cluster.Replication
	tlsCfg, err := loadReplicationTLS(rep)
	if err != nil {
		_ = local.Close()
		return nil, err
	}
	peers := make(map[cluster.NodeID]string, len(rep.Peers))
	for id, addr := range rep.Peers {
		peers[cluster.NodeID(id)] = addr
	}
	// 日志与冷层分开放：复制日志是复制层的东西，混进 meta/ 会让
	// 「备份冷层」和「备份日志」变成同一次操作，而它们的恢复语义不同。
	dir, err := s.dd.EnsureDir(node.DirRaft)
	if err != nil {
		_ = local.Close()
		return nil, err
	}
	// 复制日志由共识库自己管（它的 LogDB 落在 dir 下）。本项目不再实现
	// LogStore——dragonboat 的 LogDB 接口是批量多组的，用单写者 B 树去
	// 实现它等于把多组批量提交的收益原地交回去（LANG-023 修订）。

	// 复制组与注册表互相需要对方，顺序由这个后置绑定解开：
	//
	//   状态机的"装快照"要调 registry.HydrateHot 扫冷层重建热视图，
	//   而 registry 要先有元数据层才能建。raft 在 NewRaft 里就会把
	//   最新的快照装进状态机，那时注册表还不存在。
	//
	// 于是先用 lateGroup 占位把 ReplicatedStore 建出来，注册表建好之后
	// 再把真正的组塞进去（见 startReplicationGroup）。
	late := &lateGroup{}
	rs, err := meta.NewReplicatedStore(meta.ReplicatedOptions{
		Group: late, Node: s.mf.NodeID, Local: local,
		// 跟随者提交之后要等 leader 把那条日志推回来才看得见
		// （一次网络往返，不是错误）。
		Settle: func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(replicationRetryInterval):
				return nil
			}
		},
		ColdSnapshot: func(w io.Writer) error {
			_, serr := kv.SnapshotFiltered(w, s.preserveShardKey)
			return serr
		},
		// 冷层整库替换之后必须重载内存里的保留消息（CLU-107）：retained
		// 与冷层在同一个库里，而装载只在启动时跑一次——不重载的话，磁盘
		// 已经是 leader 的那一份，内存还是自己的，下次重启才换过去。
		ColdRestore: func(r io.Reader) error {
			if err := kv.RestoreFiltered(r, s.preserveShardKey); err != nil {
				return err
			}
			n, rerr := s.retainedSync.Reload()
			if rerr != nil {
				return rerr
			}
			s.log.Info("保留消息已随快照重载", "条数", n)
			return nil
		},
		Hydrate: func(apply func(meta.Command) error) error {
			if s.reg2 == nil {
				return errors.New("server: 注册表还没建好，无法重建热视图")
			}
			return s.reg2.HydrateHot(apply)
		},
	})
	if err != nil {
		_ = local.Close()
		return nil, err
	}
	s.replLate = late
	s.replTLS = tlsCfg
	s.replPeers = peers
	s.replDir = dir
	s.replStore = rs
	return rs, nil
}

// preserveShardKey 标出不属于 metadata 状态机的共享冷库键。metadata 快照
// 恢复只能替换自己的 keyspace；session/shadow 分片各由自己的 Raft 快照负责。
func (s *Server) preserveShardKey(key []byte) bool {
	if len(key) == 0 {
		return false
	}
	switch store.Prefix(key[0]) {
	case store.PrefixSession, store.PrefixQueued:
		return true
	case store.PrefixShadow:
		return s.cfg.Cluster.Replication.ShadowShards != 0
	case store.PrefixSystem:
		body := key[1:]
		if bytes.HasPrefix(body, []byte("session-applied-")) || bytes.HasPrefix(body, []byte("session-replica-")) || bytes.HasPrefix(body, []byte("session-source-fence-")) {
			return true
		}
		return s.cfg.Cluster.Replication.ShadowShards != 0 &&
			(bytes.HasPrefix(body, []byte("shadow-applied-")) ||
				bytes.HasPrefix(body, []byte("shadow-replica-")) ||
				bytes.HasPrefix(body, []byte("shadow-source-fence-")) ||
				bytes.HasPrefix(body, []byte("shadow-pruned-v1-")))
	default:
		return false
	}
}

// startReplicationGroup 建起真正的复制组。
//
// 必须在注册表建好之后调：NewRaft 会把最新的快照装进状态机，而那一步
// 要扫冷层重建热视图（registry.HydrateHot）。
func (s *Server) startReplicationGroup() error {
	if s.replStore == nil {
		return nil
	}
	rep := &s.cfg.Cluster.Replication
	replicas := make(map[cluster.NodeID]uint64, len(rep.Replicas))
	for id, n := range rep.Replicas {
		replicas[cluster.NodeID(id)] = n
	}
	group, err := cluster.ListenTLS(cluster.TLSOptions{
		ResolveMemberIdentity: s.resolveMetadataIdentity,
		ID:                    cluster.NodeID(s.mf.NodeID),
		Addr:                  rep.Addr,
		Peers:                 s.replPeers,
		Replicas:              replicas,
		// on-disk 状态机在 Open 时要这个数字（CLU-109）。取视图的
		// revision：它只在 applied index 落盘成功之后才推进。
		AppliedIndex: func() uint64 {
			return uint64(s.replStore.View().Revision())
		},
		TLS:   s.replTLS,
		Dir:   s.replDir,
		Apply: s.replStore.ApplyCommitted,
		ApplyBatch: func(entries []cluster.ShardEntry) error {
			batch := make([]meta.CommittedData, len(entries))
			for i := range entries {
				batch[i] = meta.CommittedData{Index: entries[i].Index, Data: entries[i].Data}
			}
			return s.replStore.ApplyCommittedBatch(batch)
		},
		SnapshotTo:  s.replStore.SnapshotTo,
		RestoreFrom: s.replStore.RestoreFrom,
		Bootstrap:   s.cfg.Node.Mode == config.ModeBootstrap,
		NonVoting:   rep.MetadataNonVoting,
		Output:      raftLogWriter{log: s.log},
		// 0 表示取库那一侧的默认值（100 毫秒）。会话分片共用同一个
		// NodeHost，所以 RTT 只在这里给一次就对两组都生效。
		RTT: time.Duration(rep.RTT),
	})
	if err != nil {
		return fmt.Errorf("server: 复制组监听 %s 失败: %w", rep.Addr, err)
	}
	s.repl = group
	group.SetNodeQuiesceHandler(s.quiesceExcludedNode)
	if s.meshFence != nil {
		group.SetOwnershipIngressGuard(s.meshFence.accept)
	}
	s.replLate.set(group)
	// 消息面复用同一条 TLS 连接（契约 07）。mesh 处理函数在这里统一分发：
	// 消息帧交给 broker 投本地订阅者，兴趣与设备归属的快照更新路由表。
	s.mesh = cluster.NewMeshTransport(group)
	if s.lateMesh != nil {
		s.lateMesh.bind(s.mesh)
	}
	// 跨节点来的帧只投本地订阅者，不再转发（DeliverRemote 的说明）。
	s.mesh.OnReceive(s.brk.DeliverRemote)
	group.SetMeshHandlerWithError(s.receiveMesh)
	group.SetQueryHandler(s.runLocalQuery)
	// 数据分片必须等元数据追平并取得复制布局后启动，见 startDataShards。
	return nil
}

// startSessionShards 起会话分区组，并把会话写入切到复制实现上（CLU-111）。
//
// 这一步让会话与离线队列不再钉在接入节点的盘上：设备连到另一个节点时
// 读到的是同一份会话，节点死掉时它的离线队列在其余节点上仍然完整。
//
// 副本因子等于节点数（每个节点承载每个分片），于是读仍然是本地读——
// 契约 05 不许连接路径发 RPC，而"先问哪个节点有这个会话"恰好是一次 RPC。
func (s *Server) startSessionShards(replicas map[cluster.NodeID]uint64) error {
	rep := &s.cfg.Cluster.Replication
	// owns 回答"这个 clientId 归哪个分片"，过期清理与快照都要它：
	// 一个分片的日志只许改它自己拥有的键，否则另一个分片的快照会把
	// 被删的会话复活（CLU-114）。
	var shards *cluster.ShardGroup
	owns := func(shard uint64) func(string) bool {
		return func(clientID string) bool {
			return clientID != "" && shards.ShardOf(clientID) == shard
		}
	}
	local := s.sessionLocal
	g, err := s.repl.StartSessionShards(cluster.ShardOptions{
		State:           s.shardStates["session"],
		PlacementSource: func(ctx context.Context) (cluster.PlacementState, error) { return s.readPlacementState(ctx, "session") },
		ConfirmSourceFence: func(ctx context.Context, shard uint64, source cluster.NodeID, generation uint64) error {
			return s.confirmLocalSourceFence(ctx, shard, source, generation, s.sessionLocal.SessionSourceFenceGeneration)
		},
		ConfirmIngressFence:   s.confirmLocalIngressFence,
		PlacementCapabilities: s.placementServiceCapabilities,
		PlacementParticipants: s.placementServiceParticipants,
		PlacementOmissions: func(ctx context.Context, state cluster.PlacementState) (map[cluster.NodeID]uint64, error) {
			return s.placementRecoveryOmissions(ctx, "session", state)
		},
		PrepareDataAccessAuthorize: func(ctx context.Context, state cluster.PlacementState) error {
			return s.authorizePolicyGuard(ctx, "session", state, dataAccessCapability)
		},
		PrepareMetadataVotersAuthorize: func(ctx context.Context, state cluster.PlacementState) error {
			return s.authorizeMetadataVoterGuard(ctx, "session", state)
		},
		PlacementAuthorize: func(ctx context.Context, state cluster.PlacementState) error {
			return s.authorizePlacement(ctx, "session", state)
		},
		PrepareReplica: func(shard, replica uint64, fresh bool) error {
			return local.PrepareSessionReplica(shard, replica, fresh, owns(shard))
		},
		Layout:            s.shardLayouts["session"],
		Count:             rep.SessionShards,
		ReplicationFactor: int(rep.SessionReplicationFactor),
		Replicas:          replicas,
		Peers:             s.replPeers,
		Bootstrap:         s.cfg.Node.Mode == config.ModeBootstrap,
		// 整批 apply（CLU-125）：一批已提交日志进同一个写事务，于是
		// fsync 从"每条一次"变成"每批一次"。逐条那条路径（Apply）留着
		// 没接——它仍被单条的用例与 RestoreSessionShard 之外的调用方
		// 使用，而两条并存要有一条是权威的：这里接的是整批。
		ApplyBatch: func(shard uint64, ents []cluster.ShardEntry) error {
			batch := make([]store.SessionEntry, len(ents))
			for i := range ents {
				batch[i] = store.SessionEntry{Index: ents[i].Index, Data: ents[i].Data}
			}
			if err := local.ApplySessionBatch(shard, batch, owns(shard)); err != nil {
				return err
			}
			for i := range ents {
				ents[i].Result = batch[i].Result
				ents[i].ResultBits = batch[i].ResultBits
			}
			return nil
		},
		AppliedIndex: local.SessionAppliedIndex,
		SnapshotTo: func(shard uint64, w io.Writer) error {
			return local.SnapshotSessionShard(shard, owns(shard), w)
		},
		RestoreFrom: func(shard uint64, r io.Reader) error {
			return local.RestoreSessionShard(shard, owns(shard), r)
		},
		ReadSession: func(clientID string) ([]byte, bool, error) {
			return local.ReadReplicaSnapshot(clientID)
		},
		WithOwnershipSource: local.WithSessionSource,
		MergeProposals:      store.MergeSessionProposals,
		// leader 二次合批的宽度上限（CLU-193）。
		//
		// 这一栏的天花板是**物理日志条数**，不是单条日志的大小：同机多
		// 进程上一条日志至少要 leader 的 WAL、多数派的 WAL 与各副本
		// apply 侧各一次 fsync，而一条命令只有几百字节。64 条时实测三
		// 节点 4 分片 4,376 条/秒、12,000 条逻辑命令用掉 204 条物理日志
		// 且其中 135 条是被上限截断的；放到 512 条后同一配置是 10,273
		// 条/秒（3 轮中位数），物理日志降到 49 至 52 条。
		MergeMaxItems: store.SessionProposalBatchMax,
		// ApplyTimeout 留 0 取分片层的默认值（10 秒），与元数据组一致：
		// 两者都没有单独的配置项，超时只在"分片还没选出 leader"时触发。
	})
	if err != nil {
		return fmt.Errorf("server: 启动会话分区组失败: %w", err)
	}
	// shards 先声明后赋值：owns 闭包要用它，而它要等 StartSessionShards
	// 返回。闭包在那之前不会被调用——状态机的回调只在分片起来之后才有
	// 日志可应用。
	shards = g
	s.shards = g
	owners, err := cluster.NewShardOwnership(s.repl, g, s.cfg.Cluster.ShardCount)
	if err != nil {
		_ = g.Close()
		return fmt.Errorf("server: 启动分片所有权服务失败: %w", err)
	}
	if err := s.owners.Use(owners); err != nil {
		_ = owners.Close()
		_ = g.Close()
		return fmt.Errorf("server: 切换分片所有权服务失败: %w", err)
	}
	s.sessions.use(store.NewReplicatedSessionStore(local, g))
	rf := rep.SessionReplicationFactor
	if rf == 0 {
		rf = uint64(len(replicas))
	}
	s.log.Info("会话分区组已启动", "分片数", g.ShardCount(), "副本因子", rf)
	return nil
}

// errNotBound 是装配期后置绑定点共同的「还没绑上」错误。
//
// 装配期有两类后置绑定点，行为**必须按类统一**，不能一处一个样：
//
//   - **回落本地是正确语义**：`sessionSwitch`、`cluster.SwitchableOwnership`。
//     复制实现挂上之前，本地那份就是全部真相（单机模式永远如此），所以
//     回落不是降级，是对的。
//   - **还没绑上就是错误**：`lateGroup`、`lateMesh`。它们没有"本地等价物"
//     ——复制组不在就没人能提案，mesh 不在就没有对端可达。这一刻真有人调用
//     只说明装配顺序错了。
//
// 第二类**一律回这个错误，不许静默成功**。`lateMesh.Forward` 原先返回 nil，
// 于是绑定前的跨节点帧被悄悄丢掉并报成功——而同一个文件里 `OnReceive` 的注释
// 自己写着「回调丢掉的后果是订阅成功但收不到」，`Forward` 干的是同一件事却
// 一个字没说。两个调用方（`broker.route` 的远端分支与共享订阅转发）本来就会
// 把错误发成一条 cluster 事件，所以报错**立刻可见**，而静默成功永远不可见。
var errNotBound = errors.New("server: 集群装配尚未完成")

// lateGroup 是一个后置绑定的共识组。
//
// 它只在装配期间短暂为空。为空时 Propose 明确报错而不是静默丢弃——
// 那一刻若真有人写入，说明装配顺序错了，而静默丢弃的现象是
// 「写入返回成功但数据不见了」。
type lateGroup struct {
	mu sync.RWMutex
	g  meta.Group
}

func (l *lateGroup) set(g meta.Group) {
	l.mu.Lock()
	l.g = g
	l.mu.Unlock()
}

func (l *lateGroup) get() meta.Group {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.g
}

func (l *lateGroup) Propose(data []byte) error {
	g := l.get()
	if g == nil {
		return fmt.Errorf("%w：复制组还没启动", errNotBound)
	}
	return g.Propose(data)
}

// raftLogWriter 把共识库的日志接到本项目的统一出口。
//
// 库要的是 io.Writer（它内部自己建 hclog）。接成一个 writer 而不是直接
// 传它的 Logger 类型，是为了不让 go-hclog 变成本项目的直接依赖——
// 我们只需要"把它的话接到统一出口"这一件事。
type raftLogWriter struct{ log *slog.Logger }

func (w raftLogWriter) Write(p []byte) (int, error) {
	if w.log != nil {
		w.log.Debug("复制组", "日志", strings.TrimRight(string(p), "\n"))
	}
	return len(p), nil
}

// meshTransport 返回消息面传输。单机下为 nil。
//
// 返回 nil 而不是一个空实现：broker 的 Route 在单机下算出的远端集合恒为空，
// 转发分支根本不会进入（契约 02、07），而一个"什么都不做的传输"会让
// 「这里本该有东西吗」变成每次读代码都要重新判断的问题。
func (s *Server) meshTransport() cluster.Transport {
	if s.cfg.Node.Mode == config.ModeStandalone {
		// 单机下不给 broker 任何传输：Route 算出的远端集合恒为空，
		// 转发分支不会进入（契约 02、07）。给一个"什么都不做的传输"
		// 会让「这里本该有东西吗」变成每次读代码都要重新判断的问题。
		return nil
	}
	if s.lateMesh == nil {
		s.lateMesh = &lateMesh{self: cluster.NodeID(s.mf.NodeID)}
	}
	return s.lateMesh
}

// startReplication 把元数据组带到「可以写入」的状态。
//
// 这里没有"发起竞选"这一步：选举由共识库按超时自己跑，leader 挂掉也会
// 自动重选。自写的那套实现里只有 bootstrap 节点在启动路径上
// 竞选一次，跟随者永远不会超时竞选——于是 leader 进程一挂，剩下的多数派
// 选不出新 leader，写入一直 503，而验收脚本只杀过跟随者所以从没红过。
//
// 这里只等两件事：集群里出现了 leader，以及本节点已经追平。不等就往下走
// 的后果是启动期的写入（文件化注册表的导入）撞上"不是 leader"——
// 而那条错误看起来像配置问题，其实只是选举还没完成。
//
// **会话分区组的就绪刻意不在这里等**（CLU-118）。它是另外 N 条日志，各自
// 跑自己的选举；把它做成启动硬等之后，k8s 上重建一个 Pod 会变成死锁：
// 等不到就在 15 秒后退出，端口随之关闭，于是对端从"连接超时"变成"连接
// 被拒绝"、断路器一直开着，更等不到——而每轮重启还把任期推高一截，
// 对端又因为"leader 尚在"丢弃它的拉票。**退出让收敛更难，不是更容易。**
// 这与 CLU-106 那条（bootstrap 节点无条件等自己当 leader）是同一个形状：
// 启动路径上不该有"等别人"的硬条件。
//
// 改成就绪探针的一个分项（compShards）：进程活着、端口开着、raft 自己
// 收敛，收敛完 Pod 才进 Service。期间的会话写入会拿到"不是 leader"，
// 那正是 503 该出现的地方。
func (s *Server) startReplication(ctx context.Context) error {
	began := time.Now()
	deadline := began.Add(replicationStartTimeout)
	lastLog := began
	for {
		if s.repl.LeaderID() != "" {
			if err := s.repl.Barrier(replicationRetryInterval * 10); err == nil {
				s.replStore.MarkConfirmed(s.now())
				s.ready.Set(compMeta, true, "")
				// 元数据写入支持转发到 leader。bootstrap 只需完成屏障；
				// 等每个初始节点轮流当选会阻塞数据分片启动，无法形成多数派。
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("server: 元数据组在 %s 内没有就绪（选举未完成或对端不可达）",
				replicationStartTimeout)
		}
		if time.Since(lastLog) >= replicationWaitLogEvery {
			lastLog = time.Now()
			s.log.Warn("等待元数据组就绪",
				"leader", string(s.repl.LeaderID()),
				"已等待", time.Since(began).Round(time.Second).String(),
				"上限", replicationStartTimeout.String())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(replicationRetryInterval):
		}
	}
}

// shardsReady 报告会话分区组是否全部选出了 leader。
//
// 没有分区组时（单机，或装配尚未走到那一步）回真：这个判据只在集群下
// 有意义，而在单机下让它恒假会把就绪探针永久钉死。
func (s *Server) shardsReady(ctx context.Context) bool {
	shadowShards := s.shadowShards.Load()
	sessionReady := s.shards == nil || s.shards.Ready()
	shadowReady := shadowShards == nil || shadowShards.Ready()
	if sessionReady && shadowReady {
		return true
	}
	// HRW可能将某一组的全部副本迁出，但另一组仍承载业务。此时通过
	// 已发布路由远程访问空组；两组均未分配时须另行验证显式接入资格。
	if s.shards != nil && sessionReady && shadowShards != nil {
		return s.emptyGroupRemoteReady(ctx, "shadow", shadowShards)
	}
	if shadowShards != nil && shadowReady && s.shards != nil {
		return s.emptyGroupRemoteReady(ctx, "session", s.shards)
	}
	if s.dataAccessAllowed.Load() && s.deviceServiceAllowed() && !s.deviceServingStopped() {
		return (s.shards == nil || s.shards.RemoteAccessReady(ctx)) &&
			(shadowShards == nil || shadowShards.RemoteAccessReady(ctx))
	}
	return false
}

// 空组远程兜底只适用于已完成的布局，不能掩盖目标learner启动失败。
// 已明确授权的零副本接入另走资格检查，不从另一组的就绪推导资格。
func (s *Server) emptyGroupRemoteReady(ctx context.Context, name string, group *cluster.ShardGroup) bool {
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return false
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return false
	}
	var record shardLayoutsRecord
	if json.Unmarshal(raw, &record) != nil {
		return false
	}
	state, exists := record.States[name]
	return exists && state.Target == nil && group.RemoteAccessReady(ctx)
}

// runShardReadiness 把会话分区组的就绪持续写进就绪探针（CLU-118）。
//
// 为什么是持续的而不是启动时判一次：分片的 leader 会随故障转移变化，
// 而"本节点此刻能不能写会话"这件事要一直有人回答——它决定这个 Pod
// 该不该在 Service 里。判一次的版本会让一个失去全部分片 leader 的节点
// 继续接设备，而那些设备的 CONNECT 会在读会话之后的第一次写入上失败。
func (s *Server) runShardReadiness(ctx context.Context) {
	interval := time.Duration(s.cfg.Cluster.Replication.PumpInterval)
	if interval <= 0 {
		interval = defaultPumpInterval
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	was := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			now := s.shardsReady(ctx)
			if ctx.Err() != nil {
				return // 被关闭叫停的探测没有结论，不能当成「失去 leader」。
			}
			if now == was {
				continue
			}
			was = now
			if now {
				s.ready.Set(compShards, true, "")
				if n, err := s.balanceServiceLeaders(s.shards); err != nil {
					s.log.Warn("会话分片 leader 均衡请求部分失败", "错误", err)
				} else if n > 0 {
					s.log.Info("会话分片 leader 开始均衡", "转移数", n)
				}
				if shadowShards := s.shadowShards.Load(); shadowShards != nil {
					if n, err := s.balanceServiceLeaders(shadowShards); err != nil {
						s.log.Warn("影子分片 leader 均衡请求部分失败", "错误", err)
					} else if n > 0 {
						s.log.Info("影子分片 leader 开始均衡", "转移数", n)
					}
				}
			} else {
				s.ready.Set(compShards, false, "会话分区组尚未选出 leader")
			}
		}
	}
}

// 启动期等待元数据组就绪的上限与重试间隔。
//
// 这里用墙上时钟而不是注入的时钟：它量的是「别的进程起没起来」，
// 与被测逻辑无关，而注入时钟在启动路径上不会被推进（契约 08 的边界，
// 与 TST-090 的理由同一类）。
//
// 上限两分钟，而不是原先的 15 秒（CLU-118）。实测出来的教训是**退出本身
// 会阻断收敛**：进程一退，端口随之关闭，对端的拨号从"超时"变成"连接
// 被拒绝"，断路器因此一直开着；而每一轮重启都把本节点的任期推高一截，
// 对端又会以"leader 尚在"为由丢弃它的拉票。于是 k8s 上重建一个 Pod 会
// 稳定地卡在 CrashLoopBackOff，错误说的是"选举未完成或对端不可达"——
// 看起来像证书或地址配错了，而那两样都是好的。
//
// 放长是安全的：`/healthz` 在这之前就已经可用（管理端点先起），所以
// liveness 与 startup 探针不会在等待期间杀掉进程；而 `/readyz` 一直为假，
// Pod 不会进 Service。两分钟之后仍不成的才是真故障——那时退出是对的，
// 一个永远等下去的进程会把"配置写错了"藏成"启动很慢"。
const (
	replicationStartTimeout  = 2 * time.Minute
	replicationRetryInterval = 150 * time.Millisecond
	// replicationWaitLogEvery 是等待期间打一次进度日志的间隔。
	//
	// 不打的话这两分钟在外面看是完全安静的，和卡死没有区别。
	replicationWaitLogEvery = 5 * time.Second
)

// runMetaConfirm 周期性确认本节点已经追平已提交的日志。
//
// 推模型下应用由共识库驱动（CLU-097），所以这里不再"追平"，只负责回答
// 「本节点此刻是不是跟上了」——而那个答案要有人周期性地写进视图，
// 因为陈旧度判定读的是它（CLU-023 的 fail-closed）。
//
// 判据是一次 Barrier：它等到本节点把当前已提交的日志都应用完。失败时
// 不推进确认时间，于是视图会被判为陈旧、新连接 fail-closed。那正是该有的
// 反应——一个追不上日志的节点不知道哪张证书已经被吊销了（CLU-049）。
func (s *Server) runMetaConfirm(ctx context.Context) {
	interval := time.Duration(s.cfg.Cluster.Replication.PumpInterval)
	if interval <= 0 {
		interval = defaultPumpInterval
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	var lastErr string
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := s.renewServicePermission(interval * 10); err != nil {
				// 同一个错误只报一次：追不上日志通常会连续失败，
				// 每 200 毫秒一行会把日志冲掉。
				if msg := err.Error(); msg != lastErr {
					lastErr = msg
					s.log.Error("确认追平已提交日志失败", "错误", msg)
				}
				continue
			}
			if lastErr != "" {
				s.log.Info("已重新追上已提交日志")
				lastErr = ""
			}
			s.replStore.MarkConfirmed(s.now())
			s.ready.Set(compMeta, true, "")
		}
	}
}

/*
以下这一段是**重建**的(2026-10-31)。

原文在一次错误的编辑里被连带删掉：用两个注释锚点之间的切片替换
buildMetaStore,而第二个锚点在四百行之后，于是中间的函数一起被替换。
仓库当时没有任何 commit,文件也没有备份，所以这些函数是依据
调用点的签名、internal/cluster 的接口、现存测试与 docs/prd/03-cluster.md
重写的，行为意图与原实现一致，但措辞与细节可能有出入。

受影响的是六块接线：复制组的 TLS 材料、影子跨节点、mesh 分发与通告、
会话围栏广播、Admin 扇出、成员变更。
*/

// loadReplicationTLS 读复制组的互信材料(CLU-060)。
//
// 三份文件都必须给：节点之间是双向认证，少任何一份都不是"退化成单向",
// 而是整条通道建不起来。证书的 CommonName 必须是节点 ID,那一条由
// cluster 在握手时校验——这里只负责把材料读出来。
func loadReplicationTLS(rep *config.ReplicationConfig) (*tls.Config, error) {
	switch {
	case rep.CertFile == "":
		return nil, errors.New("server: 复制组缺少 cert_file")
	case rep.KeyFile == "":
		return nil, errors.New("server: 复制组缺少 key_file")
	case rep.CAFile == "":
		return nil, errors.New("server: 复制组缺少 ca_file")
	}
	cert, err := tls.LoadX509KeyPair(rep.CertFile, rep.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("server: 读复制证书失败: %w", err)
	}
	caPEM, err := os.ReadFile(rep.CAFile)
	if err != nil {
		return nil, fmt.Errorf("server: 读复制 CA 失败: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("server: 复制 CA 文件里没有可用证书")
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
		ClientCAs:    pool,
		MinVersion:   tls.VersionTLS12,
	}, nil
}

// ---------- 影子跨节点（CLU-082 至 CLU-085） ----------

// hydrateHotAtBoot 启动时用冷层重建热视图（P2）。
//
// 它与 applied index 落盘（P1）是**一对**，单独上任何一条都是错的：
//
//   - 只上 P1：状态机从 initialRev 起步，于是已经应用过的日志被跳过
//     （ApplyCommitted 里的 rev <= s.rev），而热视图原先正是靠重放
//     那一段建出来的——结果是控制面空着，设备全部连不上。
//   - 只上 P2：重建完又被重放盖一遍，白做功，但不出错。
//
// 为什么要这一对：hashicorp/raft 重启时把整条日志推给状态机，而
// dragonboat 的 IOnDiskStateMachine 只推 applied index 之后的那一段
// （更早的已经被快照压掉了）。这一对改动把恢复路径换成后者要的那种，
// 而它在前者上同样正确——重放变成空操作。
//
// 顺带的收益：重启时间从"与日志长度成正比"变成"与冷层大小成正比"。
func (s *Server) hydrateHotAtBoot() error {
	if s.initialRev == 0 || s.reg2 == nil || s.store == nil {
		// 读不到 applied index 说明是首次启动或旧数据目录：那时日志会
		// 被整条重放，热视图照旧从重放里来，不必也不能在这里重建
		// （冷层这时还是空的）。
		return nil
	}
	if err := s.store.Hydrate(s.initialRev, s.reg2.HydrateHot); err != nil {
		return fmt.Errorf("server: 用冷层重建热视图失败: %w", err)
	}
	s.log.Info("热视图已从冷层重建", "applied index", uint64(s.initialRev))
	return nil
}

/*
lateMesh 是后置绑定的消息面传输。

它与 lateGroup 解的是同一个顺序问题，只是方向相反：broker 在装配期
（New）就要拿到 Transport，而真正的 mesh 要等复制组起来（Run）才有，
因为复制组必须在注册表之后才能起（装快照要重建热视图）。

绑定前所有方法都是空操作而不是报错：那段时间里 Route 算出的远端集合
恒为空（兴趣通告还没到），转发分支根本不会进入。Self 必须立刻可用，
broker 用它判断"这一跳是不是我自己"。
*/
type lateMesh struct {
	self cluster.NodeID
	mu   sync.RWMutex
	impl *cluster.MeshTransport
	recv func(cluster.NodeID, []cluster.Frame)
}

var _ cluster.Transport = (*lateMesh)(nil)

// bind 把真正的传输接上，并把先前注册的接收回调转交给它。
func (m *lateMesh) bind(impl *cluster.MeshTransport) {
	m.mu.Lock()
	m.impl = impl
	fn := m.recv
	m.mu.Unlock()
	if fn != nil {
		impl.OnReceive(fn)
	}
}

func (m *lateMesh) get() *cluster.MeshTransport {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.impl
}

// Forward 在绑定之前**报错**而不是静默成功（见 errNotBound）。
//
// 返回 nil 的那一版等于把这批帧丢掉并宣称投出去了：订阅方收不到，发布方
// 看不到任何异常，指标与事件里也没有痕迹。现在两个调用方会把它发成一条
// cluster 事件（"转发失败: ..."），而窗口只在装配期，稳态不受影响。
func (m *lateMesh) Forward(ctx context.Context, to []cluster.NodeID, batch []cluster.Frame) error {
	impl := m.get()
	if impl == nil {
		return fmt.Errorf("%w：mesh 还没绑定，%d 个对端的 %d 帧未发出",
			errNotBound, len(to), len(batch))
	}
	return impl.Forward(ctx, to, batch)
}

// OnReceive 记下回调。绑定之后转交给真正的传输。
//
// 记下来而不是丢掉：broker 在装配期就注册它，而那时传输还没绑上——
// 丢掉的后果是跨节点来的帧永远没人投，现象是"订阅成功但收不到"
// （与策略漏了 iot:Receive 的现象一模一样，排查方向却完全不同）。
func (m *lateMesh) OnReceive(fn func(from cluster.NodeID, batch []cluster.Frame)) {
	m.mu.Lock()
	m.recv = fn
	impl := m.impl
	m.mu.Unlock()
	if impl != nil {
		impl.OnReceive(fn)
	}
}

// Query 同样在绑定之前报错。
//
// 返回 (nil, nil) 会被扇出层当成「这些节点没有结果」，而 ARCH-041 要求
// 单节点失败标记为 partial——「没有结果」与「问不到」在管理面上是两件事，
// 前者会让控制台少显示一批在线连接而不作任何提示。
func (m *lateMesh) Query(ctx context.Context, to []cluster.NodeID, q cluster.AdminQuery) ([]cluster.AdminResult, error) {
	impl := m.get()
	if impl == nil {
		return nil, fmt.Errorf("%w：mesh 还没绑定，无法查询 %d 个对端",
			errNotBound, len(to))
	}
	return impl.Query(ctx, to, q)
}

func (m *lateMesh) Self() cluster.NodeID { return m.self }

func (m *lateMesh) Close() error { return nil }
