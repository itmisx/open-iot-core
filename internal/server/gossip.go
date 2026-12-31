package server

import (
	"context"
	"strings"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

// mesh 的分发与周期通告（CLU-075 至 CLU-080）。
//
// 这个文件里只有"每个周期做一次"和"收到一条就做一次"两类事。它们都不
// 持有锁跨网络，也都不在连接或发布路径上——那两条路径上的东西分别在
// broker 与 router 里。
//
// 通告是**全量快照**而不是增量（兴趣集、共享组成员数、设备归属都是）：
// 丢一次或乱序都不会让视图永久偏离，而增量丢一条就永久少一个，现象是
// "偶尔收不到"。设备归属是例外，它带版本区间，断档时回退到快照。

// onMesh 分发一条 mesh 消息。
//
// 四类负载按非空字段区分。帧只投本地订阅者、**不再转发**:否则两个
// 互相有兴趣的节点之间会无限弹。
func (s *Server) onMesh(from cluster.NodeID, p cluster.MeshPayload) {
	_ = s.receiveMesh(from, p)
}

func (s *Server) receiveMesh(from cluster.NodeID, p cluster.MeshPayload) error {
	var err error
	apply := func() { err = s.applyMesh(from, p) }
	if s.meshFence != nil {
		if ferr := s.meshFence.accept(from, apply); ferr != nil {
			return ferr
		}
		return err
	}
	apply()
	return err
}

func (s *Server) applyMesh(from cluster.NodeID, p cluster.MeshPayload) error {
	// 记下通告过的节点：它被移出成员之后要把它的通告内容忘掉（CLU-101）。
	if from != "" {
		s.gossipMu.Lock()
		if s.gossipSeen == nil {
			s.gossipSeen = map[cluster.NodeID]bool{}
		}
		s.gossipSeen[from] = true
		s.gossipMu.Unlock()
	}
	if len(p.Frames) > 0 && s.mesh != nil {
		// 没收完就要让发送方知道（CLU-332）。帧单独成一条消息，不带下面的通告。
		if err := s.mesh.Receive(from, p); err != nil {
			return err
		}
	}
	// 通告是**全量快照**:丢一次或乱序都不会让兴趣集永久偏离
	// （增量通告丢一条就永久少一个过滤器，而现象是"偶尔收不到"）。
	if (p.InterestSnapshot || p.Filters != nil) && s.rt != nil {
		s.rt.Interest().Advertise(from, p.Filters)
		s.notePeerBacklog(from, p.Backlog)
	}
	if s.remoteThings != nil {
		switch {
		case p.ThingSnapshot:
			s.remoteThings.ApplySnapshot(from, p.ThingEpoch, p.ThingVersion, p.Things)
			s.thingSyncMu.Lock()
			delete(s.thingLegacyPeers, from)
			s.thingSyncMu.Unlock()
		case p.ThingEpoch != 0:
			s.remoteThings.ApplyDelta(from, p.ThingEpoch, p.ThingFrom,
				p.ThingVersion, p.ThingChanges)
			s.thingSyncMu.Lock()
			delete(s.thingLegacyPeers, from)
			s.thingSyncMu.Unlock()
		case p.Things != nil:
			// 兼容旧格式的全量快照。下一条带版本的增量会因没有
			// cursor 请求一次新格式快照，之后进入增量模式。
			s.remoteThings.Advertise(from, p.Things)
			s.thingSyncMu.Lock()
			if s.thingLegacyPeers == nil {
				s.thingLegacyPeers = make(map[cluster.NodeID]bool)
			}
			s.thingLegacyPeers[from] = true
			s.thingSyncMu.Unlock()
		}
	}
	if p.ThingSync && from != "" {
		s.thingSyncMu.Lock()
		if s.thingSyncRequests == nil {
			s.thingSyncRequests = make(map[cluster.NodeID]bool)
		}
		s.thingSyncRequests[from] = true
		s.thingSyncMu.Unlock()
	}
	if (p.InterestSnapshot || p.Shares != nil) && s.rt != nil {
		// 共享订阅组的成员数（MQTT-116）。同样是全量快照：丢一次通告
		// 不会让视图永久偏离，而增量丢一条就永久少一个节点——现象是
		// 那一组里有一台机器再也收不到消息。
		s.rt.AdvertiseSharedRemote(from, p.Shares)
	}
	// 保留消息：合并远端更新、记下对端摘要与它的全量请求（MQTT-122、
	// MQTT-163）。全在 retainedsync 里，这里只是转交——这个协程是 mesh
	// 的接收路径，不能在它上面扫整个集合或者按对端串行发全量。
	if s.retainedSync != nil {
		s.retainedSync.OnAnnounce(from, p)
	}
	for _, clientID := range p.Evict {
		// 对端刚接管了这个 clientId：本地若还有同名连接就断掉
		// （CLU-081，最终一致的互斥，窗口是一次 mesh 往返）。
		if s.brk != nil && s.brk.KickClient(clientID, reason.SessionTakenOver) {
			s.log.Info("按接管通知断开本地连接", "clientId", clientID, "接管节点", string(from))
		}
	}
	return nil
}

// runGossip 周期性把本节点的通配符订阅与设备归属通告给对端。
//
// 通配符订阅才进全局表：百万条精确的设备订阅不传播，这是相对通用
// broker 的主要性能杠杆（ARCH-017）。
func (s *Server) runGossip(ctx context.Context) {
	interval := time.Duration(s.cfg.Cluster.Replication.PumpInterval)
	if interval <= 0 {
		interval = defaultPumpInterval
	}
	// 设备归属走带版本增量；通配符与共享组数量很小，仍发全量快照。
	t := time.NewTicker(interval * 5)
	defer t.Stop()
	// known 记住上一轮见到的对端，用来发现"新出现的对端"并给它发一次
	// 保留消息的全量 dump（CLU-108）。mesh 没有"对端已连上"的回调，而
	// 这个循环本来就每周期跑一次，所以判据放在这里，不另起一个协程。
	//
	// 只有这个协程读写它，因此不加锁。
	known := map[cluster.NodeID]bool{}
	thingSynced := map[cluster.NodeID]bool{}
	thingPeerVersion := map[cluster.NodeID]uint64{}
	var thingPublishedVersion uint64
	// 保留消息的摘要对账在这个循环里而不是另起一个（MQTT-163），理由与
	// CLU-108 的 dump 相同：判据需要"每个周期看一次对端集合"，而这里
	// 本来就在做这件事。判定本身在 retainedsync 里。
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if s.repl == nil {
				continue
			}
			// 轮次在取过滤器快照**之前**递增：等待方据此判断某一轮是否
			// 一定包含它刚装上的路由（CLU-313）。
			round, announced := s.interestRound.Add(1), true
			thingVersion, thingChanges := s.brk.DrainThingChanges()
			thingFrom := thingPublishedVersion
			base := cluster.MeshPayload{
				Filters: s.rt.LocalWildcards(),
				Shares:  s.rt.LocalSharedCounts(),
				// 两个小快照为空时也要算数，不能靠切片是否为 nil 表达。
				InterestSnapshot: true,
			}
			if s.interestWithdrawn.Load() {
				// 离线订阅已全部移交：不再让对端把新消息转过来，但路由还留着，
				// 已经在路上的那些照收（CLU-316）。
				base.Filters, base.Shares = nil, nil
			}
			// 摘要每轮算一次，不是每个对端算一次：它要扫整个集合。
			retainedRound := s.retainedSync.BeginRound()
			retainedRound.Fill(&base)
			s.thingSyncMu.Lock()
			syncRequests := s.thingSyncRequests
			s.thingSyncRequests = make(map[cluster.NodeID]bool)
			legacyPeers := make(map[cluster.NodeID]bool, len(s.thingLegacyPeers))
			for peer := range s.thingLegacyPeers {
				legacyPeers[peer] = true
			}
			s.thingSyncMu.Unlock()
			peers := s.repl.Peers()
			for _, peer := range peers {
				if ctx.Err() != nil {
					return // 对端不可达时每个都要等超时，关闭不能逐个等完。
				}
				p := base
				if s.mesh != nil {
					p.Backlog = s.mesh.Pending(peer)
				}
				p.ThingEpoch = s.thingEpoch
				p.ThingSync = s.remoteThings != nil && s.remoteThings.NeedsSync(peer)
				// 每个对端每轮只许问一次：这个调用有副作用（记一次不等、
				// 记一次请求时刻）。
				p.RetainedSync = retainedRound.WantsDumpFrom(peer)
				peerVersion := thingPeerVersion[peer]
				switch {
				case legacyPeers[peer] || syncRequests[peer] || !thingSynced[peer]:
					v, things := s.brk.ThingSnapshot()
					p.ThingSnapshot = true
					p.ThingFrom, p.ThingVersion, p.Things = v, v, things
				case peerVersion == thingFrom:
					p.ThingFrom, p.ThingVersion = thingFrom, thingVersion
					p.ThingChanges = thingChanges
				case peerVersion >= thingVersion:
					// 对端刚拿过一份比当前已发布水位更新的快照。
					// 不倒灌旧增量，只发送它已经看到的版本心跳。
					p.ThingFrom, p.ThingVersion = peerVersion, peerVersion
				default:
					v, things := s.brk.ThingSnapshot()
					p.ThingSnapshot = true
					p.ThingFrom, p.ThingVersion, p.Things = v, v, things
				}
				if err := s.repl.SendMesh(peer, p); err != nil {
					// 对端还没开始服务（例如只接纳进元数据组的成员）：它没有
					// 设备，也就没有消息会转过来或等着兴趣表。当成"没送达"
					// 会让一个长期不就绪的成员挡住所有别的节点退役。
					if strings.Contains(err.Error(), errMeshNotServing.Error()) {
						s.notePeerBacklog(peer, 0)
						thingSynced[peer] = false
						continue
					}
					s.log.Debug("通告失败", "对端", string(peer), "错误", err.Error())
					thingSynced[peer] = false
					announced = false
					continue
				}
				thingSynced[peer] = true
				thingPeerVersion[peer] = p.ThingVersion
			}
			thingPublishedVersion = thingVersion
			if announced {
				s.interestAnnounced.Store(round)
			}
			// 新出现的对端要补一次保留消息全量（CLU-108）。两端各自
			// 做这件事，所以 dump 天然是双向的——这同时把一个刚重启、
			// Lamport 计数器落后的节点抬上来（MQTT-123 的接收规则）。
			//
			// 对端按摘要请求的那一份走同一条路（MQTT-163）：两种触发
			// 条件不同，而"发一份全量"这件事只该有一个实现——分开写的
			// 话，分片、日志与失败处置早晚会只改一边。
			retainedReqs := s.retainedSync.TakeDumpRequests()
			seen := make(map[cluster.NodeID]bool, len(peers))
			for _, peer := range peers {
				seen[peer] = true
				if !known[peer] || retainedReqs[peer] {
					s.retainedSync.Dump(peer)
				}
			}
			for peer := range thingSynced {
				if !seen[peer] {
					delete(thingSynced, peer)
					delete(thingPeerVersion, peer)
					s.retainedSync.Forget(peer)
				}
			}
			known = seen
			s.forgetDepartedNodes()
		}
	}
}

// forgetDepartedNodes 把已经不是成员的节点的通告内容丢掉（CLU-101）。
//
// 不丢的后果有三条，而它们都不报错：
//
//   - 兴趣表里留着它的通配符订阅，于是每条匹配的消息都往一个不在了的
//     节点转发一次（每次失败记一条 mesh 事件，看起来像网络抖动）；
//   - 设备归属表里留着它承载的设备，于是那些设备的消息被转给它而不是
//     在本地查无归属时放弃——消息就此消失；
//   - 共享订阅组里留着它的成员数，而组内**只投一个**：轮到它的那些
//     消息没有人补投。
//
// 判据取 raft 的成员列表而不是"最近有没有收到它的通告"：后者会把
// 一次网络抖动当成节点离开，而成员列表是复制状态，三个节点看到的一样。
func (s *Server) forgetDepartedNodes() {
	if s.repl == nil {
		return
	}
	members := make(map[cluster.NodeID]bool)
	for _, m := range s.repl.Members() {
		members[m.ID] = true
	}
	if len(members) == 0 {
		// 成员列表读不出来时什么都不做：空列表当成"所有人都走了"
		// 会在一次读取失败之后清空全部路由状态。
		return
	}
	s.gossipMu.Lock()
	var stale []cluster.NodeID
	for node := range s.gossipSeen {
		if !members[node] {
			stale = append(stale, node)
			delete(s.gossipSeen, node)
		}
	}
	s.gossipMu.Unlock()

	for _, node := range stale {
		if s.rt != nil {
			s.rt.Interest().Forget(node)
			s.rt.ForgetSharedRemote(node)
		}
		if s.remoteThings != nil {
			s.remoteThings.Forget(node)
		}
		s.thingSyncMu.Lock()
		delete(s.thingLegacyPeers, node)
		delete(s.thingSyncRequests, node)
		s.thingSyncMu.Unlock()
		// 摘要也要忘掉：留着的话，一个已经离开的节点的最后一份摘要
		// 会一直与本地不等，而对账只在它还在 Peers() 里时才看——现在
		// 不会误判，但留着一个永远不会再更新的条目是在等下一个读它的人。
		if s.retainedSync != nil {
			s.retainedSync.Forget(node)
		}
		s.log.Info("已忘掉离开成员列表的节点的通告", "节点", string(node))
	}
}

// ---------- 会话围栏（CLU-081） ----------

// retainedMesh 把复制组延后绑定给保留消息同步器。
//
// 与 lateMesh 同一个理由：同步器在装配期就要建（发布路径上的复制钩子要在
// 接受流量之前挂好），而复制组要等注册表建好才能起。读 s.repl 不加锁是
// 因为它在后台协程启动之前就赋值完了——这与 runGossip 读它是同一个前提，
// 不是这里新引入的。
type retainedMesh struct{ s *Server }

// SendMesh 在复制组还没起来时报 ErrRequestUnsent 而不是静默成功：
// 调用方据此计一次发送失败，而"静默成功"会让那一条在指标上看起来发出去了。
func (m retainedMesh) SendMesh(to cluster.NodeID, p cluster.MeshPayload) error {
	if m.s.repl == nil {
		return cluster.ErrRequestUnsent
	}
	return m.s.repl.SendMesh(to, p)
}

func (m retainedMesh) Peers() []cluster.NodeID {
	if m.s.repl == nil {
		return nil
	}
	return m.s.repl.Peers()
}

// ---------- Admin 扇出（CLU-086 至 CLU-089） ----------
