package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/session"
)

/*
节点退役时的离线订阅移交（CLU-312 至 CLU-314）。

两侧各做各的，中间只靠会话记录里的归属（Owner）对齐，没有专门的移交 RPC：

  - 退役节点：断开设备，但继续替离线设备收消息，直到路由表里每一条离线会话
    的归属都不再是自己、并且对端队列里发给它的帧都已收完，才应答排空。
  - 幸存节点：每个会话分片的 leader 扫出归属还在退役节点上的离线会话，
    **先装路由、再等兴趣通告送达全部对端、最后才改归属**。

顺序是这件事的全部：归属一改，退役节点就可以停了；改早了，从那一刻到通告
送达之间发布的消息没有任何节点认领。反过来的代价只是重叠期内两边各入队一份，
QoS 1 允许重复。

归属经复制日志改而不是记在谁的内存里，于是接管方中途重启、分片换主都不需要
额外处理：没改成的下一轮再扫到，改成了的退役节点自己看得见。
*/

const (
	subscriptionAdoptInterval = time.Second
	// 一批共用一次通告等待，所以取得宽一些：等待以秒计，装路由以微秒计。
	subscriptionAdoptBatch = 4096
	// 会话提案按分片合批，并发度只决定一批能攒多宽。
	subscriptionHandoffWorkers = 64
	// 等一轮通告送达的上限。有对端失联时宁可放弃这一轮：它恢复之后可能
	// 仍按旧兴趣表转发，而那时退役节点已经不在了。
	subscriptionInterestTimeout = 15 * time.Second
)

// handoffOfflineSubscriptions 是退役节点这一侧的一步。返回 nil 之前不得停止
// 投递；返回 ErrHandoffPending 表示由退役协调者稍后重试。
func (s *Server) handoffOfflineSubscriptions(ctx context.Context) error {
	// 没有会话分片时会话只在本地盘上，别的节点无从接手；已经停服的节点
	// （含排除后重启的那一种）路由表是空的，等下去没有意义。
	if s.shards == nil || s.deviceServingStopped() || !s.deviceListenersMounted() {
		return nil
	}
	// 上一次重试可能还没跑完。并行两份只会对同一批会话重复读。
	if !s.handoffMu.TryLock() {
		return cluster.ErrHandoffPending
	}
	defer s.handoffMu.Unlock()
	if err := s.beginDeviceDrain(); err != nil {
		return err
	}
	if n := s.brk.Drain(); n > 0 {
		s.logHandoff("等待设备连接退出", int(n))
		return cluster.ErrHandoffPending
	}
	if s.handoffConfirmed == nil {
		s.handoffConfirmed = make(map[string]bool)
	}
	var pending []string
	for _, id := range s.brk.OfflineClients() {
		if !s.handoffConfirmed[id] {
			pending = append(pending, id)
		}
	}
	if len(pending) != 0 {
		var mu sync.Mutex
		forEachClient(ctx, pending, func(id string) {
			done, err := s.brk.OfflineHandedOff(ctx, id)
			if err == nil && done {
				mu.Lock()
				s.handoffConfirmed[id] = true
				mu.Unlock()
			}
		})
		left := 0
		for _, id := range pending {
			if !s.handoffConfirmed[id] {
				left++
			}
		}
		s.logHandoff("等待幸存节点接管离线订阅", left)
		return cluster.ErrHandoffPending
	}
	return s.drainInboundMesh(ctx)
}

const (
	handoffWithdraw = iota // 归属已全部交出，尚未撤回兴趣
	handoffAnnounce        // 等空兴趣送达全部对端
	handoffFlush           // 等对端把已经排队的帧发完
)

// 一轮通告里的积压数可能是在对端处理完空兴趣之前取的，发布协程也可能算完
// 路由才被调度去入队，所以要连续两轮为零。
const handoffIdleRounds = 2

// drainInboundMesh 等到再没有消息在来本节点的路上（CLU-316）。
//
// 归属交出只说明**之后**的消息有人认领。此前按旧兴趣表转来的帧还排在对端的
// 队列里，而它们的发布者早就拿到了 PUBACK——离线入队一条是一次共识往返，
// 积压几十条就是几秒，此刻停下来丢的正是这一段。固定多等几秒不行：积压多深
// 取决于发布速率，没有哪个常数是够的。
func (s *Server) drainInboundMesh(ctx context.Context) error {
	switch s.handoffStage {
	case handoffWithdraw:
		s.interestWithdrawn.Store(true)
		s.handoffRound = s.interestRound.Load()
		s.handoffStage = handoffAnnounce
		return cluster.ErrHandoffPending
	case handoffAnnounce:
		if s.interestAnnounced.Load() <= s.handoffRound {
			return cluster.ErrHandoffPending
		}
		s.gossipMu.Lock()
		s.peerIdle = make(map[cluster.NodeID]int)
		s.gossipMu.Unlock()
		s.handoffStage = handoffFlush
		return cluster.ErrHandoffPending
	}
	// 权威读：身份没解析出来的成员也要等，漏掉它就是漏掉它队列里的帧。
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return err
	}
	waiting := 0
	s.gossipMu.Lock()
	for _, m := range members {
		if m.ID == cluster.NodeID(s.mf.NodeID) {
			continue
		}
		// 反方向也要清空：离开成员表之后对端就不再收本节点的帧了，遗嘱还压在
		// 自己队列里的话会跟着消失。
		if s.peerIdle[m.ID] < handoffIdleRounds || s.mesh.Pending(m.ID) != 0 {
			waiting++
		}
	}
	s.gossipMu.Unlock()
	if waiting != 0 {
		s.logHandoff("等待在途转发清空的对端", waiting)
		return cluster.ErrHandoffPending
	}
	return nil
}

// notePeerBacklog 记下对端在一次通告里报告的、发往本节点的积压。
func (s *Server) notePeerBacklog(from cluster.NodeID, backlog int) {
	s.gossipMu.Lock()
	defer s.gossipMu.Unlock()
	if s.peerIdle == nil {
		return // 不在退役，没有人看它。
	}
	if backlog != 0 {
		s.peerIdle[from] = 0
	} else {
		s.peerIdle[from]++
	}
}

// deviceListenersMounted 报告本节点是否接纳过设备。只加入元数据组、从未就绪的
// 成员没有挂过端口，也就没有订阅可移交；它的通告循环同样没有启动，走移交流程
// 只会永远等不到自己那一轮通告。
func (s *Server) deviceListenersMounted() bool {
	s.deviceMu.Lock()
	defer s.deviceMu.Unlock()
	return len(s.listeners) != 0
}

func (s *Server) logHandoff(what string, left int) {
	if line := fmt.Sprint(what, left); line != s.handoffLogged {
		s.handoffLogged = line
		s.log.Info("节点退役："+what, "剩余", left)
	}
}

// beginDeviceDrain 关掉接入而不关 broker。与监听创建共用 deviceMu，
// 排空开始之后不会再有端口被挂上来。
func (s *Server) beginDeviceDrain() error {
	s.deviceMu.Lock()
	defer s.deviceMu.Unlock()
	s.deviceDraining = true
	s.ready.Set(compListeners, false, "节点正在退役，设备接入已停止")
	var first error
	for _, ln := range s.listeners {
		if err := ln.StopAccepting(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// runSubscriptionAdoption 是幸存节点这一侧。
//
// done 记的是「这个分片对这一组退役节点已经扫干净，而且它们都已离开成员表」。
// 排除记录是永久的，不记的话集群只要缩过一次容，此后每秒都要全表扫描。
func (s *Server) runSubscriptionAdoption(ctx context.Context) {
	done := make(map[uint64]string)
	wait := subscriptionAdoptInterval
	last := ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		// contract:allow-time-now 只用来给扫描限速，不参与排序
		start := time.Now()
		err := s.adoptRetiredSubscriptions(ctx, done)
		msg := ""
		if err != nil {
			msg = err.Error()
		}
		if msg != "" && msg != last && ctx.Err() == nil {
			s.log.Warn("接管退役节点的离线订阅未完成，稍后重试", "错误", msg)
		}
		last = msg
		// 退役期间每轮都是一次全表扫描，按上一轮的耗时让出去，免得会话很多
		// 时这个协程把一个核占满。
		wait = max(subscriptionAdoptInterval, time.Since(start))
	}
}

func (s *Server) adoptRetiredSubscriptions(ctx context.Context, done map[uint64]string) error {
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return nil // 布局还没建立，自然也没有退役节点。
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return err
	}
	self := cluster.NodeID(s.mf.NodeID)
	if len(record.ExcludedNodes) == 0 || record.ExcludedNodes[self] || record.FencedNodes[self] != 0 ||
		!s.deviceServiceAllowed() {
		return nil
	}
	key := retiredKey(record.ExcludedNodes)
	leading := make(map[uint64]bool)
	for _, shard := range s.shards.LocalLeadership() {
		if !shard.IsLeader {
			// 换主期间旧结论作废：下一次再当 leader 时重扫一遍。
			delete(done, shard.Shard)
		} else if done[shard.Shard] != key {
			leading[shard.Shard] = true
		}
	}
	if len(leading) == 0 {
		return nil
	}
	// 权威读：成员表回退成配置时会把仍在服务的退役节点当成已离开，进而把
	// 它上面在线的会话改记成离线。
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return err
	}
	present := make(map[cluster.NodeID]bool, len(members))
	for _, m := range members {
		present[m.ID] = true
	}
	for shard := range leading {
		barrier, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := s.shards.LocalLeaderBarrier(barrier, shard)
		cancel()
		if err != nil {
			delete(leading, shard)
		}
	}
	ids, err := s.sessionLocal.OwnedBy(func(clientID string, owner cluster.NodeID) bool {
		return record.ExcludedNodes[owner] && leading[s.shards.ShardOf(clientID)]
	})
	if err != nil {
		return err
	}
	for batch := range slices.Chunk(ids, subscriptionAdoptBatch) {
		if err := s.adoptSubscriptionBatch(ctx, batch, record, present); err != nil {
			return err
		}
	}
	departed := true
	for id := range record.ExcludedNodes {
		departed = departed && !present[id]
	}
	if len(ids) == 0 && departed {
		for shard := range leading {
			done[shard] = key
		}
	}
	return nil
}

func retiredKey(nodes map[cluster.NodeID]bool) string {
	ids := make([]string, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, string(id))
	}
	slices.Sort(ids)
	return strings.Join(ids, "\x00")
}

func (s *Server) adoptSubscriptionBatch(ctx context.Context, ids []string,
	record shardLayoutsRecord, present map[cluster.NodeID]bool,
) error {
	self := cluster.NodeID(s.mf.NodeID)
	adopted := make([]*session.State, 0, len(ids))
	for _, id := range ids {
		st, ok, err := s.sessionLocal.Load(ctx, id)
		if err != nil {
			return err
		}
		if !ok || !record.ExcludedNodes[st.Owner] || st.Expired(s.now()) {
			continue
		}
		// 仍写着"在线"：节点还在成员表里时，这条连接要么正在被它断开，要么
		// 由它补记（OfflineHandedOff）。只有它已经离开（含断电后被围栏移除
		// 的那一种），才能替它下结论。
		if st.DisconnectUnixMs == 0 && present[st.Owner] {
			continue
		}
		if s.brk.AdoptOffline(st) {
			adopted = append(adopted, st)
		}
	}
	if len(adopted) == 0 {
		return nil
	}
	if err := s.waitInterestAnnounced(ctx); err != nil {
		return err
	}
	byID := make(map[string]*session.State, len(adopted))
	order := make([]string, 0, len(adopted))
	for _, st := range adopted {
		byID[st.ClientID] = st
		order = append(order, st.ClientID)
	}
	var mu sync.Mutex
	var firstErr error
	moved := 0
	forEachClient(ctx, order, func(id string) {
		err := s.transferSubscriptionOwner(ctx, byID[id], self)
		mu.Lock()
		defer mu.Unlock()
		if err == nil {
			moved++
		} else if firstErr == nil {
			firstErr = err
		}
	})
	s.log.Info("已接管退役节点的离线订阅", "会话", moved, "本批", len(adopted))
	return firstErr
}

// transferSubscriptionOwner 把归属改成本节点，前提是记录自读取以来没有变过。
//
// 不推高 epoch：这不是一次接管，设备重连时仍以它自己抢到的 epoch 为准。
func (s *Server) transferSubscriptionOwner(ctx context.Context, st *session.State, self cluster.NodeID) error {
	next := *st
	next.Owner = self
	// nil 表示不碰离线队列：移交期间发布者还在往里追加。
	next.Queued = nil
	if next.DisconnectUnixMs == 0 {
		// 不补这个时刻，会话过期就永远不会开始计时。
		next.DisconnectUnixMs = s.now()
	}
	err := s.sessions.SaveResumed(ctx, &next, st, cluster.ZeroEpoch)
	if !errors.Is(err, session.ErrCheckpointChanged) {
		return err // 成功，或结果不确定：后者保留路由，下一轮按记录重判。
	}
	cur, ok, lerr := s.sessions.Load(ctx, st.ClientID)
	if lerr != nil {
		return lerr
	}
	if !ok || cur.Owner != self {
		s.brk.DropOffline(st.ClientID)
	}
	return nil
}

// waitInterestAnnounced 等到一轮**在此刻之后才开始**的通告送达全部对端。
// 正在进行的那一轮可能在装路由之前就取走了过滤器快照，不能算数。
func (s *Server) waitInterestAnnounced(ctx context.Context) error {
	after := s.interestRound.Load()
	ctx, cancel := context.WithTimeout(ctx, subscriptionInterestTimeout)
	defer cancel()
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for s.interestAnnounced.Load() <= after {
		select {
		case <-ctx.Done():
			return errors.New("server: 订阅兴趣尚未送达全部对端")
		case <-t.C:
		}
	}
	return nil
}

func forEachClient(ctx context.Context, ids []string, fn func(string)) {
	work := make(chan string)
	var wg sync.WaitGroup
	for range min(subscriptionHandoffWorkers, len(ids)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range work {
				fn(id)
			}
		}()
	}
	defer wg.Wait()
	defer close(work)
	for _, id := range ids {
		select {
		case work <- id:
		case <-ctx.Done():
			return
		}
	}
}
