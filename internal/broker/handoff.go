package broker

import (
	"context"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/router"
	"github.com/itmisx/open-iot-core/internal/session"
)

// 节点退役时的离线订阅移交（CLU-312）。
//
// 离线入队靠的是**接入节点内存里的那条订阅**：会话与队列跨节点复制，路由表
// 不复制。于是把一个节点缩掉，等于把最后一次连在它上面的离线设备全部从
// 路由里抹去——之后发给它们的 QoS 1 既不报错也不入队，设备重连时会话还在、
// 消息却少了一段。数据副本迁得再完整也盖不住这个。
//
// 退役因此分两段：先断连接但继续替离线设备收消息（Drain），等幸存节点把
// 订阅接过去（AdoptOffline）之后才真正 Close。

// Drain 停止接纳设备并断开全部在线连接，但**不停止投递**：离线订阅仍在本节点
// 的路由表里，匹配的消息照常进离线队列。返回仍未退干净的连接数。
//
// 幂等，且必须能重复调用：一条连接可能在置位之前就过了 Serve 的检查、在遍历
// 索引之后才登记，只断一轮会把它漏在里面。调用方重试到返回 0 为止。
func (b *Broker) Drain() int64 {
	b.draining.Store(true)
	for _, c := range b.allConns() {
		c.evict(reason.ServerShuttingDown, cluster.EvictAdministrative)
	}
	return b.conns.Load()
}

// OfflineClients 返回路由表里有订阅、而本节点此刻没有连接的 clientId。
//
// 控制台的测试客户端也占路由却没有连接对象，它们不是设备会话，要排除：
// 算进来的话开着一个控制台页面就能让退役永远完不成。
func (b *Broker) OfflineClients() []string {
	ids := b.opt.Router.Clients()
	out := ids[:0]
	for _, id := range ids {
		if b.lookup(id) != nil || b.isTap(id) {
			continue
		}
		out = append(out, id)
	}
	return out
}

func (b *Broker) isTap(id string) bool {
	b.tapMu.RLock()
	defer b.tapMu.RUnlock()
	_, ok := b.taps[id]
	return ok
}

// AdoptOffline 把一条离线持久会话的订阅装进本节点的路由表。
//
// 返回 false 表示设备此刻就连在本节点上：路由由那条连接自己维护，拿一份
// 可能已经过时的记录去改它，会把设备刚退订的主题又装回来。
//
// 判定与安装必须在同一把索引锁里：分开的话设备可能恰好在两步之间连上来并
// 完成 clean start 的清理，随后被这里装回一批没人认领的旧订阅。
func (b *Broker) AdoptOffline(st *session.State) bool {
	shard := b.clientShard(st.ClientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if shard.items[st.ClientID] != nil {
		return false
	}
	b.installRoutes(st)
	return true
}

// DropOffline 撤回一次没有成立的接管（设备已在别处上线，或会话已被删除）。
// 不撤的话那几条订阅成了孤儿，连同它们占的全局额度一起留到进程结束。
func (b *Broker) DropOffline(clientID string) {
	shard := b.clientShard(clientID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if shard.items[clientID] != nil {
		return
	}
	b.opt.Limiter.Release(quota.Subscriptions, "", b.opt.Router.RemoveClient(clientID))
}

// installRoutes 把会话记录里的订阅装进路由表，重连恢复与离线接管共用。
//
// 全局额度按"这一条是不是真的要往路由表里新加"来占。
//
// 常见情形是不占：持久会话断开期间订阅一直留在路由表里，额度也从未归还，
// 重放只是就地替换。但有三种情形是真的要新加：① 节点重启：路由表是内存的，
// 恢复出来的持久会话重放时路由表是空的，不占就永久少记；② 接管一个清洁
// 会话：它的 persist 已经把订阅从路由表摘掉并归还了额度，而接过来的运行时
// 状态里还有；③ 接管退役节点的离线订阅。三种都只能问路由表，问会话会给出
// 相反的答案。
//
// 额度不足时仍然安装，三种情形一视同仁：这些订阅早已被接纳过，在这里拒绝
// 等于静默丢掉设备已经拿到 SUBACK 的订阅。
func (b *Broker) installRoutes(st *session.State) {
	for _, s := range st.Subscriptions {
		filter := s.Filter
		if s.Share != "" {
			filter = "$share/" + s.Share + "/" + s.Filter
		}
		if !b.opt.Router.Has(st.ClientID, filter) {
			b.opt.Limiter.Acquire(quota.Subscriptions, "", 1)
		}
		_ = b.opt.Router.Subscribe(router.Subscription{
			ClientID:       st.ClientID,
			Filter:         filter,
			QoS:            s.QoS,
			NoLocal:        s.NoLocal,
			RetainAsPub:    s.RetainAsPub,
			RetainHandling: s.RetainHandling,
			ID:             s.ID,
			Persistent:     st.ExpiryInterval > 0,
		})
	}
}

// OfflineHandedOff 报告一条离线会话是否已不再需要本节点替它收消息。
//
// 判据是**复制记录里的归属**，不是接管方的一句应答：接管方在改归属之前已经
// 装好路由并把兴趣通告给了全部对端，所以看到归属变了就等于看到那两件事都
// 做完了，而且这个结论不随接管方重启或分片换主而失效。
func (b *Broker) OfflineHandedOff(ctx context.Context, clientID string) (bool, error) {
	st, ok, err := b.opt.Sessions.Load(ctx, clientID)
	if err != nil {
		return false, err
	}
	now := b.opt.Now()
	if !ok || st.Owner != b.opt.Node || st.ExpiryInterval == 0 || st.Expired(now) {
		return true, nil
	}
	if st.DisconnectUnixMs == 0 && b.lookup(clientID) == nil {
		// 断开那一次落盘失败过，记录还写着"在线"。接管方不会去碰一条在线
		// 会话，于是两边会永远互等；连接确实已经不在，由本节点补记。
		return false, b.opt.Sessions.MarkDisconnected(clientID, st.Epoch, now)
	}
	return false, nil
}
