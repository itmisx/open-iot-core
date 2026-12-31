package broker

import (
	"context"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/session"
)

// enterSessionWrite 确认本连接仍是客户端索引里那一条，并占住它的
// 会话写入门。返回 false 表示已被接管，调用方不得再碰共享状态。
//
// 为什么索引读锁里只做判定、不做写入：集群下一次会话写是一轮共识，
// 而 RWMutex 一旦有写者排队就会挡住后续读者——register 等写锁的那段
// 时间里，同分片的 b.lookup 全部停住，而 lookup 在 deliverTo 上，是
// 消息投递热路径。于是一次共识往返（或 ShardOwnership.Release 的一次
// 跨节点转发）会变成这个分片上所有设备的投递停摆。
//
// 排序因此由「门」而不是索引锁给出：判定与占门在同一次读锁内完成，
// 所以任何通过了判定的写入都在 register 拿到写锁**之前**占住了门；
// 索引切换之后再来的写入判定失败，根本不占门。新连接只要在真正需要
// 排序的那一处（删除旧持久记录之前）调用 drainSessionWrites 等门空出
// 来，迟到的 Save 就不会复活一条已经删掉的记录（MQTT-142）。
//
// inLock 在索引读锁**内**执行，留给那些必须与接管保持原子的记账——
// 路由表与额度没有 epoch 围栏，放到锁外做，被抢占的旧连接就会把新连接
// 刚装进去的订阅一起删掉（MQTT-148）。所以这里的分界不是「锁内只做
// 判定」，而是**锁内只做内存记账、I/O 一律在锁外**：这把锁上有投递热
// 路径的读者（deliverTo 的 b.lookup），压一轮共识在上面才是那个真问题。
// inLock 里不得有任何 I/O。
func (c *conn) enterSessionWrite(inLock func()) bool {
	clients := c.b.clientShard(c.clientID())
	clients.mu.RLock()
	defer clients.mu.RUnlock()
	if clients.items[c.clientID()] != c {
		return false
	}
	if inLock != nil {
		inLock()
	}
	c.retryState().sessionWriteMu.Lock()
	return true
}

func (c *conn) exitSessionWrite() {
	c.retryState().sessionWriteMu.Unlock()
}

// drainSessionWrites 等这条连接的在途会话写入跑完。
//
// 只在索引已经指向别人之后调用：此后不会再有新的写入占门，所以
// 「拿到门」即是排空。sidecar 为 nil 表示这条连接从未写过会话——
// 占门与 sidecar 的分配都在索引读锁里完成，而本函数在 register 的
// 写锁之后，所以这个判断不会把一次在途写入看漏。
func (c *conn) drainSessionWrites() {
	s := c.retry.Load()
	if s == nil {
		return
	}
	// 门不保护任何状态，所以这段临界区**刻意是空的**：要的只是「拿到
	// 它」这个事实本身，也就是在途写入已经跑完。
	s.sessionWriteMu.Lock()
	s.sessionWriteMu.Unlock() //nolint:staticcheck // SA2001：空临界区即本意
}

// checkpoint 在确认之前把持久会话的协议状态落盘。
//
// 在线积压写进 PendingQueued，与可被其他发布协程并发追加的离线 Queued 分开
// （见 session.State.PendingQueued 的说明）。非持久会话在这里是空操作——它
// 的状态只活在运行时与本地路由表里，不产生任何复制写入（CLU-128）。
func (c *conn) checkpoint() error {
	if !c.persistSession {
		return nil
	}
	c.retryState().deliveryMu.Lock()
	defer c.retryState().deliveryMu.Unlock()
	return c.checkpointLocked()
}

func (c *conn) checkpointLocked() error {
	return c.saveCheckpointLocked(false)
}

func (c *conn) saveCheckpointLocked(bounded bool) error {
	if c.retryState().preserveCheckpoint {
		return session.ErrDetached
	}
	if !c.persistSession {
		return nil
	}
	if !c.enterSessionWrite(nil) {
		return cluster.ErrStaleEpoch
	}
	defer c.exitSessionWrite()
	st := c.rt.CloneState()
	st.PendingQueued = st.Queued
	st.Queued = nil
	var err error
	if bounded {
		err = c.b.opt.Sessions.SaveQueuedBounded(context.Background(), st,
			c.b.opt.Limiter.Limit(quota.QueuedPerSession))
	} else {
		err = c.b.opt.Sessions.Save(context.Background(), st)
	}
	if err == nil {
		// 落盘成功才计数（MQTT-162）。计数是「这一刻的整份状态已经持久」
		// 的唯一凭据，失败也加的话，确认路径会据此跳过它自己那次写，而
		// 那次移除就谁都没落盘了。
		c.retryState().checkpoints++
	}
	return err
}

// acceptInbound 把「登记这条入站 QoS 2」与「它的检查点」放进同一个临界区，
// 与本地接管串行。
//
// 路由放在释放 deliveryMu **之后**做：这条消息可能投给本客户端自己，而
// deliverLocked 要取同一把锁。
func (c *conn) acceptInbound(id uint16, msg session.QueuedMsg) (bool, error) {
	c.retryState().deliveryMu.Lock()
	defer c.retryState().deliveryMu.Unlock()
	if c.closedRC.Load() != 0 || c.b.lookup(c.clientID()) != c {
		return false, session.ErrDetached
	}
	added, err := c.rt.AddPendingInbound(c.epoch, id, msg)
	if err != nil || !added {
		return added, err
	}
	if err := c.checkpointLocked(); err != nil {
		c.rt.RemoveInbound(c.epoch, id)
		return false, err
	}
	return true, nil
}

// dropInbound 撤掉一条入站 QoS 2 去重记录并归还它的额度。
//
// 用在「已经登记、但这一次要以错误码结束握手」的路径上：带错误码的
// PUBREC 意味着客户端丢弃这条消息并**释放报文标识**（MQTT-4.3.3），
// 此后它可以把同一个标识用在别的消息上。记录留着会把那条新消息误判
// 成重发，而它占的那份额度再没有人归还——PUBREL 不会来了。
func (c *conn) dropInbound(id uint16) {
	if !c.rt.RemoveInbound(c.epoch, id) {
		return
	}
	c.releaseInboundQuota(1)
	// 落盘失败不改变本次拒绝：记录已经不在内存里，盘上那条最坏的后果
	// 是重连后多做一次去重判定，由下一次 checkpoint 或会话过期收走。
	_ = c.checkpoint()
}

func (c *conn) releaseInboundQuota(n int) {
	if n <= 0 {
		return
	}
	c.b.opt.Limiter.Release(quota.InboundInflight, c.clientID(), n)
}

// seedInboundQuota 为从存储恢复的去重记录补上入站额度（QTA-020）。
//
// 与 redeliverInflight 补出站差额同一个形状：进程重启后计数器是空的，
// 而记录在盘上。按差额补而不是按条数补——同一节点上接管时，被抢占的
// 那条连接还占着这些额度，再占一遍就永远多出一份。
//
// 与出站的区别是**占不上也不丢记录**：丢一条去重记录的后果是一条
// QoS 2 消息被投第二遍（重复执行平台请求），比超出配额一点更糟。
// 所以这里是尽力而为，真正的上限由 handlePublish 在入口处把住。
func (c *conn) seedInboundQuota() {
	if c.rt == nil {
		return
	}
	// 直接读 State 不加运行时锁：入站去重表只由本连接的读协程改动，
	// 而这里就在那条协程上（接管取对方的那份走的是 InboundSnapshot）。
	records := len(c.rt.State().InboundUnacked)
	deficit := records - int(c.heldQuota(quota.InboundInflight))
	for i := 0; i < deficit; i++ {
		if !c.b.opt.Limiter.Acquire(quota.InboundInflight, c.clientID(), 1) {
			return
		}
	}
}

// heldQuota 读某个计数型配额在本 clientId 上的当前占用。
// Limiter 不提供该能力时返回 0（与 outboundHeld 同一处理）。
func (c *conn) heldQuota(id quota.ID) int64 {
	q, ok := c.b.opt.Limiter.(interface {
		Current(quota.ID, string) int64
	})
	if !ok {
		return 0
	}
	return q.Current(id, c.clientID())
}

// reserveSendSlot 在连接级窗口中原子占位。不能用先数 Inflight 再追加的
// 方式：多个发布者会并发投递给同一个订阅者。
func (c *conn) reserveSendSlot(id uint16) bool {
	s := c.retryState()
	s.flowMu.Lock()
	defer s.flowMu.Unlock()
	if s.sent[id] {
		return true
	}
	// 没声明 Receive Maximum 时上限是报文标识空间本身（MQTT-3.1.2.11）。
	limit := 65535
	if c.ver == packet.V5 && c.rt != nil {
		if n := c.rt.State().Props.ReceiveMaximum; n != 0 {
			limit = int(n)
		}
	}
	if len(s.sent) >= limit {
		return false
	}
	// map 到这里才建：只发 QoS 0 的连接永远走不到这一步，而 sidecar 本身
	// 已经为别的用途分配了。nil map 的读与 len 都是合法的，所以上面两处
	// 不必先建表。
	if s.sent == nil {
		s.sent = make(map[uint16]bool)
	}
	s.sent[id] = true
	return true
}

func (c *conn) releaseSendSlot(id uint16) {
	if s := c.retry.Load(); s != nil {
		s.flowMu.Lock()
		delete(s.sent, id)
		s.flowMu.Unlock()
	}
}

// 重连后的窗口可能小于保存的在途数。确认腾出位置后优先重投旧消息，
// 不能为了满足新窗口删除尚未确认的持久记录。
//
// 这里刻意不调 NoteRetry（redeliverInflight 对它真发出去的那些是调的）：
// 本函数补发的是当时因窗口没位置而**没发出去**的那几条，所以这一次是"该
// 发的终于发了"，不是一次超时重投。记成重试的后果是 armRetry 的退避白白
// 跳一级（它只看 Retries），而放弃时刻是绝对值、不受影响。
func (c *conn) resumePendingInflight() {
	c.retryState().deliveryMu.Lock()
	defer c.retryState().deliveryMu.Unlock()
	if c.rt == nil {
		return
	}
	s := c.retryState()
	if !s.pending.Swap(false) {
		return
	}
	for _, m := range c.rt.InflightSnapshot() {
		s.flowMu.Lock()
		sent := s.sent[m.PacketID]
		sentCount := len(s.sent)
		s.flowMu.Unlock()
		if sent {
			continue
		}
		if m.ExpiryUnixMs != 0 && c.b.opt.Now() >= m.ExpiryUnixMs {
			c.undoInflight(m.PacketID)
			continue
		}
		if c.outboundBacklogged() {
			s.pending.Store(true)
			return
		}
		// 占到的额度要与「真的发出去了」一一对应，理由与判据见
		// redeliverInflight 里同一处的说明。
		acquired := false
		if int64(sentCount) >= c.outboundHeld() {
			if c.acquireDeficit(1) == 0 {
				s.pending.Store(true)
				return
			}
			acquired = true
		}
		if !c.reserveSendSlot(m.PacketID) {
			if acquired {
				c.releaseInflightQuota(1)
			}
			s.pending.Store(true)
			return
		}
		c.resend(m)
		c.armRetry(m.PacketID)
	}
}

// queueDrainBlocked 报告现在是否应当停止把待发队列推向出站队列。
//
// 两类停止条件，区别在**谁来解开它**：
//
//   - 接收窗口与在途额度（sendWindowFull）：由确认解开，而确认一定会来
//     ——窗口满就意味着有消息正在等确认。停在这里是安全的。
//   - 出站队列积压：由写出池解开，而写出池只给连接发信号、不代它做事
//     （ARCH-073），没有任何回调会把 promoteQueued 再叫起来。所以这一条
//     只在**在途表非空**时才算停止条件：那时确认与重传定时器都会把队列
//     再推一次。在途表为空还硬停就是停死——队列一直压到下次重连（persist
//     把它写回盘上，消息不丢，但要等重连）。门禁的 cover 那一轮正是这样
//     红的，而同一份代码的 -race 那一轮跑赢了这个竞态：插桩一慢，CONNACK
//     就还在出站队列里占着位置，于是补发一条没发出去就停死了。
//
// 为什么积压要算一条停止条件：出站队列满时 broker 按慢订阅者驱逐
// （MQTT-035），而这里的"慢"是补发自己灌出来的——离线队列上限 100
// （QTA-111），出站队列默认只有 32 深，窗口一旦失效（客户端不声明
// Receive Maximum 且 outbound_inflight 配成 0）就正好撞上。
func (c *conn) queueDrainBlocked() bool {
	if c.rt.OutboundLen() >= c.b.opt.OutboundBuffer && c.rt.InflightLen() > 0 {
		return true
	}
	// 在途表里还有没补发完的就不推新的，否则新消息会排到旧消息前面。
	if s := c.retryState(); s.pending.Load() && s.anySent() {
		return true
	}
	return c.sendWindowFull()
}

// outboundBacklogged 报告重发在途消息时是否应当先停下。
//
// 与 queueDrainBlocked 同一个理由，也同样要求**已经发出过**至少一条：停下之后
// 靠它的确认把剩下的叫起来，一条都没发出去就停等于停死。
func (c *conn) outboundBacklogged() bool {
	return c.rt.OutboundLen() >= c.b.opt.OutboundBuffer && c.retryState().anySent()
}

func (s *connRetryState) anySent() bool {
	s.flowMu.Lock()
	defer s.flowMu.Unlock()
	return len(s.sent) > 0
}

// sendWindowFull 只管接收窗口与在途额度这两条由确认解开的判据。
// 出站队列积压不在其中，理由见 queueDrainBlocked。
func (c *conn) sendWindowFull() bool {
	s := c.retryState()
	s.flowMu.Lock()
	defer s.flowMu.Unlock()
	if n := c.rt.State().Props.ReceiveMaximum; c.ver == packet.V5 && n != 0 && len(s.sent) >= int(n) {
		return true
	}
	limit := c.b.opt.Limiter.Limit(quota.OutboundInflight)
	return limit > 0 && c.outboundHeld() >= int64(limit)
}
