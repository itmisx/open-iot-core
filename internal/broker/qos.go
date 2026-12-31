package broker

import (
	"errors"
	"time"

	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/router"
	"github.com/itmisx/open-iot-core/internal/session"
)

// 重试间隔与放弃时限（PRD MQTT-033、MQTT-111）。
//
// 首次间隔规范没有写死。这里取 1 秒再翻倍，上限 960 秒。放弃从首次
// 发出起算，不从最后一次重试起算：否则一个一直不应答的客户端会让
// 这条消息和它占的额度永远留在窗口里。
const (
	retryInitial  = time.Second
	retryMax      = 960 * time.Second
	retryBudgetV3 = time.Hour
	retryBudgetV5 = 16 * time.Minute
)

func retryDelay(retries uint16) time.Duration {
	d := retryInitial
	for i := uint16(0); i < retries && d < retryMax; i++ {
		d *= 2
	}
	if d > retryMax {
		return retryMax
	}
	return d
}

// inflightDeadline 是放弃这条消息的时刻。消息自己的过期更早就用那个。
func (c *conn) inflightDeadline(msgExpiry int64) int64 {
	budget := retryBudgetV3
	if c.ver == packet.V5 {
		budget = retryBudgetV5
	}
	deadline := c.b.opt.Now() + budget.Milliseconds()
	if msgExpiry != 0 && msgExpiry < deadline {
		return msgExpiry
	}
	return deadline
}

// trackAndSend 发出一条出站 PUBLISH。
//
// QoS 0 不占窗口。QoS 1/2 先占出站在途额度再分配报文标识：占不上就留在
// 会话队列里，等一次确认腾出空位，而不是丢掉或超出窗口发出去。
func (c *conn) trackAndSend(out *packet.Publish, src *router.Message, subIDs []uint32) error {
	if out.QoS == packet.QoS0 {
		return c.sendForeign(out)
	}
	c.retryState().deliveryMu.Lock()
	defer c.retryState().deliveryMu.Unlock()
	return c.trackAndSendLocked(out, src, subIDs)
}

func (c *conn) trackAndSendLocked(out *packet.Publish, src *router.Message, subIDs []uint32) error {
	if out.QoS == packet.QoS0 {
		return c.sendForeign(out)
	}
	if c.rt == nil || c.closedRC.Load() != 0 || (c.clientID() != "" && c.b.lookup(c.clientID()) != c) {
		return session.ErrDetached
	}
	out.PacketID = c.allocPacketID()
	if !c.reserveSendSlot(out.PacketID) {
		if src != nil {
			return c.pushQueued(src, uint8(out.QoS), subIDs, out.Retain)
		}
		return session.ErrQueuedFull
	}
	if !c.b.opt.Limiter.Acquire(quota.OutboundInflight, c.clientID(), 1) {
		c.releaseSendSlot(out.PacketID)
		c.b.outboundInflightQueued.Add(1)
		if src != nil {
			return c.pushQueued(src, uint8(out.QoS), subIDs, out.Retain)
		}
		return session.ErrQueuedFull
	}
	st := session.AwaitPuback
	if out.QoS == packet.QoS2 {
		st = session.AwaitPubrec
	}
	var expiry int64
	if src != nil {
		expiry = src.ExpiryUnixMs
	}
	m := session.InflightMsg{PacketID: out.PacketID, QoS: uint8(out.QoS), State: st,
		Topic: string(out.Topic), Payload: out.Payload, Props: out.Props.AppendTo(nil),
		Retain: out.Retain, ExpiryUnixMs: c.inflightDeadline(expiry)}
	if err := c.rt.AddInflight(c.epoch, m); err != nil {
		c.b.outboundInflightFailed.Add(1)
		c.releaseSendSlot(out.PacketID)
		c.releaseInflightQuota(1)
		return err
	}
	// Durable sessions checkpoint before exposing a packet to the peer.
	if err := c.checkpointLocked(); err != nil {
		c.undoInflight(m.PacketID)
		return err
	}
	if c.closedRC.Load() != 0 || (c.clientID() != "" && c.b.lookup(c.clientID()) != c) {
		return session.ErrDetached
	}
	if err := c.sendForeign(out); err != nil {
		c.b.outboundEnqueueFailed.Add(1)
		if errors.Is(err, errPeerPacketTooLarge) {
			c.undoInflight(m.PacketID)
			return nil
		}
		// A durable inflight record remains recoverable even if the socket closes.
		if c.persistSession {
			return nil
		}
		return err
	}
	if c.closedRC.Load() == 0 {
		c.armRetry(m.PacketID)
	}
	return nil
}

func (c *conn) pushQueued(msg *router.Message, qos uint8, subIDs []uint32, retain bool) error {
	if c.rt == nil {
		return session.ErrDetached
	}
	before := c.rt.QueuedSnapshot()
	err := c.rt.PushQueuedBounded(c.epoch, session.QueuedMsg{QoS: qos, Retain: retain,
		Topic: msg.Topic, Payload: msg.Payload, Props: msg.Props, SubIDs: subIDs,
		ExpiryUnixMs: msg.ExpiryUnixMs}, c.b.opt.Limiter.Limit(quota.QueuedPerSession))
	if err != nil {
		c.emitQuota(quota.QueuedPerSession, c.clientID())
		return err
	}
	if err := c.saveCheckpointLocked(true); err != nil {
		// A rejected append must not be written by a subsequent ordinary checkpoint.
		if restoreErr := c.rt.ReplaceQueued(c.epoch, before); restoreErr != nil {
			c.retryState().preserveCheckpoint = true
		}
		return err
	}
	return nil
}

// redeliverInflight 按原来的报文标识、带 DUP 重投未确认的出站消息。
//
// 同一进程里额度还占着，不能再占一次。进程重启后计数器是空的，
// 重投之前先补上差额。已经过了放弃时刻的直接丢掉并归还。
func (c *conn) redeliverInflight() {
	c.retryState().deliveryMu.Lock()
	defer c.retryState().deliveryMu.Unlock()
	if c.rt == nil {
		return
	}
	c.dropExpiredInflight()
	live := c.rt.InflightSnapshot()
	c.seedPacketIDs(live)
	if len(live) == 0 {
		return
	}
	for _, m := range live {
		if c.closedRC.Load() != 0 {
			return
		}
		// A preceding packet may have been discarded (Maximum Packet Size),
		// freeing its quota without an ACK. Use actual occupancy, not an index.
		retry := c.retryState()
		retry.flowMu.Lock()
		sentCount := len(retry.sent)
		alreadySent := retry.sent[m.PacketID]
		retry.flowMu.Unlock()
		if alreadySent {
			continue
		}
		if c.outboundBacklogged() {
			retry.pending.Store(true)
			return
		}
		// 占到的那一份额度必须与「真的发出去了」一一对应。
		//
		// 下面两处失败都会跳过这一条，而额度是按 clientId 计的：漏还一份
		// 就跨连接存活（persist 只按在途表长度归还，而泄漏的那份没有对应
		// 表项）。outboundHeld 读的就是这个计数，于是泄漏越多越早判「窗口
		// 已满」，队列排空被永久卡住。触发场景正是这个函数存在的理由——
		// 重连时 Receive Maximum 小于已持久化的在途条数，reserveSendSlot
		// 必然失败。
		acquired := false
		if int64(sentCount) >= c.outboundHeld() {
			if c.acquireDeficit(1) == 0 {
				retry.pending.Store(true)
				return
			}
			acquired = true
		}
		cur, ok := c.rt.InflightByID(m.PacketID)
		if !ok {
			if acquired {
				c.releaseInflightQuota(1)
			}
			continue
		}
		if !c.reserveSendSlot(cur.PacketID) {
			if acquired {
				c.releaseInflightQuota(1)
			}
			c.retryState().pending.Store(true)
			continue
		}
		cur.Dup = true
		c.resend(cur)
		_ = c.rt.NoteRetry(c.epoch, cur.PacketID)
		c.armRetry(cur.PacketID)
	}
}

func (c *conn) dropExpiredInflight() {
	now := c.b.opt.Now()
	for _, m := range c.rt.InflightSnapshot() {
		if m.ExpiryUnixMs == 0 || now < m.ExpiryUnixMs {
			continue
		}
		if c.rt.RemoveInflight(c.epoch, m.PacketID) {
			c.clearRetry(m.PacketID)
			c.releaseSendSlot(m.PacketID)
			c.releaseInflightQuota(1)
		}
	}
}

func (c *conn) resend(m session.InflightMsg) {
	if m.State == session.AwaitPubcomp {
		_ = c.sendForeign(&packet.Ack{Kind: packet.PUBREL, PacketID: m.PacketID})
		return
	}
	p := &packet.Publish{
		Dup:      true,
		QoS:      packet.QoS(m.QoS),
		PacketID: m.PacketID,
		Topic:    []byte(m.Topic),
		Payload:  m.Payload,
		Retain:   m.Retain,
	}
	applyForwardProps(&p.Props, m.Props)
	if err := c.sendForeign(p); errors.Is(err, errPeerPacketTooLarge) {
		c.undoInflight(m.PacketID)
	}
}

func (c *conn) onRetry(id uint16) {
	c.retryState().deliveryMu.Lock()
	expired := c.retryInflightLocked(id)
	c.retryState().deliveryMu.Unlock()
	if expired {
		c.resumePendingInflight()
		c.promoteQueued()
	}
}

func (c *conn) retryInflightLocked(id uint16) bool {
	if c.closedRC.Load() != 0 || c.b.lookup(c.clientID()) != c {
		return false
	}
	m, ok := c.rt.InflightByID(id)
	if !ok {
		return false
	}
	now := c.b.opt.Now()
	if m.ExpiryUnixMs != 0 && now >= m.ExpiryUnixMs {
		c.undoInflight(id)
		return true
	}
	if c.outboundBacklogged() {
		// 前面的还没写出去，再塞一份既不会更早到达，又会灌满队列而把设备
		// 当慢订阅者断开（MQTT-168）。这次不算重传，按原间隔再来；真的不收
		// 数据的连接由写超时断开。
		c.armRetry(id)
		return false
	}
	m.Dup = true
	c.resend(m)
	_ = c.rt.NoteRetry(c.epoch, id)
	c.armRetry(id)
	return false
}

func (c *conn) armRetry(id uint16) {
	if c.closedRC.Load() != 0 || c.rt == nil {
		return
	}
	m, ok := c.rt.InflightByID(id)
	if !ok {
		return
	}
	delay := retryDelay(m.Retries)
	now := c.b.opt.Now()
	if m.ExpiryUnixMs != 0 {
		remain := time.Duration(m.ExpiryUnixMs-now) * time.Millisecond
		if remain < delay {
			delay = remain
		}
		if delay < 0 {
			delay = 0
		}
	}
	stop := c.b.opt.AfterFunc(delay, func() { c.onRetry(id) })
	retry := c.retryState()
	retry.mu.Lock()
	defer retry.mu.Unlock()
	if c.closedRC.Load() != 0 {
		stop()
		return
	}
	if retry.stops == nil {
		retry.stops = make(map[uint16]func() bool)
	}
	if prev := retry.stops[id]; prev != nil {
		prev()
	}
	retry.stops[id] = stop
}

func (c *conn) clearRetry(id uint16) {
	retry := c.retry.Load()
	if retry == nil {
		return
	}
	retry.mu.Lock()
	stop := retry.stops[id]
	delete(retry.stops, id)
	retry.mu.Unlock()
	if stop != nil {
		stop()
	}
}

func (c *conn) stopRetries() {
	retry := c.retry.Load()
	if retry == nil {
		return
	}
	retry.mu.Lock()
	stops := retry.stops
	retry.stops = nil
	retry.mu.Unlock()
	for _, stop := range stops {
		stop()
	}
}

func (c *conn) undoInflight(id uint16) {
	c.clearRetry(id)
	c.releaseSendSlot(id)
	if c.rt != nil && c.rt.RemoveInflight(c.epoch, id) {
		c.releaseInflightQuota(1)
	}
}

// promoteQueued 在一次确认腾出窗口后发出队列里的下一条。
//
// 返回值说的是「这一轮里有没有成功落过检查点」。确认路径据它决定要不要
// 再写一次（MQTT-162）：会话写入是整份状态，所以这里任意一次成功检查点的
// 快照都已经包含调用方刚做的那次移除。判据只认本协程在持锁期间的增量，
// 理由见 connRetryState.checkpoints。
func (c *conn) promoteQueued() bool {
	c.retryState().deliveryMu.Lock()
	defer c.retryState().deliveryMu.Unlock()
	if c.rt == nil {
		return false
	}
	before := c.retryState().checkpoints
	c.promoteQueuedLocked()
	return c.retryState().checkpoints != before
}

// promoteQueuedLocked 是循环本体，拆出来只为让上面那个计数在唯一一处
// 收口——循环里有五个 return，逐个改成带返回值极易漏掉一个，而漏掉的
// 后果是确认路径少写一次（静默少一次持久化）。
func (c *conn) promoteQueuedLocked() {
	for {
		if c.queueDrainBlocked() {
			return
		}
		m, ok := c.rt.PopQueued(c.epoch)
		if !ok {
			return
		}
		if m.ExpiryUnixMs != 0 && c.b.opt.Now() >= m.ExpiryUnixMs {
			continue
		}
		err := c.deliverLocked(&router.Message{
			Topic:        m.Topic,
			Payload:      m.Payload,
			Props:        m.Props,
			QoS:          m.QoS,
			Retain:       m.Retain,
			ExpiryUnixMs: m.ExpiryUnixMs,
		}, router.SubRef{ClientID: c.clientID(), QoS: m.QoS, RetainAsPub: true}, m.SubIDs)
		if err != nil {
			// 把队首放回去，断开清理才不会把「少了这一条」的队列落盘。
			remaining := c.rt.QueuedSnapshot()
			if restoreErr := c.rt.ReplaceQueued(c.epoch, append([]session.QueuedMsg{m}, remaining...)); restoreErr != nil {
				c.retryState().preserveCheckpoint = true
				c.emitPersistenceFailure(restoreErr)
			}
			// 窗口/队列/出站满都只是背压：停下这一轮，等下一次确认再推，
			// 不要断开连接。断开的判据是**存储写不进去**。
			if errors.Is(err, session.ErrQueuedFull) || errors.Is(err, session.ErrOutboundFull) ||
				errors.Is(err, session.ErrDetached) {
				return
			}
			c.storageFailure(err)
			return
		}
		if m.QoS == 0 {
			if err := c.checkpointLocked(); err != nil {
				c.storageFailure(err)
				return
			}
		}

	}
}

// seedPacketIDs 把分配器抬到在途表里最大的标识之上。
func (c *conn) seedPacketIDs(msgs []session.InflightMsg) {
	var max uint32
	for _, m := range msgs {
		if uint32(m.PacketID) > max {
			max = uint32(m.PacketID)
		}
	}
	if max == 0 {
		return
	}
	next := &c.retryState().nextPacketID
	for {
		cur := next.Load()
		if cur >= max || next.CompareAndSwap(cur, max) {
			return
		}
	}
}

func (c *conn) outboundHeld() int64 {
	return c.heldQuota(quota.OutboundInflight)
}

func (c *conn) acquireDeficit(n int) int {
	if n <= 0 {
		return 0
	}
	if c.b.opt.Limiter.Acquire(quota.OutboundInflight, c.clientID(), n) {
		return n
	}
	got := 0
	for i := 0; i < n; i++ {
		if !c.b.opt.Limiter.Acquire(quota.OutboundInflight, c.clientID(), 1) {
			break
		}
		got++
	}
	return got
}

func (c *conn) releaseInflightQuota(n int) {
	if n <= 0 {
		return
	}
	c.b.opt.Limiter.Release(quota.OutboundInflight, c.clientID(), n)
}
