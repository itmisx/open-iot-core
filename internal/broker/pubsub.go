package broker

import (
	"context"
	"errors"
	"time"

	"github.com/itmisx/open-iot-core/internal/authz"
	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/mqtt/topic"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/router"
	"github.com/itmisx/open-iot-core/internal/session"
)

// handleSubscribe 处理 SUBSCRIBE。
//
// 每个过滤器独立鉴权并独立返回一个原因码：部分失败是正常情形，
// 不能因为一条被拒就整包失败。
func (c *conn) handleSubscribe(sp *packet.Subscribe) error {
	ctx := context.Background()
	if !c.b.opt.Limiter.Within(quota.SubsPerRequest, len(sp.Filters)) {
		c.close(reason.QuotaExceeded, cluster.EvictAdministrative)
		return reason.Errorf(reason.QuotaExceeded, "单次订阅数超限")
	}
	if !c.b.opt.Limiter.AllowGlobal(ctx, quota.SubscribeRate, "", len(sp.Filters)) {
		c.close(reason.QuotaExceeded, cluster.EvictAdministrative)
		return reason.Errorf(reason.QuotaExceeded, "订阅速率超限")
	}

	ack := &packet.Suback{PacketID: sp.PacketID, Codes: make([]reason.Code, 0, len(sp.Filters))}
	granted := make([]router.Subscription, 0, len(sp.Filters))

	for _, f := range sp.Filters {
		filter := string(f.Filter)
		share, inner := splitShared(filter)
		existed := c.rt.HasSubscription(inner, share)
		rc := c.grantSubscription(ctx, filter, f)
		ack.Codes = append(ack.Codes, rc)
		if rc.IsError() {
			// 被拒的订阅也要产出事件。
			//
			// 不发的后果是实打实的不可观测：一个非法过滤器导致的
			// 订阅失败既不会进 Subscription 事件（这里被跳过），
			// 也到不了授权判定（根本没走到），于是客户端拿到
			// SUBACK 0x80 而服务端的事件、日志、指标三处全是空的。
			c.emitSub(filter, uint8(f.QoS), false, rc)
			continue
		}
		sub := router.Subscription{
			ClientID:       c.clientID(),
			Filter:         filter,
			QoS:            uint8(rc),
			NoLocal:        f.NoLocal,
			RetainAsPub:    f.RetainAsPublished,
			RetainHandling: f.RetainHandling,
			ID:             f.ID,
			Persistent:     c.rt.State().ExpiryInterval > 0,
		}
		// 逐条安装，使同一 SUBSCRIBE 中后续重复过滤器看到已占用的额度。
		c.recordSubscription(sub)
		if sub.RetainHandling == 1 && existed {
			sub.RetainHandling = 2
		}
		granted = append(granted, sub)
	}
	// 装路由表必须在 SUBACK **之前**，而 retained 必须在它之后。
	//
	// 这两件事以前都排在 SUBACK 后面，而那是一处静默丢消息：`c.send` 只是
	// 入队，真正的写出在写出池的工作协程上（writer.go），于是客户端可以先
	// 看到 SUBACK，此刻 `recordSubscription` 还没跑、路由表里没有这条订阅。
	// 窗口期内进来的发布按「没有匹配的订阅者」丢掉——不报错、不重投，发布
	// 方与订阅方都观察不到。开发机上这个窗口是微秒级，CI 的 4 核共享 runner
	// 加 `-race` 上不是：2026-11-27 与 11-28 的门禁分别红在
	// TestOfflineQueueIsNotRedelivered 与 TestQoS0DoesNotTakeInflightQuota，
	// 两条都是「期望收到 PUBLISH，读取失败: i/o timeout」。
	//
	// MQTT 的要求也是这个方向：SUBACK 一旦发出，匹配该过滤器的消息就必须
	// 投递给这个订阅者。所以顺序是「先让订阅生效，再宣布它生效」。
	//
	// retained 仍在 SUBACK 之后下发（客户端须先知道订阅已被接受），而它与
	// SUBACK 走同一条连接队列，所以线上顺序由入队顺序保证。
	if err := c.checkpoint(); err != nil {
		return c.storageFailure(err)
	}
	if err := c.send(ack); err != nil {
		return err
	}
	for _, sub := range granted {
		if err := c.sendRetained(sub); err != nil {
			return c.storageFailure(err)
		}
		c.emitSub(sub.Filter, sub.QoS, false, reason.Code(sub.QoS))
	}
	return nil
}

// grantSubscription 校验并鉴权一个过滤器，返回 SUBACK 原因码。
func (c *conn) grantSubscription(ctx context.Context, filter string, f packet.Subscription) reason.Code {
	if err := topic.ValidateFilter(f.Filter, c.b.opt.Limits); err != nil {
		var pe *reason.Error
		if ok := asReasonError(err, &pe); ok {
			return pe.Code
		}
		return reason.TopicFilterInvalid
	}
	// iot:Subscribe 校验 topicfilter/ 资源（PRD AUTH-023）。
	if !c.allowed(authz.ActSubscribe, filter) {
		return reason.NotAuthorized
	}
	// 重复订阅同一过滤器不再占一份配额。
	//
	// MQTT 允许客户端重复订阅以修改 QoS，路由表与会话都是就地替换；
	// 而配额此前每次都加一，永不对消。于是一个按常规在重连后重订阅的
	// 客户端，会一路吃掉全局订阅配额（上限 50 万，到顶之后**整个 broker**
	// 都不能再新增订阅），而它自始至终只持有一条订阅。
	// 这条是确定性模拟跑出来的：几百步之后计数器对不上。
	//
	// 两份额度各问各的权威，不能共用一个判定——这与 handleUnsubscribe
	// 的归还侧是同一条原则。每连接额度属会话，所以问会话；全局额度数的是
	// 路由表里的订阅条数，所以必须问路由表。此前两边都问会话，于是会话与
	// 路由表一旦不一致（接管、会话过期都会），这一条就被当成新订阅占掉
	// 一份全局额度，而路由表只是就地替换——额度自此永久多出一份。
	// 随机种子深扫报的「配额比路由表多」就是这里，而它只在深扫才触发，
	// 正因为前提是两者先得不一致。
	share, inner := splitShared(filter)
	acquiredConn := false
	if !c.rt.HasSubscription(inner, share) {
		if !c.b.opt.Limiter.Acquire(quota.SubsPerConn, c.clientID(), 1) {
			c.emitQuota(quota.SubsPerConn, c.clientID())
			return reason.QuotaExceeded
		}
		acquiredConn = true
	}
	if !c.b.opt.Router.Has(c.clientID(), filter) {
		// Subscriptions 是计数型配额，须用 Acquire 而非 AllowGlobal。
		//
		// 这里曾经用错：AllowGlobal 只处理速率型，对计数型一律拒绝并计数。
		// 契约 09 的作用域与种类分离正是为了让这类错误大声失败，
		// 而不是悄悄把配额放宽 N 倍。
		if !c.b.opt.Limiter.Acquire(quota.Subscriptions, "", 1) {
			if acquiredConn {
				c.b.opt.Limiter.Release(quota.SubsPerConn, c.clientID(), 1)
			}
			c.emitQuota(quota.Subscriptions, "")
			return reason.QuotaExceeded
		}
	}
	// QoS 2 是本实现的超集；AWS 严格模式下降级为 QoS 1。
	if f.QoS == packet.QoS2 && c.b.opt.Limits.AWSStrict {
		return reason.GrantedQoS1
	}
	return reason.Code(f.QoS)
}

// recordSubscription 把订阅写入路由表与会话状态。
func (c *conn) recordSubscription(sub router.Subscription) {
	share, inner := splitShared(sub.Filter)
	if err := c.b.opt.Router.Subscribe(sub); err != nil {
		// 装不进路由表就要把 grantSubscription 占下的额度还回去。
		//
		// 两份各自对账：额度是按"路由表/会话里还没有"占的，所以也按
		// 同一个判据还——重复订阅那次本来就没占，这里也就不会多还。
		//
		// 理论上到不了这里：过滤器在 grantSubscription 里已经用同一套
		// limits 校验过了。但"理论上到不了"的路径一旦真的走到（校验与
		// 入表两处的 limits 哪天不再是同一份），留下的是一份永久挂着、
		// 查不出来源的额度泄漏，而全局额度到顶会让整个节点不能再订阅。
		if !c.b.opt.Router.Has(sub.ClientID, sub.Filter) {
			c.b.opt.Limiter.Release(quota.Subscriptions, "", 1)
		}
		if !c.rt.HasSubscription(inner, share) {
			c.b.opt.Limiter.Release(quota.SubsPerConn, c.clientID(), 1)
		}
		return
	}
	_, _ = c.rt.Subscribe(c.epoch, session.Subscription{
		Filter:         inner,
		Share:          share,
		QoS:            sub.QoS,
		NoLocal:        sub.NoLocal,
		RetainAsPub:    sub.RetainAsPub,
		RetainHandling: sub.RetainHandling,
		ID:             sub.ID,
	})
}

// sendRetained 按订阅选项下发 retained 消息。
func (c *conn) sendRetained(sub router.Subscription) error {
	// RetainHandling 为 2 表示订阅时不发送 retained（MQTT-3.8.3.1）。
	if sub.RetainHandling == 2 {
		return nil
	}
	for _, m := range c.b.opt.Router.RetainedFor([]byte(sub.Filter)) {
		// retained 的投递同样受 iot:Receive 鉴权约束。
		if !c.allowed(authz.ActReceive, m.Topic) {
			continue
		}
		ref := router.SubRef{ClientID: c.clientID(), QoS: sub.QoS, ID: sub.ID}
		if err := c.deliverRetained(m, ref); err != nil {
			return err
		}
	}
	return nil
}

// handleUnsubscribe 处理 UNSUBSCRIBE。
func (c *conn) handleUnsubscribe(up *packet.Unsubscribe) error {
	ack := &packet.Unsuback{PacketID: up.PacketID}
	for _, f := range up.Filters {
		filter := string(f)
		removed := c.b.opt.Router.Unsubscribe(c.clientID(), filter)
		share, inner := splitShared(filter)
		inSession, _ := c.rt.Unsubscribe(c.epoch, inner, share)
		// 两份额度各跟各的权威，不能共用一个条件。
		//
		// 每连接额度是会话的事，全局额度是路由表的事，而两者会不一致：
		// 接管、clean start 都可能让路由表里还留着上一代会话的订阅，而
		// 当前会话并不知道它。此前两份都挂在会话的结果上，于是"路由表
		// 删掉了、会话里没有"的那一次退订，全局额度就永久少一份——
		// 上限是全局 50 万，耗尽之后整个 broker 不能再新增订阅。
		// 这条是确定性模拟定位的：它每一步都在查"全局额度是否等于
		// 路由表订阅数"，分叉的那一步就是这里。
		if inSession {
			c.b.opt.Limiter.Release(quota.SubsPerConn, c.clientID(), 1)
		}
		if removed {
			c.b.opt.Limiter.Release(quota.Subscriptions, "", 1)
		}
		if removed {
			ack.Codes = append(ack.Codes, reason.Success)
			c.emitSub(filter, 0, true, reason.Success)
		} else {
			ack.Codes = append(ack.Codes, reason.NoSubscriptionExisted)
		}
	}
	if err := c.checkpoint(); err != nil {
		return c.storageFailure(err)
	}
	return c.send(ack)
}

// handlePublish 处理入站 PUBLISH。
func (c *conn) handlePublish(pp *packet.Publish) error {
	ctx := context.Background()

	if !c.b.opt.Limiter.Within(quota.PayloadSize, len(pp.Payload)) {
		c.close(reason.PacketTooLarge, cluster.EvictAdministrative)
		return reason.Errorf(reason.PacketTooLarge, "负载超出上限")
	}
	if !c.b.opt.Limiter.AllowLocal(quota.PublishRatePerConn, c.clientID(), 1) {
		c.emitQuota(quota.PublishRatePerConn, c.clientID())
		return c.rejectPublish(pp, reason.QuotaExceeded)
	}
	if !c.b.opt.Limiter.AllowLocal(quota.ThroughputPerConn, c.clientID(), len(pp.Payload)) {
		c.emitQuota(quota.ThroughputPerConn, c.clientID())
		return c.rejectPublish(pp, reason.QuotaExceeded)
	}
	if !c.b.opt.Limiter.AllowGlobal(ctx, quota.InboundPublishRate, "", 1) {
		c.emitQuota(quota.InboundPublishRate, "")
		return c.rejectPublish(pp, reason.QuotaExceeded)
	}

	if !c.allowClientTopic(string(pp.Topic), pp.Retain) {
		return c.rejectPublish(pp, reason.NotAuthorized)
	}

	// 已接收的 QoS 2 PUBLISH 只重发 PUBREC；不能重复路由或执行平台请求。
	//
	// 这一判定排在上面三道限速**之后**。排在之前的话，客户端只要反复
	// 重发同一个 QoS 2 报文就能把它们全部绕开——每次只付一次表扫描和
	// 一个 PUBREC，而 publish_rate_per_conn、throughput_per_conn 与全局
	// 的 inbound_publish_rate 三处都没有记录，限速形同不存在。重发按
	// 一次入站报文计费是对的：它确实占了解码、扫描与一次发包。
	//
	// 原因码**不沿用首次那一个**（首次可能是 NoMatchingSubscribers）：本次
	// 没有重新路由，无从知道现在还有没有订阅者，而重发的 PUBREC 只需要推
	// 进握手。要沿用就得把那个码跟报文标识一起记下来，而那张表在持久会话
	// 下是复制状态——为一个纯信息性的码给每条记录加一个字节不值得。
	if pp.QoS == packet.QoS2 && c.rt.HasInbound(pp.PacketID) {
		if pending, ok := c.rt.PendingInbound(pp.PacketID); ok {
			return c.finishPublish(ctx, pp, &router.Message{Topic: pending.Topic, Payload: pending.Payload,
				Props: pending.Props, QoS: pending.QoS, Retain: pending.Retain,
				ExpiryUnixMs: pending.ExpiryUnixMs}, true)
		}
		return c.send(&packet.Ack{Kind: packet.PUBREC, PacketID: pp.PacketID})
	}

	name := string(pp.Topic)
	if err := topic.ValidateName(pp.Topic, c.b.opt.Limits); err != nil {
		c.close(reason.TopicNameInvalid, cluster.EvictAdministrative)
		return err
	}

	// 发布与保留发布是两个不同的动作（PRD AUTH-020）。
	act := authz.ActPublish
	if pp.Retain {
		act = authz.ActRetainPublish
	}
	if !c.allowed(act, name) {
		return c.rejectPublish(pp, reason.NotAuthorized)
	}

	msg := &router.Message{
		Topic:   name,
		Payload: pp.Payload,
		QoS:     uint8(pp.QoS),
		Retain:  pp.Retain,
	}
	if c.ver == packet.V5 && !pp.Props.Empty() {
		msg.Props = encodeForwardProps(&pp.Props)
		if pp.Props.Has(packet.PropMessageExpiry) {
			msg.ExpiryUnixMs = c.b.opt.Now() + int64(pp.Props.MessageExpiry)*1000
		}
	}
	msg.StoredAtUnixMs = c.b.opt.Now()

	// retained 的速率判定在这里，**写入在下面**：被拒绝的发布不得留下
	// retained（MQTT-150）。两件事拆开排是因为它们各自要排在不同的东西
	// 前后——判定要早（拒了就别再往下走），写入要晚（晚于一切可能拒绝
	// 这条消息的判定），而写入仍然先于投递（新订阅者应看到最新的
	// retained，这是它一开始放在这里的理由）。
	if pp.Retain {
		if !c.b.opt.Limiter.AllowGlobal(ctx, quota.RetainedRatePerTopic, name, 1) ||
			!c.b.opt.Limiter.AllowGlobal(ctx, quota.RetainedRate, "", 1) {
			return c.rejectPublish(pp, reason.QuotaExceeded)
		}
	}

	if pp.QoS == packet.QoS2 {
		// 入站未确认表必须有上限（QTA-020）。没有上限时，一个只发
		// PUBLISH 不发 PUBREL 的客户端能把这张表无限撑大，而两处代价
		// 都在热路径上：HasInbound 是会话锁内的线性扫描，而持久会话
		// 每收一条就把整份状态——含越来越长的那张表——提进一次复制
		// 日志，累计 O(N²) 字节。
		if !c.b.opt.Limiter.Acquire(quota.InboundInflight, c.clientID(), 1) {
			c.emitQuota(quota.InboundInflight, c.clientID())
			return c.rejectPublish(pp, reason.QuotaExceeded)
		}
		added, err := c.acceptInbound(pp.PacketID, session.QueuedMsg{
			Topic: msg.Topic, Payload: msg.Payload, Props: msg.Props, QoS: msg.QoS,
			Retain: msg.Retain, ExpiryUnixMs: msg.ExpiryUnixMs})
		if err != nil || !added {
			c.releaseInboundQuota(1)
			if err != nil {
				return c.storageFailure(err)
			}
			return nil
		}
	}

	return c.finishPublish(ctx, pp, msg, false)
}

// finishPublish 完成一条已被接受的发布：改 retained、路由、跑保留主题服务，
// 最后回确认。QoS 2 的未完成记录在这里销账，所以重连后重发的那条 PUBLISH
// 会沿着同一条路径把投递做完（见 handlePublish 的 PendingInbound 分支）。
//
// **订阅者侧的投递结果不回传给发布者**（2026-11-29 撤回了那一版）。
// 投不出去有四种常态成因：订阅者的离线队列满、持久会话已经迁到别的节点
// （订阅刻意留在本地路由表，见 docs/TODO.md 第 6 节的边界）、订阅者正在
// 重连因而 epoch 变了、共享组当前无在线成员。把它们当成「broker 没收下
// 这条消息」会断开发布设备，而同一次扇出里其余订阅者**已经收到了**，于是
// 重试必然重复投递；触发条件又全是稳态而非故障，设备会陷入「发布—断线—
// 重连—重发」。配额拦的是入队，不是发布。
//
// 发布者只为**自己**的失败负责：入站 QoS 2 的登记与销账写不进去时才拒绝
// 它（acceptInbound 与下面的 checkpoint），因为那一份是它自己的会话状态。
//
// replay 为真表示这是一条未完成的 QoS 2 在恢复后由重发的 PUBLISH 续上
// （见 handlePublish 的 PendingInbound 分支）。
func (c *conn) finishPublish(ctx context.Context, pp *packet.Publish,
	msg *router.Message, replay bool,
) error {
	// 来源约束的纵深防御，不是升级路径的那道保护。
	//
	// 入口那道判定（handlePublish 里）查的是 pp.Topic，而且排在
	// PendingInbound 分支**之前**，所以升级前已持久化的那条 presence 待处理
	// 发布在客户端重发时就被拦下了——合规的重发带的是同一个主题。真能走到
	// 这里的只有「复用报文标识却换了主题」的客户端：它的 pp.Topic 合法，而
	// 续上的 pending.Topic 是 presence。留着是因为代价为零而漏判的代价是
	// 一条伪造通知；判据见 TestPresenceRejectsQoS2Replay。
	if replay && !c.allowClientTopic(msg.Topic, msg.Retain) {
		return c.rejectPublish(pp, reason.NotAuthorized)
	}
	// **重放不碰 retained。**
	//
	// Retained().Set 的覆盖判据是「版本更大才覆盖」（MQTT-123 的 Lamport
	// 时钟），而 NextVersion 每次调用都往上走。于是一条重放的旧消息会拿到
	// 一个**更大**的版本号，把崩溃之后别人写进去的新值覆盖掉——而且因为
	// 版本号更大，这个错误的值还会经 mesh 广播盖掉其他节点上的正确值。
	// 代价不对称：重复投递一次是 QoS 语义里允许的，而 retained 回退是
	// 持久的错误状态且不报错（SeedVersion 的注释把这一类叫"实打实的数据
	// 错误"）。跳过的后果只是 retained 可能缺这一条，下一次发布就修正。
	//
	// 正确的修法是把分配到的版本号与负载一起记进 pending，重放时复用它
	// ——那样覆盖判定自己就会挡住旧值。没有照这个做是因为它要往
	// session.State 里加字段，而契约 04 限制那个结构是纯数据、且加字段会
	// 让旧版本读不出新记录（MQTT-147）。记在 PRD MQTT-160。
	if msg.Retain && !replay {
		c.b.opt.Router.Retained().Set(msg.Topic, msg, c.b.opt.Router.NextVersion())
	}

	delivered := c.b.route(c, msg, pp)

	// 保留主题服务在正常路由之后介入。
	//
	// 顺序是有意的：请求消息本身仍按普通主题投递给订阅了它的客户端
	// （与 AWS 一致——请求主题是可订阅的），服务产出的响应随后作为
	// 新消息投递。反过来（先服务再路由）会让响应早于请求到达订阅方。
	c.serveReserved(ctx, msg.Topic, msg.Payload)
	if pp.QoS == packet.QoS2 {
		c.rt.CompleteInbound(c.epoch, pp.PacketID)
		if err := c.checkpoint(); err != nil {
			return c.storageFailure(err)
		}
	}

	// 确认。QoS 2 的 PUBREC 之后还有 PUBREL/PUBCOMP 往返。
	switch pp.QoS {
	case packet.QoS1:
		rc := reason.Success
		if delivered == 0 {
			rc = reason.NoMatchingSubscribers
		}
		return c.send(&packet.Ack{Kind: packet.PUBACK, PacketID: pp.PacketID, Code: rc})
	case packet.QoS2:
		rc := reason.Success
		if delivered == 0 {
			rc = reason.NoMatchingSubscribers
		}
		return c.send(&packet.Ack{Kind: packet.PUBREC, PacketID: pp.PacketID, Code: rc})
	}
	return nil
}

// serveReserved 把保留主题上的请求交给平台服务，并投递其响应。
//
// 响应由平台发布，因此不经发布方的 iot:Publish 判定——发布者是平台
// 自己。但投递仍走正常路由，所以每个订阅者的 iot:Receive 会被复查
// （见 deliverTo），一个无权接收 /accepted 的客户端拿不到响应。
func (c *conn) serveReserved(ctx context.Context, name string, payload []byte) {
	svc := c.b.opt.Reserved
	if svc == nil {
		return
	}
	// contract:allow-time-now 只做保留主题服务耗时的差值计算（影子写入那一段，
	// OBS-148 的同类）。注入时钟只有毫秒墙上时间，而这里要分辨的是「时间在
	// 平台服务里还是在投递上」——1,200 并发那一轮的 10 秒尾部就是靠这一段
	// 与 Raft proposal 的对照定位到 WAL 的。它不参与排序或版本比较。
	started := time.Now()
	msgs, ok := svc.HandleReserved(ctx, ReservedRequest{
		Topic: name, Payload: payload,
		ClientID: c.clientID(), Thing: c.princ.AuthzCtx.Thing,
	})
	elapsed := uint64(time.Since(started))
	for old := c.b.reservedServiceMaxNs.Load(); elapsed > old; old = c.b.reservedServiceMaxNs.Load() {
		if c.b.reservedServiceMaxNs.CompareAndSwap(old, elapsed) {
			break
		}
	}
	if elapsed > uint64(time.Second) {
		c.b.reservedServiceOver1s.Add(1)
	}
	if !ok {
		return
	}
	for i := range msgs {
		m := &router.Message{
			Topic:   msgs[i].Topic,
			Payload: msgs[i].Payload,
		}
		if msgs[i].QoS1 {
			m.QoS = 1
		}
		delivered := c.b.route(nil, m, nil)
		if i == 0 {
			c.b.reservedResponses.Add(1)
			if delivered == 0 {
				c.b.reservedNoSubscriber.Add(1)
			}
		}
	}
}

// rejectPublish 以带原因码的确认拒绝一条发布。
//
// QoS 0 没有确认报文，只能记录事件——这是 MQTT 的固有限制：
// 服务端无法告知 QoS 0 的发布者它被拒绝了。
func (c *conn) rejectPublish(pp *packet.Publish, rc reason.Code) error {
	switch pp.QoS {
	case packet.QoS1:
		return c.send(&packet.Ack{Kind: packet.PUBACK, PacketID: pp.PacketID, Code: rc})
	case packet.QoS2:
		// 已经登记过的去重记录要在这里撤掉，理由见 dropInbound。
		// 走到这里只有一种情形：一条**重发**被上面的限速拦下——首次
		// 被拒时还没有登记，这一步是空操作。
		c.dropInbound(pp.PacketID)
		return c.send(&packet.Ack{Kind: packet.PUBREC, PacketID: pp.PacketID, Code: rc})
	}
	return nil
}

// route 把消息投递给本地订阅者，并把远端目标交给传输层。
//
// 契约 02 的两条分支在此汇合：单机下 remote 恒为空，但代码路径存在，
// 集群化时填充 Transport 实现即可，不必改动调用方。
func (b *Broker) route(from *conn, msg *router.Message, pp *packet.Publish) int {
	if !b.serviceAllowed() {
		return 0
	}
	// 抓包在投递之前看一眼。它不占订阅，所以不能等「有没有订阅者」再决定记不记。
	b.fanoutCapture(msg)
	local, remote := b.opt.Router.Route([]byte(msg.Topic))
	shared := b.opt.Router.RouteShared([]byte(msg.Topic))

	n := 0
	var tr deliveryTrace
	for _, ref := range local {
		// No Local：不把消息投回发布者自己（MQTT-3.8.3.1）。
		//
		// from 为 nil 表示消息由平台自己发布（Shadow 的响应、
		// 经 REST 触发的更新通知、遗嘱消息）。这类消息没有"发布者"，
		// 因此 No Local 不适用——漏掉这个判断会在平台发布时解引用空指针。
		if from != nil && ref.NoLocal && ref.ClientID == from.clientID() {
			continue
		}
		if b.deliverOrTrack(ref, msg, &tr) {
			n++
		}
	}
	for _, tg := range shared {
		if tg.Remote {
			// 选中的成员在别的节点上（MQTT-096、MQTT-116）：带上
			// Share/Filter 转过去，由那个节点在自己的本地成员里选一个。
			n += b.forwardShared(tg, msg)
			continue
		}
		if tg.Queue || tg.ClientID == "" {
			// 组内无在线成员：有持久会话成员时应排队。
			// 排队后端在 v0.4 提供（PRD MQTT-095），此处记录为未投递。
			//
			// 不把它当成发布失败（2026-11-29）：组内暂时无人在线是常态，
			// 而回传给发布者的后果是断开发布设备，见 finishPublish 的说明。
			continue
		}
		if b.deliverTo(router.SubRef{ClientID: tg.ClientID, QoS: tg.QoS}, msg) {
			n++
		}
	}
	n += b.forward(remote, msg)
	if len(tr.moved) != 0 {
		// 本节点就是旧接入节点的情形：没有帧，按同样的内容现造一份。
		f := b.meshFrame(msg)
		f.SentTo = remote
		n += b.relayMoved(tr.moved, f)
	}
	return n
}

// forwardShared 把一条消息转给承载某个共享订阅组成员的那个节点。
//
// 与 forward 分开是因为帧里要带上组标识：接收侧据此只在本地成员里选，
// 不再做跨节点选取（否则两个各自有成员的节点会把同一条消息来回推，
// 而共享订阅的语义是组内只投一个）。
func (b *Broker) forwardShared(tg router.Target, msg *router.Message) int {
	if b.opt.Mesh == nil || tg.Node == "" || tg.Node == b.opt.Node {
		return 0
	}
	frame := cluster.Frame{
		Version:      cluster.FrameVersion,
		Origin:       b.opt.Node,
		Seq:          b.meshSeq.Add(1),
		Topic:        msg.Topic,
		Payload:      msg.Payload,
		Props:        msg.Props,
		QoS:          msg.QoS,
		Retain:       msg.Retain,
		ExpiryUnixMs: msg.ExpiryUnixMs,
		Share:        tg.Share,
		Filter:       tg.Filter,
	}
	if err := b.opt.Mesh.Forward(context.Background(),
		[]cluster.NodeID{tg.Node}, []cluster.Frame{frame}); err != nil {
		b.opt.Bus.Emit(&events.Event{
			Kind: events.KindCluster,
			Cluster: events.ClusterFields{
				Member: tg.Node, Role: "mesh",
				Detail: "共享订阅转发失败: " + err.Error(),
			},
		})
		return 0
	}
	return 1
}

// meshFrame 把一条在本节点发布的消息装成帧。
func (b *Broker) meshFrame(msg *router.Message) cluster.Frame {
	return cluster.Frame{
		Version:         cluster.FrameVersion,
		Origin:          b.opt.Node,
		Seq:             b.meshSeq.Add(1),
		Topic:           msg.Topic,
		Payload:         msg.Payload,
		Props:           msg.Props,
		QoS:             msg.QoS,
		Retain:          msg.Retain,
		ExpiryUnixMs:    msg.ExpiryUnixMs,
		PublishedUnixMs: b.opt.Now(),
	}
}

// forward 把消息交给远端节点（契约 07、阶段 D）。
//
// 返回的是「交出去了几个节点」而不是「对端投给了几个订阅者」：
// 发送侧不知道对端有多少订阅者，而本地计数的用途是 PUBACK 之前的
// 「有没有人要这条消息」。把它算成 1 更诚实——至少有一个节点声明了兴趣。
//
// 失败只记一次事件，不影响本地投递：消息面是至少一次语义，
// 一个节点收不到不该让发布者拿到错误（它的本地订阅者已经收到了）。
func (b *Broker) forward(remote []cluster.NodeID, msg *router.Message) int {
	if len(remote) == 0 || b.opt.Mesh == nil {
		return 0
	}
	frame := b.meshFrame(msg)
	frame.SentTo = sentTo(remote)
	if err := b.opt.Mesh.Forward(context.Background(), remote, []cluster.Frame{frame}); err != nil {
		b.opt.Bus.Emit(&events.Event{
			Kind: events.KindCluster,
			Cluster: events.ClusterFields{
				Role:   "mesh",
				Detail: "转发失败: " + err.Error(),
			},
		})
		return 0
	}
	return len(remote)
}

// DeliverRemote 投递一批来自其他节点的帧。
//
// 只投本地订阅者，**不再按路由转发**（唯一的例外是会话已搬走时的定向补转，
// 它至多一次，见 relay.go）：帧已经由发布侧算过一次远端集合，
// 这里再转一次就会在两个互相有兴趣的节点之间无限弹（而 Frame.Origin
// 的存在正是为了让这类环路可被识别——但最省的办法是这条路径根本不转发）。
//
// 返回处理完的帧数。没有服务许可时停在那一帧并报错，由发送方保留、稍后从那一帧
// 重发（CLU-332）：发布者早就拿到 PUBACK 了，丢掉却应答「已收」就是静默丢消息。
// 处理到一半失去许可的那一帧会整帧重来，已投的订阅者多收一份，QoS 1 允许。
func (b *Broker) DeliverRemote(from cluster.NodeID, batch []cluster.Frame) (int, error) {
	for i := range batch {
		if !b.serviceAllowed() || !b.deliverFrame(from, &batch[i]) {
			return i, ErrServiceUnavailable
		}
	}
	return len(batch), nil
}

// deliverFrame 投递一帧，返回假表示途中失去服务许可，有订阅者没投到。
func (b *Broker) deliverFrame(from cluster.NodeID, f *cluster.Frame) bool {
	var tr deliveryTrace
	if f.Version != cluster.FrameVersion {
		// 版本不认识就丢掉并记一次：尽力解析会让一条字段含义变了的
		// 帧被当成正常消息投给设备。
		b.opt.Bus.Emit(&events.Event{
			Kind: events.KindCluster,
			Cluster: events.ClusterFields{
				Member: from, Role: "mesh",
				Detail: "帧格式版本不认识，已丢弃",
			},
		})
		return true
	}
	msg := &router.Message{
		Topic: f.Topic, Payload: f.Payload, Props: f.Props,
		QoS: f.QoS, Retain: f.Retain, StoredAtUnixMs: b.opt.Now(),
		ExpiryUnixMs: f.ExpiryUnixMs,
	}
	if f.Share != "" {
		// 这一帧是投给某个共享订阅组的（MQTT-116）：发布侧已经选定
		// 本节点，这里只在**本地成员**里选一个，不再走跨节点选取——
		// 否则它会被又转出去，而共享订阅的语义是组内只投一个。
		// 普通订阅在这条路径上也不投：那一份由发布侧按兴趣表另发。
		if tg, ok := b.opt.Router.PickLocalShared(f.Share, f.Filter); ok && tg.ClientID != "" {
			b.deliverOrTrack(router.SubRef{ClientID: tg.ClientID, QoS: tg.QoS}, msg, &tr)
		}
		// 发送侧选中本节点之后成员可能已经离线。没有持久的组队列之前
		// 这一条只能丢，且**不回传给发布者**：发布者在另一个节点上，
		// 回传的后果是断开它（见 finishPublish 的说明）。
		return !tr.refused
	}
	if len(f.Targets) != 0 {
		b.deliverRelayed(f, msg, &tr)
		return !tr.refused
	}
	local, _ := b.opt.Router.Route([]byte(msg.Topic))
	for _, ref := range local {
		// 远端来的消息没有本地发布者，No Local 不适用
		b.deliverOrTrack(ref, msg, &tr)
	}
	if len(tr.moved) != 0 && !tr.refused { // 被拒的帧会重来，那时再转
		b.relayMoved(tr.moved, *f)
	}
	for _, tg := range b.opt.Router.RouteShared([]byte(msg.Topic)) {
		// 远端目标在这条路径上要跳过：帧已经由发布侧算过一次远端
		// 集合，这里再转一次就是那个无限弹的环路。
		if tg.Remote || tg.Queue || tg.ClientID == "" {
			continue
		}
		b.deliverOrTrack(router.SubRef{ClientID: tg.ClientID, QoS: tg.QoS}, msg, &tr)
	}
	return !tr.refused
}

// deliverTo 把消息投给一个本地订阅者。
//
// 返回值只回答「这一份投出去了吗」，不向发布者传播订阅者侧的失败——
// 理由见 finishPublish 的说明。订阅者自己的会话写入失败在这里就地处置：
// 断开那条连接，让它重连后从存储恢复。
func (b *Broker) deliverTo(ref router.SubRef, msg *router.Message) bool {
	return b.deliverOrTrack(ref, msg, nil)
}

// deliveryTrace 收集一轮投递里要由调用方善后的事。
type deliveryTrace struct {
	moved   []movedSession // 会话已在别的节点上线，投完一轮统一补转（CLU-327）
	refused bool           // 途中失去服务许可，有订阅者没投到（CLU-332）
}

func (tr *deliveryTrace) refuse() {
	if tr != nil {
		tr.refused = true
	}
}

// deliverOrTrack 同 deliverTo，另把上面两件事记进 tr；tr 为 nil 表示调用方不处理。
func (b *Broker) deliverOrTrack(ref router.SubRef, msg *router.Message, tr *deliveryTrace) bool {
	if !b.serviceAllowed() {
		tr.refuse()
		return false
	}
	if msg.ExpiryUnixMs != 0 && b.opt.Now() >= msg.ExpiryUnixMs {
		return false
	}
	target := b.lookup(ref.ClientID)
	// 已经进入关闭流程的连接**不算在线**（MQTT-135）。
	//
	// 索引里的条目要等那条连接自己的读循环跑完 cleanup 才摘掉，而
	// closedRC 在 close 的最开头就置位了（conn.close / conn.evict）。两者
	// 之间这条连接还查得到，可它的套接字即将关闭、会话也即将落盘：投给它
	// 的消息**既不入离线队列也到不了设备**。QoS 1 也救不回来——在途登记
	// 发生在内存里，而 persist 可能已经跑过了，于是那条登记永远不落盘。
	//
	// 判据是 TST-240：持久会话断开之后立刻发一条，重连必须收到。此前它
	// 靠「清理跑得比发布快」侥幸通过，而 CI 上三条用例为此红过
	// （现象是重连后收不到，等满整个耐心值）。
	if target != nil && target.closedRC.Load() != 0 {
		target = nil
	}
	// CONNACK 还没入队的连接同样**不算在线**（MQTT-136）。
	//
	// register 把 clientId 索引指向新连接，而 CONNACK 要等它后面那一段
	// 跑完才入队：持久会话落盘（集群下是一次复制往返）、驱逐被抢占的旧
	// 连接、通告所有权。这期间路由表里上一代留下的订阅还在（持久会话
	// 离线时订阅刻意留着，离线入队靠的就是它），于是查到的是这条尚未
	// 握手完成的新连接，消息排在 CONNACK **前面**写出——出站队列是 FIFO，
	// 客户端收到的第一个报文是 PUBLISH。而 CONNACK 必须是第一个
	// （MQTT-3.2.0-1），真实客户端按协议错误断连。
	//
	// 当成离线处置即可，不会丢：持久会话这一条进离线队列，而 CONNACK
	// 之后的 flushQueued 从**存储**取走那一份（它的注释里写的"登记完成
	// 之前那个窗口"正是这里）。非持久会话丢弃，与它离线时的处置一致。
	//
	// 判据是 TestConnackPrecedesDelivery。这个窗口不是本次新开的，深扫
	// 200 个种子里 6 个报"connect 收到 PUBLISH，期望 CONNACK"就是它
	// ——本机跑同一批种子全绿，它只在 CI 那台机器上压中。
	if target != nil && !target.acked.Load() {
		target = nil
	}
	if target == nil {
		// 控制台测试客户端没有连接对象。先问它，再谈离线队列：
		// 它在线，只是不占一条设备连接。
		if b.deliverTap(ref, msg) {
			return true
		}
		// 订阅者当前离线：持久会话应入离线队列。
		return b.enqueueOffline(ref, msg, tr)
	}
	// 投递同样受 iot:Receive 鉴权约束——订阅时放行不等于此刻仍放行，
	// 策略可能已变更（PRD AUTH-023 把 Subscribe 与 Receive 分开判定）。
	if !target.allowed(authz.ActReceive, msg.Topic) {
		return false
	}
	var subIDs []uint32
	if ref.ID != 0 {
		subIDs = []uint32{ref.ID}
	}
	return target.deliver(msg, ref, subIDs) == nil
}

// enqueueOffline 把消息放入离线会话的队列。
func (b *Broker) enqueueOffline(ref router.SubRef, msg *router.Message, tr *deliveryTrace) bool {
	for range maxEnqueueAttempts {
		if queued, again := b.tryEnqueue(ref, msg, tr); !again {
			return queued
		}
	}
	b.emitQueueRejected(ref.ClientID)
	return false
}

// tryEnqueue 按此刻的会话记录入队一次。again 表示会话在途中换了一代，要重判。
func (b *Broker) tryEnqueue(ref router.SubRef, msg *router.Message, tr *deliveryTrace) (ok, again bool) {
	ctx := context.Background()
	st, ok, err := b.opt.Sessions.Load(ctx, ref.ClientID)
	if err != nil && !b.serviceAllowed() {
		tr.refuse()
	}
	if err != nil || !ok || st.ExpiryInterval == 0 {
		return false, false
	}
	// 过时的本地路由不得往已经归属别的节点的在线会话上追加。
	//
	// 这条路由是常态而不是故障：持久会话离线期间订阅刻意留在本地路由表
	// 里（离线入队靠的就是它），而设备换节点重连之后本节点没有任何位置
	// 会去摘掉它——接管广播只 KickClient，碰不到路由表。所以这里记成
	// 「这一份不是我投的」而不是报错，否则每条匹配的 QoS 1 都会断开
	// 发布设备（见 finishPublish 的说明）。消息由设备现在所在的那个节点
	// 负责，发布侧的远端分支通常已经把它转过去了；设备恰好在这一帧途中换的
	// 节点则没有，所以记下来由调用方判断要不要补转（CLU-327）。
	if st.Owner != "" && st.Owner != b.opt.Node && st.DisconnectUnixMs == 0 {
		if tr != nil && minU8(msg.QoS, ref.QoS) != 0 {
			tr.moved = append(tr.moved, movedSession{ref.ClientID, st.Owner, st.Epoch})
		}
		return false, false
	}
	if msg.QoS == 0 {
		// QoS 0 不入队：规范不要求，且会让离线队列被无价值的消息填满。
		return false, false
	}
	// 队列有上限（QTA-111）。没有上限的后果不是报错而是慢性的：一台持久
	// 会话的设备下线后，发给它的每一条 QoS 1 都往队列里堆，占内存也占盘，
	// 而且每入队一条都要把整块会话状态重写一遍——N 条消息累计写入是
	// O(N²)，这还发生在发布路径上。
	//
	// 满了丢**新的**而不是挤掉最旧的（MQTT-127）：这样设备重连后收到的
	// 是已发布序列的一个前缀，顺序不被打乱；丢最旧的那种做法会让"收到了
	// 第 1、3、4 条"这类空洞出现，而 QoS 1 的使用者通常按顺序处理。
	// 丢弃由 quota_rejected_total{quota="queued_messages_per_session"} 暴露。
	if !b.opt.Limiter.Within(quota.QueuedPerSession, len(st.PendingQueued)+len(st.Queued)+1) {
		return false, false
	}
	// 上限由存储在插入的同一个事务里按权威总量复查（在线积压与离线队列
	// 合并计数）。上面这次快照判定只是提前拒绝与指标的快路径。
	//
	// 走**追加**而不是"改 State.Queued 再 Save 整份会话"。后者有两处代价，
	// 都在发布路径上：N 条消息累计写入 O(N²)（每次都把整份会话重新编码
	// 落盘），以及跨节点复制时每入队一条都要把上百 KB 的会话提进日志。
	// 队列单独存就是为了让这一步是一次小写入。
	//
	// 负载在这里先拷一份：msg.Payload 别名的是发布者连接的读缓冲（零拷贝
	// 解码），而 Store 是可插拔接口，不能指望每个实现都自己拷。
	limit := b.opt.Limiter.Limit(quota.QueuedPerSession)
	queued := session.QueuedMsg{
		QoS: minU8(msg.QoS, ref.QoS), Retain: msg.Retain, Topic: msg.Topic,
		Payload:      append([]byte(nil), msg.Payload...),
		Props:        append([]byte(nil), msg.Props...),
		ExpiryUnixMs: msg.ExpiryUnixMs,
	}
	err = b.opt.Sessions.AppendQueuedBounded(ref.ClientID, queued, limit, st.Epoch)
	if err != nil {
		// 入不进去的两种成因在存储层合并成了同一个 ErrQueuedFull：队列真的
		// 满了，以及这个 clientId 的 epoch 在我们读完之后被一次重连推高了。
		// 后者说明设备正在上线，要按新的一代重判——可能该在本节点再入一次，
		// 也可能已经归了别的节点；当成队列满就是丢消息（CLU-327）。
		if errors.Is(err, session.ErrQueuedFull) &&
			b.reloadAfterReject(st, limit, queued) {
			return false, true
		}
		if !errors.Is(err, session.ErrQueuedFull) && !b.serviceAllowed() {
			// 等多数派等到许可也过期了：是本节点失联，不是这台设备的队列有问题。
			tr.refuse()
			return false, false
		}
		b.emitQueueRejected(ref.ClientID)
		return false, false
	}
	// CONNECT 可能正好在这次追加在途期间完成了它那次领取。提交之后重查
	// 一次在线状态并触发领取，免得这条消息滞留到下一次重连才被看到；
	// flushQueued 自己用 deliveryMu 与在线投递串行。
	if target := b.lookup(ref.ClientID); target != nil && target.acked.Load() && target.closedRC.Load() == 0 {
		target.flushQueued()
	}
	return true, false
}

// messageExpiryRemaining 算出一条消息还剩多少秒可活，并报告它是否还活着。
//
// 出站须递减剩余时间，**剩余不足 1000 毫秒归 0**（MQTT-071）。归 0 是刻意
// 的，不是整除的副作用：规范要求填「收到的值减去等待时间」，而不足一秒的
// 那一截没有可填的刻度。这里写成一个函数而不是在两条投递路径上各写一遍
// ——同一条规则两份实现就是第二个真相，而它们迟早会分叉（普通投递那份
// 原先还带着一段 `secs == 0 时置 0` 的死代码，注释写得像是在做事）。
//
// expiryUnixMs 为 0 表示不过期，此时 secs 无意义，调用方据 msg 自己判断。
func messageExpiryRemaining(expiryUnixMs, nowUnixMs int64) (secs uint32, alive bool) {
	if expiryUnixMs == 0 {
		return 0, true
	}
	remain := expiryUnixMs - nowUnixMs
	if remain <= 0 {
		return 0, false
	}
	return uint32(remain / 1000), true
}

// deliver 把一条消息写给本连接。
func (c *conn) deliver(msg *router.Message, ref router.SubRef, subIDs []uint32) error {
	var err error
	if minU8(msg.QoS, ref.QoS) == 0 {
		err = c.deliverLocked(msg, ref, subIDs)
	} else {
		c.retryState().deliveryMu.Lock()
		err = c.deliverLocked(msg, ref, subIDs)
		c.retryState().deliveryMu.Unlock()
	}
	return c.handleDeliveryFailure(err)
}

// handleDeliveryFailure 就地处置投递失败。
//
// 这个方法跑在**发布者**的协程上（conn.deliver 的全部调用方都是投递路径，
// 见 §ARCH-073 那组纪律）。四类结果不是失败：投出去了、在线积压满（按
// MQTT-035 丢弃，慢订阅者由出站队列那一层断开）、本连接已解绑或已被接管、
// 以及全局发布速率的背压。剩下的一类是**本订阅者自己的会话写入失败**，
// 处置是断开它，让它重连后从存储恢复——而不是把错误交回发布者：发布者
// 对别人的存储故障无能为力，断开它只会让一次扇出变成全网重连（见
// finishPublish 的说明）。evict 可以跨协程调用，这也是它存在的理由。
func (c *conn) handleDeliveryFailure(err error) error {
	switch {
	case err == nil,
		errors.Is(err, session.ErrQueuedFull),
		errors.Is(err, session.ErrDetached),
		errors.Is(err, session.ErrOutboundFull),
		errors.Is(err, cluster.ErrBackpressure):
		return err
	default:
		return c.storageFailure(err)
	}
}

func (c *conn) deliverLocked(msg *router.Message, ref router.SubRef, subIDs []uint32) error {
	qos := minU8(msg.QoS, ref.QoS)
	out := &packet.Publish{
		Topic:   []byte(msg.Topic),
		Payload: msg.Payload,
		QoS:     packet.QoS(qos),
	}
	// Retain As Published：未设置时出站 RETAIN 标志一律清零（MQTT-3.3.1.3）。
	if ref.RetainAsPub {
		out.Retain = msg.Retain
	}
	// 过期判定在版本之外：一条已过期的消息对 3.1.1 订阅者同样不该投，
	// 它只是没有可填的属性。此前这一段整个在 V5 分支里，靠调用方各自
	// 先查一遍兜着（deliverTo、promoteQueued、flushQueued 三处都查），
	// 而"靠调用方记得查"不是一条能长期成立的约定。
	secs, alive := messageExpiryRemaining(msg.ExpiryUnixMs, c.b.opt.Now())
	if !alive {
		return nil
	}
	if c.ver == packet.V5 {
		applyForwardProps(&out.Props, msg.Props)
		for _, id := range subIDs {
			out.Props.SubscriptionIDs = append(out.Props.SubscriptionIDs, id)
			out.Props.Set(packet.PropSubscriptionID)
		}
		if msg.ExpiryUnixMs != 0 {
			out.Props.MessageExpiry = secs
			out.Props.Set(packet.PropMessageExpiry)
		}
	}
	if !c.b.opt.Limiter.AllowGlobal(context.Background(), quota.OutboundPublishRate, "", 1) {
		return cluster.ErrBackpressure
	}
	// 报文标识与在途记账放在 trackAndSend：窗口满时还没有标识可分配，
	// QoS 0 则根本不进在途表。
	return c.trackAndSendLocked(out, msg, subIDs)
}

// deliverRetained 投递一条 retained 消息。
//
// 与普通投递的唯一区别是 RETAIN 标志必须置位，使客户端能区分
// 「订阅时收到的历史状态」与「刚刚发生的事件」。
func (c *conn) deliverRetained(msg *router.Message, ref router.SubRef) error {
	secs, alive := messageExpiryRemaining(msg.ExpiryUnixMs, c.b.opt.Now())
	if !alive {
		return nil
	}
	qos := minU8(msg.QoS, ref.QoS)
	out := &packet.Publish{
		Topic:   []byte(msg.Topic),
		Payload: msg.Payload,
		QoS:     packet.QoS(qos),
		Retain:  true,
	}
	var subIDs []uint32
	if c.ver == packet.V5 {
		applyForwardProps(&out.Props, msg.Props)
		if msg.ExpiryUnixMs != 0 {
			out.Props.MessageExpiry = secs
			out.Props.Set(packet.PropMessageExpiry)
		}
		if ref.ID != 0 {
			subIDs = []uint32{ref.ID}
			out.Props.SubscriptionIDs = subIDs
			out.Props.Set(packet.PropSubscriptionID)
		}
	}
	return c.trackAndSend(out, msg, subIDs)
}

// handleAck 处理 PUBACK、PUBREC、PUBREL、PUBCOMP。
func (c *conn) handleAck(a *packet.Ack) error {
	switch a.Kind {
	case packet.PUBACK, packet.PUBCOMP:
		// 出站 QoS 1/2 的最终确认：从在途表移除。落盘只在真的移除了之后，
		// 而且只在级联里还没有一次检查点覆盖过它的时候（MQTT-162）。
		removed, covered := c.ackInflight(a.PacketID)
		if !removed || covered {
			return nil
		}
		if err := c.checkpoint(); err != nil {
			return c.storageFailure(err)
		}
		return nil
	case packet.PUBREC:
		if a.Code.IsError() {
			// 带错误码的 PUBREC 与最终确认一样结束这次 QoS 2 握手。移除要
			// 落盘，否则恢复之后会把被拒绝的那条 PUBLISH 重投一遍；已被
			// 级联覆盖时同样不必再写（MQTT-162）。
			removed, covered := c.ackInflight(a.PacketID)
			if !removed || covered {
				return nil
			}
			if err := c.checkpoint(); err != nil {
				return c.storageFailure(err)
			}
			return nil
		}
		// 阶段迁移、落盘与发出 PUBREL 要与重试定时器串行：存储阻塞期间，
		// 重试不能先把尚未落盘的新阶段发出去。
		c.retryState().deliveryMu.Lock()
		defer c.retryState().deliveryMu.Unlock()
		if !c.rt.MarkInflight(c.epoch, a.PacketID, session.AwaitPubcomp) {
			// 不认识的报文标识：不落盘（见 ackInflight 的说明）。按协议
			// 仍然回 PUBREL——对端可能只是丢了上一次的 PUBREL。
			return c.send(&packet.Ack{Kind: packet.PUBREL, PacketID: a.PacketID})
		}
		if err := c.checkpointLocked(); err != nil {
			return c.storageFailure(err)
		}
		err := c.send(&packet.Ack{Kind: packet.PUBREL, PacketID: a.PacketID})
		if err == nil {
			c.armRetry(a.PacketID)
		}
		return err
	case packet.PUBREL:
		// PUBREL 表示发送方已收到 PUBREC；先删除持久去重记录再回 PUBCOMP，
		// 此后同一 Packet ID 可以用于新的 PUBLISH。
		if c.rt.RemoveInbound(c.epoch, a.PacketID) {
			if err := c.checkpoint(); err != nil {
				// 回滚要连额度一起：Add 真的加回去了才算还持有那一份。
				if added, _ := c.rt.AddInbound(c.epoch, a.PacketID); !added {
					c.releaseInboundQuota(1)
				}
				c.close(reason.ServerUnavailable, cluster.EvictAdministrative)
				return err
			}
			c.releaseInboundQuota(1)
		}
		return c.send(&packet.Ack{Kind: packet.PUBCOMP, PacketID: a.PacketID})
	}
	return nil
}

// 返回值说的是「在途表真的被改了吗」。调用方据它决定要不要落盘：
// 持久会话的一次检查点是一条复制日志加一次 fsync，而 handleAck 不在
// handlePublish 那组入站速率配额的覆盖范围内——无条件落盘的话，一个
// 认证过的设备用几字节的伪造 PUBACK 就能换来一条 Raft 提案。
// 第二个返回值说的是「这次移除已经被级联里的一次检查点覆盖了」
// （MQTT-162）。窗口满时每条消息要三次会话写入——压回待发队列一次
// （pushQueued）、腾出窗口后投递一次（promoteQueued）、确认一次——而
// 第三次是纯冗余：会话写入是**整份状态**，promoteQueued 那次写的快照取在
// 移除**之后**，里面已经没有这条在途记录了。实测这一栏的天花板就是
// 「每条消息几次写入 × 单次写入耗时」，所以少一次就是少三分之一。
//
// resumePendingInflight 不计入：它只 resend 已经持久的记录，不落盘。
// 不计它是保守的那一侧——少算一次只会多写一次，不会少写。
func (c *conn) ackInflight(id uint16) (removed, checkpointed bool) {
	// 不认识的或重复的确认不得归还额度：额度只跟一条真实的在途消息走。
	if c.rt == nil || !c.rt.RemoveInflight(c.epoch, id) {
		return false, false
	}
	c.clearRetry(id)
	c.releaseSendSlot(id)
	c.releaseInflightQuota(1)
	c.resumePendingInflight()
	return true, c.promoteQueued()
}

// handleDisconnect 处理 DISCONNECT。
func (c *conn) handleDisconnect(d *packet.Disconnect) error {
	var expiry *uint32
	// MQTT 5 允许在断开时修改会话过期间隔（MQTT-3.14.2.2）。
	if c.ver == packet.V5 && d.Props.Has(packet.PropSessionExpiry) {
		expiry = &d.Props.SessionExpiry
	}
	if err := c.rt.ApplyDisconnect(c.epoch, expiry, d.Code != reason.DisconnectWithWill); err != nil {
		return err
	}
	// 正常断开不触发遗嘱；reason 0x04 要求触发（MQTT-3.14.2.1）。
	//
	// 两个分支都要落到"遗嘱已了结"：收到 DISCONNECT 本身就意味着
	// 客户端是主动走的，而 close 会给所有没了结的遗嘱补发（MQTT-064）。
	// 这里不清，正常断开也会被当成异常掉线。
	//
	// 0x04 走的是与异常终止同一个 flushWill，延迟间隔因此一样适用：
	// 规范没有给 0x04 开豁免，它改变的是"发不发"，不是"等多久"。
	if d.Code == reason.DisconnectWithWill {
		c.flushWill()
	}
	c.close(reason.NormalDisconnection, cluster.EvictAdministrative)
	// 置位放在 close 之后：close 里那一步是 Store 而不是 Or，提前置位会被
	// 它整个覆盖掉。cleanup 还没跑（它在读循环返回之后），所以这里置位一定
	// 来得及被它读到。
	c.closedRC.Or(connClientDisconnMask)
	return nil
}

// --- 辅助 ---

func minU8(a, b uint8) uint8 {
	if a < b {
		return a
	}
	return b
}

// splitShared 把过滤器拆成共享组名与内层过滤器。
func splitShared(filter string) (share, inner string) {
	s, rest, ok := topic.ParseShared([]byte(filter))
	if !ok {
		return "", filter
	}
	return string(s), string(rest)
}

// encodeForwardProps 提取须随消息转发的 MQTT 5 属性。
//
// 只转发与消息内容相关的属性；会话级与连接级属性不随消息走。
func encodeForwardProps(p *packet.Properties) []byte {
	var fwd packet.Properties
	if p.Has(packet.PropPayloadFormat) {
		fwd.PayloadFormat = p.PayloadFormat
		fwd.Set(packet.PropPayloadFormat)
	}
	if p.Has(packet.PropContentType) {
		fwd.ContentType = p.ContentType
		fwd.Set(packet.PropContentType)
	}
	if p.Has(packet.PropResponseTopic) {
		fwd.ResponseTopic = p.ResponseTopic
		fwd.Set(packet.PropResponseTopic)
	}
	if p.Has(packet.PropCorrelationData) {
		fwd.CorrelationData = p.CorrelationData
		fwd.Set(packet.PropCorrelationData)
	}
	if p.Has(packet.PropUserProperty) {
		fwd.UserProps = p.UserProps
		fwd.Set(packet.PropUserProperty)
	}
	if fwd.Empty() {
		return nil
	}
	return fwd.AppendTo(nil)
}

// applyForwardProps 把转发属性还原到出站报文上。
func applyForwardProps(dst *packet.Properties, raw []byte) {
	if len(raw) == 0 {
		return
	}
	_ = packet.DecodeProps(raw, packet.PublishContext, dst)
}

func asReasonError(err error, out **reason.Error) bool {
	if pe, ok := err.(*reason.Error); ok {
		*out = pe
		return true
	}
	return false
}
