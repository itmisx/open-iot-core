package broker

import (
	"context"
	"errors"

	"github.com/itmisx/open-iot-core/internal/authz"
	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/router"
	"github.com/itmisx/open-iot-core/internal/session"
)

// connectStages 是 CONNECT 路径各段的耗时与写入次数（OBS-148）。
//
// 为什么要这四个数：建连速率的归因此前只有一个端到端数字，于是
// CLU-125 修完 apply 侧、端到端只涨 18% 之后，剩下的 25 至 48 倍
// 无从下手（CLU-126）。四段里前三段都是本地操作（读热视图、读本地
// 磁盘、一次内存互斥），只有第四段在集群下是一轮共识——**分段的
// 全部意义就是把这一刀切出来**，否则"瓶颈在共识还是在别处"只能靠猜。
type connectStages struct {
	handshakeMS    float64
	authMS         float64
	sessionLoadMS  float64
	ownerClaimMS   float64
	sessionWriteMS float64
	// sessionWrites 是本次 CONNECT 发出的会话存储写入次数。
	// 非持久会话应当恒为 0，见 handleConnect 里的 persistSession。
	sessionWrites uint8
	// writeFailed 记下其中是否有一次**基础设施**失败（写不进去）。
	writeFailed bool
	// writeStale 记下其中是否有一次被 epoch 围栏判为陈旧，或恢复用的
	// 检查点在提交时已经变了（session.ErrCheckpointChanged）。
	//
	// 与 writeFailed 分开是必须的：它表示「存储里那份更新」而不是共识层
	// 故障。集群的 ShardOwnership 接入后 epoch 已全局有序，该判定会拒绝
	// CONNECT；兼容旧 LocalOwnership 时只记数。
	//
	// 检查点冲突归在这一类而不是 writeFailed：它在集群下是**常态**。
	// 契约 05 要求连接路径本地读，而比较发生在分片的 apply 时，所以本地
	// 副本只要还没追平就会不匹配。那次拒绝是对的（基于过旧的快照写回会
	// 抹掉已提交的状态），代价是设备按 connect_rate_per_client 退避一秒
	// 再来一次。把它记成基础设施失败会污染 session_write_failures_total，
	// 而那个指标是用来回答「复制层是不是坏了」的。
	writeStale bool
	// certCN 只需活到 CONNECT 结果事件发出；不让它迫使完整 CertContext
	// 在不引用证书变量的百万条空闲连接上常驻。
	certCN string
}

// timedSessionWrite 执行一次会话存储写入，记下耗时、次数与成败。
//
// 为什么不在调用处直接丢弃错误：集群下这一次写入是一轮共识，它会因为
// 分片还没选出 leader、失去多数派或超时而失败，而**失败后仍然回一个
// 成功的 CONNACK 等于骗设备**——它以为自己的持久会话已经可以跨节点
// 恢复了（CLU-130）。错误不在这里打日志：broker 的观测面只有事件总线
// 一处（契约 11），所以失败经事件字段上报，由指标与事件流呈现。
func (c *conn) timedSessionWrite(f func() error) error {
	start := nowMonotonic()
	err := f()
	c.aux.stages.sessionWriteMS += msSince(start)
	c.aux.stages.sessionWrites++
	switch {
	case err == nil:
	case errors.Is(err, cluster.ErrStaleEpoch), errors.Is(err, session.ErrCheckpointChanged):
		c.aux.stages.writeStale = true
	default:
		c.aux.stages.writeFailed = true
	}
	return err
}

// handleConnect 处理 CONNECT 报文。
//
// 顺序是刻意的：先定版本（决定后续编解码），再查视图陈旧度与配额
// （廉价且能挡住大部分异常流量），然后才做认证与策略解析（相对昂贵），
// 最后才抢占所有权（有副作用，会踢掉别人）。
func (c *conn) handleConnect(ctx context.Context, cp *packet.Connect) error {
	c.ver = cp.Version
	if c.ver == packet.V5 && cp.Props.MaximumPacketSize != 0 {
		c.retryState().peerMaxPacket = cp.Props.MaximumPacketSize
	}
	c.connectedAtMs = c.b.opt.Now()

	// 视图陈旧时对新连接 fail-closed，但不断开已有连接。
	//
	// 这是自建场景独有的问题：网络分区中的少数派节点，其视图冻结在最后
	// 提交的 revision 上，可能仍接受一张在多数派侧已被吊销的证书
	// （PRD CLU-023 至 CLU-025）。
	v := c.b.opt.Meta.View()
	if c.b.opt.MaxViewStalenessMs > 0 &&
		v.Stale(c.b.opt.Now(), c.b.opt.MaxViewStalenessMs) {
		return c.rejectConnect(events.ConnViewStale, reason.ServerUnavailable,
			"元数据视图已陈旧，为避免放行已吊销的凭据而拒绝新连接")
	}

	// clientId 校验。MQTT 5 允许空 clientId 由服务端分配。
	clientID := string(cp.ClientID)
	if !c.b.opt.Limiter.Within(quota.ClientIDLen, len(cp.ClientID)) {
		return c.rejectConnect(events.ConnAuthFailed, reason.ClientIdentifierNotValid,
			"clientId 超出长度上限")
	}
	assigned := false
	if clientID == "" {
		if c.ver != packet.V5 {
			return c.rejectConnect(events.ConnAuthFailed, reason.ClientIdentifierNotValid,
				"3.1.1 下空 clientId 需配合 clean session")
		}
		clientID = c.b.assignClientID()
		assigned = true
	}
	c.princ.AuthzCtx.ClientID = clientID

	// 接入速率配额。每 clientId 1/秒是防重连风暴的关键（PRD QTA-028）。
	if !c.b.opt.Limiter.AllowGlobal(ctx, quota.ConnectRatePerClient, clientID, 1) {
		c.emitQuota(quota.ConnectRatePerClient, clientID)
		return c.rejectConnect(events.ConnThrottled, reason.ConnectionRateExceeded,
			"同一 clientId 的连接速率超限")
	}
	if !c.b.opt.Limiter.AllowGlobal(ctx, quota.ConnectRate, "", 1) {
		c.emitQuota(quota.ConnectRate, "")
		return c.rejectConnect(events.ConnThrottled, reason.ConnectionRateExceeded,
			"节点连接速率超限")
	}
	if !c.b.opt.Limiter.Acquire(quota.Connections, "", 1) {
		c.emitQuota(quota.Connections, "")
		return c.rejectConnect(events.ConnThrottled, reason.QuotaExceeded,
			"并发连接数超限")
	}
	// 自此之后的失败路径都必须归还连接数配额。
	releaseConn := true
	defer func() {
		if releaseConn {
			c.b.opt.Limiter.Release(quota.Connections, "", 1)
		}
	}()

	// 认证。只读热视图，不触网（契约 05）。
	authStart := nowMonotonic()
	princ, rc := c.b.opt.Auth.Authenticate(v, c.authenticationInfo(), clientID, cp.Username, cp.Password)
	// 证书 DN/序列号与 AccessKeyID 已被认证器投影进 Principal；不再让
	// 长连接通过 connAuthInfo 保留第二份字段头与短期认证载荷。
	c.releaseAuthInfo()
	if rc != reason.Success {
		return c.rejectConnect(events.ConnAuthFailed, rc, "认证失败")
	}
	c.princ = livePrincipal{
		Policies: princ.Policies, AuthzCtx: princ.AuthzCtx,
		CertFP: princ.CertFP, Kind: princ.Kind, HasFP: princ.HasFP,
		AuthMethod: princ.AuthMethod,
	}

	// 补全策略求值上下文：clientId 由连接决定，属性查询器接本地热视图。
	c.princ.AuthzCtx.ClientID = clientID
	if c.princ.AuthzCtx.Thing == "" {
		c.princ.AuthzCtx.Thing = princ.Thing
	}
	thing := c.princ.AuthzCtx.Thing
	if thing != "" {
		c.princ.AuthzCtx.ThingAttrs = v
	}
	if len(c.princ.Policies) == 0 {
		c.princ.Policies = policiesFor(v, princ.CertFP, princ.HasFP, thing)
	}

	// iot:Connect 鉴权。资源是 clientId（PRD AUTH-023 的 client/ 类型）。
	if !c.allowedConnect(clientID) {
		return c.rejectConnect(events.ConnAuthFailed, reason.NotAuthorized,
			"策略不允许该 clientId 连接")
	}
	// CONNECT 鉴权已经用完证书上下文。后续策略完全不引用证书变量时，
	// 只把审计事件需要的 CN 留在短命 stages sidecar，随后释放 128 B
	// CertContext。策略快照在连接期不变，因此不会漏掉后续引用。
	if c.princ.AuthzCtx.Cert != nil {
		c.aux.stages.certCN = c.princ.AuthzCtx.Cert.Subject.CommonName
		keepCert := false
		for _, ps := range c.princ.Policies {
			if ps.UsesCertificateVariables() {
				keepCert = true
				break
			}
		}
		if !keepCert {
			c.princ.AuthzCtx.Cert = nil
		}
	}
	// 认证与鉴权这一段到此结束（OBS-148）。两者合成一段而不是分开两个
	// 直方图：它们读的是同一份热视图、量级也相同，而分段的用处是回答
	// "时间花在本地还是花在共识上"，再细分不增加信息。
	c.aux.stages.authMS = msSince(authStart)

	// 抢占所有权。这是第一个有副作用的步骤，故放在最后。
	claimStart := nowMonotonic()
	epoch, err := c.b.opt.Owners.Claim(ctx, clientID, c.b.opt.Node)
	c.aux.stages.ownerClaimMS = msSince(claimStart)
	if err != nil {
		return c.rejectConnect(events.ConnAuthFailed, reason.ServerUnavailable,
			"无法取得会话所有权")
	}
	c.epoch = epoch

	// 客户端回来了，取消它上一次断开留下的待发遗嘱（MQTT-3.1.2.5）。
	// 放在抢占成功之后、恢复会话之前：此刻这个 clientId 已经归本连接，
	// 再晚就可能与定时器触发擦肩而过。
	c.b.cancelWill(clientID)

	// 恢复或新建会话。
	loadStart := nowMonotonic()
	st, present, storedEpoch, expected, loadErr := c.restoreSession(ctx, cp, clientID, epoch)
	c.aux.stages.sessionLoadMS = msSince(loadStart)
	if loadErr != nil {
		// 远端 session cell 不可读时不能把“未知”当成“不存在”，否则随后
		// Save 会用一份空会话覆盖原订阅与离线队列。Claim 已经成功，拒绝
		// 前尽力归还；epoch 围栏保证迟到 Release 不会删掉更新的 owner。
		_ = c.b.opt.Owners.Release(ctx, clientID, epoch)
		return c.rejectConnect(events.ConnStoreFailed, reason.ServerUnavailable,
			"无法读取持久会话，拒绝连接以免覆盖未知状态")
	}
	// 过期间隔为 0 意味着这份状态只属于本次连接。这个判定要在运行时
	// 登记之前落定，否则 DISCONNECT 那条路径会发出一条复制的 Delete。
	// 这些限制属于本次网络连接，不能沿用持久会话上次协商的值或别名表。
	st.Props = session.Props{}
	if c.ver == packet.V5 {
		st.Props = session.Props{
			ReceiveMaximum:    cp.Props.ReceiveMaximum,
			MaximumPacketSize: cp.Props.MaximumPacketSize,
			TopicAliasMaximum: cp.Props.TopicAliasMaximum,
			RequestProblem:    cp.Props.RequestProblem != 0,
			RequestResponse:   cp.Props.RequestResponse != 0,
		}
	}
	c.persistSession = st.ExpiryInterval > 0
	// Offline entries remain in the store until atomically claimed after CONNACK.
	st.Queued = st.PendingQueued
	st.PendingQueued = nil
	c.rt = session.NewRuntime(st, c.nc, c.b.opt.OutboundBuffer)
	// cleanup owns the connection quota as soon as a runtime exists, including
	// every rejection below. Earlier failures are still covered by the defer.
	releaseConn = false
	c.rt.SetOnClose(func(cluster.EvictReason) { _ = c.nc.Close() })

	c.keepAliveMs = c.effectiveKeepAliveMs(cp.KeepAlive)

	// 登记索引并同步断开被抢占的旧连接。
	//
	// 本地抢占必须在这里同步处理，不能依赖所有权的驱逐通知：
	// 通知是异步的，等它到达时索引已经指向新连接，按 clientId 就再也
	// 找不到旧连接了。驱逐通知仍然有用——它覆盖新连接落在另一个节点
	// 以及运维主动踢出这两种情形。
	prev, adopted := c.b.register(c)
	// register 判定本次恢复读到的快照已不权威时，索引仍指向在位那条连接。
	//
	// 这里**不驱逐它**：驱逐加拒绝等于设备彻底掉线，而拒绝的全部意思是
	// 「这一次重连请重来」——在位那条还能继续服务，它自己的清理会把持久
	// 检查点标成断开。此前这两行与 register 的注释正好相反。
	if retry := c.retry.Load(); retry != nil && retry.preserveCheckpoint {
		return c.rejectConnect(events.ConnStoreFailed, reason.ServerUnavailable,
			"会话交接状态已改变，请重试以重新加载持久检查点")
	}
	// 先切换索引，再删除旧持久记录。索引切换之后旧连接的会话写入一律
	// 被拒（enterSessionWrite 判定失败），还在途的那一次由下面的
	// drainSessionWrites 等到落定。反过来先 Delete，会被仍在退出的旧
	// 连接 Save 复活（MQTT-142）。
	// 非持久会话顶掉一条旧的持久记录时，那条记录仍然要删；但全新的
	// clientId 不该为此付一次写入——集群下它是一轮共识，而压测里
	// 每条连接都是全新的 clientId（CLU-128）。持久会话的 clean start
	// 由下面的 Replace 原子处理，不走这里。
	if storedEpoch.Valid() && !c.persistSession {
		// 删除要带**那条记录自己的 epoch**，不是刚抢到的新 epoch。
		//
		// 存储层的删除围栏用的是相等而非小于（见 store.SessionStore.Delete
		// 的说明：删除是破坏性操作，只有持有当前 epoch 的连接才有权删），
		// 所以拿新 epoch 去删永远返回 ErrStaleEpoch——记录留在那里，而
		// 调用方把错误丢掉了，于是切到清洁会话的设备会在存储里留下一条
		// 持久记录，它持有的订阅不在路由表里。确定性模拟报的"路由泄漏"
		// 与"配额泄漏"就是它（CLU-129）。
		//
		// 带上旧 epoch 之后围栏仍然成立：Load 与 Delete 之间若有人写进
		// 一条更新的记录，相等判定自然不成立，这一次删除就该被拒。
		//
		// 这一次失败不拒绝连接：本次会话是连接本地的，没有任何东西
		// 依赖那条旧记录消失。留下的后果是一条过期记录多活一会儿，
		// 由会话过期清理收走。失败本身经事件字段上报。
		//
		// 删除之前要等被抢占的那条连接把在途会话写入写完。它那次写入
		// 带的是旧 epoch，而本次连接是非持久的、什么都不写，于是存储
		// 里的 epoch 仍是旧的——写入围栏放行，Save 落在 Delete 之后就
		// 把这条已删的记录复活了（MQTT-142）。等待放在这里而不是
		// register 里面：register 持索引写锁，而那把锁上有投递热路径的
		// 读者（b.lookup），一轮共识的等待不能压在它上面。
		if prev != nil && prev != c {
			prev.drainSessionWrites()
		}
		_ = c.timedSessionWrite(func() error {
			return c.b.opt.Sessions.Delete(ctx, clientID, storedEpoch)
		})
	}

	// 接管本节点上的同 clientId 连接时，会话的权威是它的运行时而不是存储。
	// 快照在 register 里、索引可见之前取走。
	if adopted {
		present = true
	}

	// 没有续上任何会话时，路由表里为这个 clientId 残留的订阅都是上一代的
	// 孤儿，必须连同它们占的全局额度一起清掉。
	//
	// 到这里 present 的含义已经确定：要么从存储恢复，要么接管了本节点上
	// 的活连接，两种情形下路由表里的订阅都正是本会话当前持有的那些。
	// 反过来，present 为假就意味着本会话是全新的，而路由表里仍可能留着
	// 旧订阅——clean start 是一种，更隐蔽的一种是**存储中的会话已过期**：
	// 过期只是让恢复落空，没有人去摘掉路由表里的订阅，于是订阅连同额度
	// 一起永久留下。表现为新会话订阅同一个主题时额度加一而路由表不变
	// （就地替换），全局额度就此多出一份；上限是全局 50 万，耗尽之后
	// 整个 broker 不能再新增订阅。确定性模拟在随机种子深扫里报的
	// 「配额比路由表多」就是它。
	//
	// 放在登记与接管**之后**而不是 restoreSession 里：那时还不知道会不会
	// 接管到一个活连接，而接管的订阅集正是从路由表之外（对方运行时）来的，
	// 先清就把它们一起清掉了。
	if !present {
		c.b.opt.Limiter.Release(quota.Subscriptions, "",
			c.b.opt.Router.RemoveClient(clientID))
	}

	// 先把新会话以新 epoch 落盘，再断开旧连接。
	//
	// 顺序颠倒会让旧连接的清理覆盖掉新会话：存储的 epoch 围栏比较的是
	// 「已存储的 epoch」，只有新 epoch 先落盘，旧连接后到的写入才会被拒。
	if c.persistSession {
		var werr error
		if cp.CleanStart {
			werr = c.timedSessionWrite(func() error {
				return c.b.opt.Sessions.Replace(ctx, st)
			})
		} else {
			// 这次 Save **不碰队列**（约定：Queued 为 nil，MQTT-136）。
			//
			// st.Queued 是 restoreSession 里 Load 回来的那一份快照，而
			// Save 对非 nil 的约定是「先清空再写回」。于是 Load 与这里
			// 之间盘上新追加的记录会被静默抹掉——而那个窗口里设备还算
			// 离线（CONNACK 没发出，deliverTo 按离线处置），发给它的
			// QoS 1 正是走 AppendQueued 落在盘上的。与 MQTT-135 在断开
			// 那一侧修的是同一个形状：约定写对了，调用方没照着做。
			//
			// 快照里那些记录不必补回去：它们本来就还在盘上（Load 不摘
			// 记录），而 flushQueued 以盘上那份为权威、把内存这份丢掉。
			//
			// 用副本而不是改 st 本身：st 已经交给 c.rt（上面的
			// NewRuntime），管理面的 QueuedSnapshot 在它自己的锁里读
			// 这个字段，在锁外改它是一条数据竞态。
			toSave := *st
			toSave.PendingQueued = c.rt.QueuedSnapshot()
			toSave.Queued = nil
			werr = c.timedSessionWrite(func() error {
				var liveEpoch cluster.Epoch
				if adopted && prev != nil {
					liveEpoch = prev.epoch
				}
				return c.b.opt.Sessions.SaveResumed(ctx, &toSave, expected, liveEpoch)
			})
		}
		// 写不进去必须拒绝；围栏判的「陈旧」在 epoch 全局有序时
		// 同样必须拒绝。
		//
		// 这两者在集群下的含义完全不同。写不进去是复制层此刻不可用
		// （没有 leader、失去多数派、提案超时），回成功的 CONNACK 就是
		// 谎称会话已持久（CLU-130）。而「陈旧」是围栏说存储里那份更新
		// ——旧实现中这个判定不可据以行动：epoch 由各节点的本地所有权表
		// 发放，term 恒为 1、序号各自递增，所以设备从节点 a 换到节点 c
		// 重连时会被误判成陈旧（CLU-131）。下面记录的是该缺陷的来路。
		//
		// 这正是三进程验收抓到的那一条：`tests/cluster/run.sh` 的持久
		// 会话跨节点那一段里，设备重连到另一个节点时 CONNACK 回了原因码
		// 3。此前这条路径上的错误被 `_ =` 丢掉了，所以它在功能上看不出
		// 来——会话状态本来就在本地副本里读得到，队列也补发得出去，唯一
		// 的后果是存储里那条记录的 epoch 与 owner 没更新，而那意味着围栏
		// 从此失效。
		//
		// ShardOwnership（CLU-137）已使 epoch 全局有序，所以集群下
		// 陈旧的真正含义就是「这个 clientId 已被别处的新连接接管」。
		// AuthoritativeEpoch 仅为滚动升级与旧实现保留兼容开关。
		if errors.Is(werr, session.ErrCheckpointChanged) {
			// 提交时存储里那份已经不是我们读到的那份了：要么本地副本当时
			// 还没追平（集群下的常态，契约 05 要求本地读而判定在 apply 时
			// 做），要么旧 owner 在我们读完之后又提交了一次。两种情形的
			// 处置相同——**不要把这份过旧的快照写回去**，连拒绝时的清理
			// 也不要（preserveCheckpoint），否则会抹掉已提交的积压与协议
			// 状态。设备退避一秒重连，那时副本已追平。
			//
			// 这里**必须**驱逐被抢占的那条：register 已经把索引指向本连接
			// 并完成了接管，不驱逐就留下一条「活着但按 clientId 找不到」的
			// 连接（CLU-130）。与 register 自己那条拒绝路径不同——那一处
			// 索引根本没换，所以在位的那条要留着继续服务。
			c.retryState().preserveCheckpoint = true
			if prev != nil && prev != c {
				prev.evict(reason.SessionTakenOver, cluster.EvictTakenOver)
			}
			return c.rejectConnect(events.ConnStoreFailed, reason.ServerUnavailable,
				"会话检查点已变化，请重试恢复")
		}
		staleWrite := errors.Is(werr, cluster.ErrStaleEpoch)
		if werr != nil && (!staleWrite || c.b.opt.AuthoritativeEpoch) {
			// 持久会话落盘失败就不能回成功的 CONNACK（CLU-130）。
			//
			// 拒绝之前先把本连接降级为非持久：接下来的 close 会走
			// persist 的非持久分支，于是不会再发一次注定失败的写入，
			// 并且会把所有权与订阅额度一起还掉——下一次 CONNECT 才
			// 能干净地重新抢占。
			//
			// 不选"照常接受、只记一条指标"：那样设备以为自己的会话
			// 已经跨节点可恢复，而这个节点一死它就不见了，而且不报错。
			// 被拒的设备会按退避重连，而 connect_rate_per_client
			// 本身就是 1/秒，不会形成风暴。
			c.persistSession = false
			// 被抢占的那条连接仍然要断开，尽管本次连接要被拒。
			//
			// register 已经把索引指向本连接，旧连接从此按 clientId
			// 找不到了：不断开它就留下一条"活着但谁也找不到"的连接
			// ——它继续收发消息，而下一次 CONNECT 的 lookup 查不到它，
			// 于是不会再驱逐它，同一个 clientId 从此有两条活连接。
			// 正常路径上这一步在落盘之后（见上面那段关于顺序的说明），
			// 而这里没有落盘成功，那个顺序的理由不成立。
			if prev != nil && prev != c {
				prev.evict(reason.SessionTakenOver, cluster.EvictTakenOver)
			}
			return c.rejectConnect(events.ConnStoreFailed, reason.ServerUnavailable,
				"会话无法持久化，拒绝连接以免谎称会话已持久")
		}
	}
	// Validate and fence the checkpoint before any budget rejection can persist it.
	// Local takeover transfers the old runtime's reservation in adoptLive.
	// Bind only afterwards so a restored copy is not charged a second time.
	// The connection remains unavailable for delivery until CONNACK.
	queueErr := session.CheckQueuedLimit(c.b.opt.Limiter.Limit(quota.QueuedPerSession), c.rt.QueuedSnapshot())
	if queueErr == nil {
		queueErr = c.rt.BindQueueBudget(c.b.queueBudget)
	}
	if queueErr != nil {
		if prev != nil && prev != c {
			prev.evict(reason.SessionTakenOver, cluster.EvictTakenOver)
		}
		return c.rejectConnect(events.ConnThrottled, reason.QuotaExceeded,
			"会话待发队列超限或本节点待发内存预算已用尽")
	}

	if prev != nil && prev != c {
		prev.evict(reason.SessionTakenOver, cluster.EvictTakenOver)
	}
	// 通知其他节点：这个 clientId 归本节点了。
	//
	// 放在本地抢占之后：先把本节点收拾干净，再去管别人，否则
	// 「广播出去了而本地还双着」这种状态会在日志里很难解释。
	if c.b.opt.OnTakeover != nil {
		c.b.opt.OnTakeover(clientID)
	}

	ack := &packet.Connack{SessionPresent: present, Code: reason.Success}
	if c.ver == packet.V5 {
		c.fillConnackProps(ack, assigned, clientID)
	}
	if err := c.sendConnack(ack); err != nil {
		return err
	}
	// CONNACK is written before publishing the connection as online. Even an
	// immediate recovery failure must not send DISCONNECT ahead of CONNACK.
	c.acked.Store(true)
	c.emitConn(events.ConnAccepted, reason.Success, "")

	// 持久会话恢复后重放其订阅到路由表，重投未确认的出站消息，再下发离线队列。
	// 先重投再刷队列：在途的那些已经占着接收窗口，队列里的要等窗口有空位。
	if present {
		c.replaySubscriptions(st)
		c.seedInboundQuota()
		c.redeliverInflight()
		c.flushQueued()
	}
	return nil
}

// allowedConnect 对 iot:Connect 做鉴权。
func (c *conn) allowedConnect(clientID string) bool {
	return c.allowed(authz.ActConnect, clientID)
}

// rejectConnect 发送失败的 CONNACK 并关闭连接。
func (c *conn) rejectConnect(res events.ConnResult, rc reason.Code, text string) error {
	c.sendDirect(&packet.Connack{Code: rc})
	c.emitConn(res, rc, text)
	c.close(rc, cluster.EvictAdministrative)
	return reason.Errorf(rc, "%s", text)
}

// restoreSession 恢复持久会话或新建一个。
//
// 返回的第二个值即 CONNACK 的 Session Present 标志；第三个是存储里
// 那条旧记录的 epoch（没有旧记录时为 ZeroEpoch），调用方据此决定要不要
// 、以及用什么 epoch 去删它。
func (c *conn) restoreSession(ctx context.Context, cp *packet.Connect,
	clientID string, epoch cluster.Epoch,
) (*session.State, bool, cluster.Epoch, *session.State, error) {
	expiry := uint32(0)
	if c.ver == packet.V5 {
		if cp.Props.Has(packet.PropSessionExpiry) {
			expiry = cp.Props.SessionExpiry
		}
	} else if !cp.CleanStart {
		// 3.1.1 没有过期间隔：非 clean session 即永久保留，
		// 这里以一个明确的默认值表达，避免「0 表示立即删除」的歧义。
		expiry = defaultSessionExpiry311
	}

	storedEpoch := cluster.ZeroEpoch
	old, ok, err := c.loadClaimedSession(ctx, clientID, epoch)
	if err != nil {
		return nil, false, cluster.ZeroEpoch, nil, err
	}
	var expected *session.State
	if ok {
		expected = old.Clone()
		// 先记下旧记录的 epoch：续上会话那一支马上就会把它改成新的。
		storedEpoch = old.Epoch
		if !cp.CleanStart && expiry > 0 && !old.Expired(c.b.opt.Now()) {
			old.Epoch = epoch
			old.Owner = c.b.opt.Node
			old.ProtoVer = byte(c.ver)
			old.CleanStart = false
			old.ExpiryInterval = expiry
			old.KeepAlive = cp.KeepAlive
			old.DisconnectUnixMs = 0
			c.applyWill(old, cp)
			return old, true, storedEpoch, expected, nil
		}
		// 会话不再续上（clean start 或已过期）。存储里还记着的在途额度
		// 要在这里还：这两条路径都不会走到旧连接的 persist。进程重启后
		// 计数器是空的，Release 钳到 0，多还无害。
		c.releaseInflightQuota(len(old.Inflight))
		// 入站去重额度同理（QTA-020、MQTT-149）。漏掉这一句的后果是
		// **离线持久会话被 clean start 清掉之后额度永久挂着**：持久会话
		// 断开时刻意不还（记录留在存储里继续生效），而这里把那条记录删了
		// 却没还计数，于是上限取 1 时新会话第一条 QoS 2 就撞 QuotaExceeded。
		// 活连接那一侧由 adoptLive 还，与上一行的出站是同一对关系。
		c.releaseInboundQuota(len(old.InboundUnacked))
	}
	// 新会话：clean start 时须先清掉存储里可能残留的旧状态。
	//
	// 路由表里的残留订阅不在这里摘：它与「会话已过期」是同一件事，
	// 统一由 handleConnect 在接管判定之后处理（见那里的说明）。
	st := &session.State{
		ClientID:       clientID,
		Epoch:          epoch,
		Owner:          c.b.opt.Node,
		ProtoVer:       byte(c.ver),
		CleanStart:     cp.CleanStart,
		ExpiryInterval: expiry,
		KeepAlive:      cp.KeepAlive,
		Thing:          c.princ.AuthzCtx.Thing,
		CreatedUnixMs:  c.b.opt.Now(),
	}
	c.applyWill(st, cp)
	return st, false, storedEpoch, expected, nil
}

type claimedSessionLoader interface {
	LoadClaimed(context.Context, string, cluster.Epoch) (*session.State, bool, error)
}

func (c *conn) loadClaimedSession(ctx context.Context, clientID string,
	epoch cluster.Epoch,
) (*session.State, bool, error) {
	if loader, ok := c.b.opt.Sessions.(claimedSessionLoader); ok {
		return loader.LoadClaimed(ctx, clientID, epoch)
	}
	return c.b.opt.Sessions.Load(ctx, clientID)
}

// adoptLive takes the latest runtime state during local takeover. Even with
// synchronous checkpoints, an in-progress mutation may not have reached storage.
// The caller holds the previous connection's delivery lock and the client index
// lock, so a committed queue claim cannot be copied before its runtime update.
func (c *conn) adoptLive(prev *conn) bool {
	if prev == nil || prev == c || prev.rt == nil {
		return false
	}
	// clean start 要的是丢弃旧会话，不是接管它。路由表里旧连接留下的
	// 订阅由 handleConnect 在 present 落定之后清掉。
	//
	// 在途额度在这里还。旧连接的 persist 随后会发现索引已经指向新连接
	// 而提前返回，不会再还一次。
	if c.rt.State().CleanStart {
		c.releaseInflightQuota(len(prev.rt.InflightSnapshot()))
		// 入站去重记录同样随 clean start 丢掉，额度要跟着还（QTA-020）。
		// 旧连接的 persist 到不了归还那一步：索引已经指向本连接，它的
		// enterSessionWrite 会判定失败而直接返回。
		c.releaseInboundQuota(len(prev.rt.InboundSnapshot()))
		return false
	}
	// 正在拆解的连接同样要接：它的运行时**永远**比存储新。
	//
	// 这里曾经按"已开始关闭就退回去读存储"处理，那是错的，而且错得很隐蔽：
	// 旧连接在本次连接期间新增的订阅只在内存里，它的 persist 又因为索引
	// 已指向新连接而提前返回（不得改动共享状态），于是那几条订阅永远不会
	// 落盘。新连接读存储拿到的是更旧的集合，会话从此比路由表少几条——
	// 等设备重新订阅那几条时，会话以为是新订阅而路由表就地替换，全局额度
	// 多出一份。深扫里那个"再等 3 秒也不收敛"的永久分叉就是这条路径。
	//
	// 接过来之后额度仍然对得上：重放按路由表缺不缺来占（见
	// replaySubscriptions），所以清洁会话那半边——persist 已摘掉订阅并
	// 归还额度——也会被正确地重新占上。
	if err := c.rt.ReplaceSubscriptions(c.epoch, prev.rt.SubscriptionsSnapshot()); err != nil {
		return false
	}
	// 在途表与待发队列同样以运行时为准，不回存储读。
	//
	// Checkpoints can still be in flight; local handoff uses the runtime state.
	inflight := prev.rt.InflightSnapshot()
	if err := c.rt.ReplaceInflight(c.epoch, inflight); err != nil {
		return false
	}
	if err := c.rt.AdoptQueued(c.epoch, prev.rt); err != nil {
		return false
	}
	// 入站 QoS 2 的去重表同样以运行时为准：不接过来的话，设备在重连后
	// 重发的那条 PUBLISH 会被当成新消息投第二遍。
	//
	// 这些状态更新查的是同一个 c.epoch 对同一份 state，所以它们要么一起
	// 成功要么一起失败——真正的闸门是第一处。错误仍然逐处检查而不是
	// `_ =` 掉：本仓库在 CLU-129 上为"把 epoch 错误丢掉"付过代价，而留
	// 一处不检查的话，哪天 Replace 的前置条件不再相同就没有人会发现。
	// Replace the entire inbound state, including an empty pending set. Merging
	// would resurrect completed publishes from the earlier storage load.
	if err := c.rt.AdoptInbound(c.epoch, prev.rt); err != nil {
		return false
	}

	c.seedPacketIDs(inflight)
	return true
}

// defaultSessionExpiry311 是 3.1.1 非 clean session 的默认过期间隔。
//
// 规范本身没有过期概念，但服务端不能无限保留；取与 AWS 默认一致的 1 小时，
// 并在用户文档说明（PRD QTA-024）。
const defaultSessionExpiry311 = 3600

// effectiveKeepAliveMs 推导读超时。
//
// 客户端请求小于 30 秒时提升到 30 秒；0 表示不启用保活。
// 超时窗口按规范取 1.5 倍（MQTT-3.1.2.10）。
func (c *conn) effectiveKeepAliveMs(requested uint16) uint32 {
	ka := int64(requested)
	if ka == 0 {
		return 0
	}
	if ka < minKeepAliveSeconds {
		ka = minKeepAliveSeconds
	}
	if ka > maxKeepAliveSeconds {
		ka = maxKeepAliveSeconds
	}
	ms := float64(ka) * 1000 * c.b.opt.KeepAliveGraceFactor
	const maxUint32 = ^uint32(0)
	if ms >= float64(maxUint32) {
		return maxUint32
	}
	return uint32(ms)
}

const (
	minKeepAliveSeconds = 30
	maxKeepAliveSeconds = 1200
)

// fillConnackProps 填充 MQTT 5 的 CONNACK 属性，向客户端声明服务端能力。
//
// 注意没有设置 Maximum QoS：该属性只能取 0 或 1，而本实现支持 QoS 2
// （相对 AWS 的超集，PRD CMP-010）。按规范，服务端支持 QoS 2 时应省略
// 该属性而不是写一个会误导客户端的值。
func (c *conn) fillConnackProps(ack *packet.Connack, assigned bool, clientID string) {
	lim := c.b.opt.Limiter
	if assigned {
		ack.Props.AssignedClientID = []byte(clientID)
		ack.Props.Set(packet.PropAssignedClientID)
	}
	if n := lim.Limit(quota.OutboundInflight); n > 0 {
		ack.Props.ReceiveMaximum = uint16(n)
		ack.Props.Set(packet.PropReceiveMaximum)
	}
	if n := lim.Limit(quota.PacketSize); n > 0 {
		ack.Props.MaximumPacketSize = uint32(n)
		ack.Props.Set(packet.PropMaximumPacketSize)
	}
	if n := lim.Limit(quota.TopicAliasMax); n > 0 {
		ack.Props.TopicAliasMaximum = uint16(n)
		ack.Props.Set(packet.PropTopicAliasMaximum)
	}
	ack.Props.RetainAvailable = 1
	ack.Props.Set(packet.PropRetainAvailable)
	ack.Props.WildcardSubAvail = 1
	ack.Props.Set(packet.PropWildcardSubAvail)
	ack.Props.SubIDAvail = 1
	ack.Props.Set(packet.PropSubIDAvail)
	ack.Props.SharedSubAvail = 1
	ack.Props.Set(packet.PropSharedSubAvail)
}

// replaySubscriptions 把恢复的会话订阅重放到路由表。
func (c *conn) replaySubscriptions(st *session.State) {
	// 每连接额度要跟着重放一起恢复。
	//
	// 它在断开时按会话订阅数归还了，重连后若不补回来，这个连接就能在
	// 已有 N 条恢复订阅之上再加满一整份额度。
	if n := len(st.Subscriptions); n > 0 {
		c.b.opt.Limiter.Acquire(quota.SubsPerConn, st.ClientID, n)
	}
	for _, s := range st.Subscriptions {
		filter := s.Filter
		if s.Share != "" {
			filter = "$share/" + s.Share + "/" + s.Filter
		}
		// 全局额度按"这一条是不是真的要往路由表里新加"来占。
		//
		// 常见情形是不占：持久会话断开期间订阅一直留在路由表里，额度也
		// 从未归还，重放只是就地替换。但有两种情形是真的要新加，而它们
		// 此前都在白拿路由表条目——① 节点重启：路由表是内存的，从 bbolt
		// 恢复出来的持久会话重放时路由表是空的，于是额度永久少记（下次
		// 重订阅同一条时才被当成新订阅补上，到那时账已经歪了）；
		// ② 接管一个清洁会话：它的 persist 已经把订阅从路由表摘掉并归还
		// 了额度，而接过来的运行时状态里还有。
		// 两种都只能问路由表，问会话会给出相反的答案。
		if !c.b.opt.Router.Has(st.ClientID, filter) {
			c.b.opt.Limiter.Acquire(quota.Subscriptions, "", 1)
		}
		_ = c.b.opt.Router.Subscribe(router.Subscription{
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

// flushQueued atomically claims offline messages into a durable online backlog.
func (c *conn) flushQueued() {
	if c.rt == nil {
		return
	}
	c.retryState().deliveryMu.Lock()
	if !c.enterSessionWrite(nil) {
		c.retryState().deliveryMu.Unlock()
		return
	}
	st := c.rt.CloneState()
	st.PendingQueued = st.Queued
	st.Queued = nil
	var queued []session.QueuedMsg
	var err error
	if c.persistSession {
		queued, err = c.b.opt.Sessions.ClaimQueued(st)
		// A timeout may follow a committed transaction. Never overwrite its
		// durable backlog with the pre-claim runtime during disconnect cleanup.
		if err != nil {
			c.retryState().preserveCheckpoint = true
		}
	}
	if err == nil && c.persistSession {
		err = session.CheckQueuedLimit(c.b.opt.Limiter.Limit(quota.QueuedPerSession), queued)
		if err == nil {
			err = c.rt.ReplaceQueued(c.epoch, queued)
		}
		if err != nil {
			c.retryState().preserveCheckpoint = true
		}
	}
	c.exitSessionWrite()
	c.retryState().deliveryMu.Unlock()
	if err != nil {
		c.storageFailure(err)
		return
	}
	c.promoteQueued()
}

// assignClientID 为空 clientId 的 MQTT 5 连接分配一个标识。
func (b *Broker) assignClientID() string {
	n := b.assigned.Add(1)
	var buf [24]byte
	out := append(buf[:0], "auto-"...)
	out = appendUint(out, uint64(n))
	return string(out)
}

func appendUint(dst []byte, v uint64) []byte {
	if v == 0 {
		return append(dst, '0')
	}
	var tmp [20]byte
	i := len(tmp)
	for v > 0 {
		i--
		tmp[i] = byte('0' + v%10)
		v /= 10
	}
	return append(dst, tmp[i:]...)
}
