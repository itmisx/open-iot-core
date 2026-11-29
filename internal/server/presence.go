package server

import (
	"context"
	"encoding/json"
	"strconv"
	"sync/atomic"

	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/mqtt/topic"
)

// 设备上下线事件（OBS-010，AWS IoT Core 的 presence lifecycle events）。
//
// 这是契约 11 的第四个消费者，也是四个里唯一一个把事件**发回数据面**的：
// `$aws/events/presence/connected/{clientId}` 与
// `$aws/events/presence/disconnected/{clientId}`。events 包的包注释里
// 「一个事件源，四个消费者：$aws/events 保留主题、控制台实时流、审计日志、
// 指标聚合」说的就是它——在此之前它只在注释里存在：主题分类认得这个形状
// （topic.Classify 把它归为 ClassReservedExact）、路由表容得下对它的通配符
// 订阅，而全仓库没有一行代码往上面发过东西。于是订阅它**不报错也收不到**，
// 这比直接拒绝订阅更难发现。
//
// 为什么放在 server 而不是 broker：broker 的输出面只有事件总线（契约 11），
// 它不认识 presence 这件事，也不该为了发一条自己的事件去订阅自己的总线。
// 与被拒日志（connlog.go）、审计（audit.go）同一个安排。
//
// 发布走 broker.PublishInternal，也就是「平台自己发布」那条路：
// 发布侧不做 iot:Publish 判定（发布者是平台），而每个订阅者的 iot:Receive
// 仍然逐条复查（见 broker.deliverTo）。与 AWS 一致——后端应用要收这两个
// 主题，策略里必须有对应的 iot:Subscribe 与 iot:Receive。

const (
	presenceConnectedPrefix    = "$aws/events/presence/connected/"
	presenceDisconnectedPrefix = "$aws/events/presence/disconnected/"
)

// presenceQueueDepth 是 presence 消费者的队列深度。
//
// 取 1024 而不是审计那样的 8192。审计那个要深，是因为它每行一次 fsync，
// 是全系统最慢的消费者；这个消费者只做主题名校验、一次 JSON 编码与一次
// 路由，前两步在本机量到约 360 ns（一次性测量，不是入库基线），所以
// 1024 条的积压在毫秒级就排空。而深度本身要付内存——每条事件 864 字节，
// 1024 条约 0.8 MiB，OBS-162 那次失手正是一次 6 MB 的通道分配造成的。
const presenceQueueDepth = 1024

// presenceStats 是 presence 发布的计数。
//
// 要单独计数，是因为总线的丢弃计数答不了这个问题：`events_dropped_total`
// 按**事件类型**分标签（OBS-161），而连接事件同时还有控制台 SSE 这个订阅者
// ——它跟不上是常态。于是「presence 少发了」与「控制台的事件流不完整」在
// 那个指标上一模一样。
type presenceStats struct {
	connected    atomic.Uint64
	disconnected atomic.Uint64
	// skippedTopic 是放弃发布的条数：clientId 拼不出合法主题名，
	// 或负载编码失败（后者不可能发生，但错误不能无声丢掉）。
	skippedTopic atomic.Uint64
}

// watchPresence 把连接事件翻成 $aws/events/presence 上的消息。
//
// 订阅由调用方建立并传进来，理由见 Run 里那段说明（OBS-161、OBS-162）：
// 留在这里的话，`go` 返回之后设备端口已经在听，而订阅还没建立——那段窗口
// 里的上线事件被 Emit 静默丢掉。这个消费者比另外三个更不能容忍那个窗口：
// 丢掉的不是一行日志，而是「某台设备上线了」这件事本身，而订阅方（后端
// 应用）无从知道自己少收了一条。
//
// **节点关闭时不补发 disconnected**（OBS-170）。`shutdown` 的顺序是先
// `bgStop()` 再 `brk.Close()`，而断开事件是后者逐条驱逐连接时才产出的——
// 那时本协程的 ctx 已经取消，它在下一次 select 就退出了。改成「活到 broker
// 关完」要把这个消费者从 bgStop 的范围里挪出去，而那正是 shutdown 里
// 「不先取消就会把等待拖到超时」那段注释拦的事情；而且本节点的订阅者此刻
// 也在被驱逐，真正收不到的只有别的节点上那些。硬杀（SIGKILL）本来也不会
// 有这些事件，所以订阅方**不能只靠 presence 维护在线表**，这一条写进了
// 两份 README 的已知边界。
func (s *Server) watchPresence(ctx context.Context, ch <-chan events.Event, cancel func()) {
	defer s.wg.Done()
	defer cancel()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			s.publishPresence(&ev)
		}
	}
}

// publishPresence 发布一条 presence 消息，事件不属于上下线时什么都不做。
func (s *Server) publishPresence(ev *events.Event) {
	if ev.Kind != events.KindConn || ev.ClientID == "" {
		return
	}

	var prefix string
	var payload any
	switch {
	case ev.Conn.Result == events.ConnAccepted:
		// 接受事件在 CONNACK 写出之后产出（见 broker 的 handleConnect），
		// 所以这条消息不可能排到那个客户端自己的 CONNACK 前面。
		prefix = presenceConnectedPrefix
		payload = &presenceConnected{
			ClientID:            ev.ClientID,
			ThingName:           ev.Thing,
			Timestamp:           ev.AtUnixMs,
			EventType:           "connected",
			SessionIdentifier:   presenceSession(ev),
			PrincipalIdentifier: ev.Conn.CertFP,
			IPAddress:           presenceIP(ev),
			VersionNumber:       uint64(ev.Conn.Epoch),
		}
	case ev.Conn.Result == events.ConnClosed && ev.Conn.WasOnline:
		// WasOnline 这一项不能省：CONNECT 走到创建会话运行时之后才被拒的
		// 连接（配额超限、会话写不进去）同样产出一条 ConnClosed，而它从未
		// 在线。发出去就是一条没有对应 connected 的 disconnected，而订阅方
		// 正是靠这两条配对来维护「谁在线」。
		prefix = presenceDisconnectedPrefix
		payload = &presenceDisconnected{
			ClientID:                  ev.ClientID,
			ThingName:                 ev.Thing,
			Timestamp:                 ev.AtUnixMs,
			EventType:                 "disconnected",
			SessionIdentifier:         presenceSession(ev),
			PrincipalIdentifier:       ev.Conn.CertFP,
			ClientInitiatedDisconnect: ev.Conn.ClientDisconnect,
			DisconnectReason:          awsDisconnectReason(ev.Conn.ReasonCode, ev.Conn.ClientDisconnect),
			VersionNumber:             uint64(ev.Conn.Epoch),
		}
	default:
		return
	}

	name := prefix + ev.ClientID
	// clientId 直接拼进主题名，所以要按主题名的规则校验它，而不是假定它
	// 合法：MQTT 的 clientId 允许最长 65535 字节的任意 UTF-8（含 + 与 #），
	// 而**主题名里不许有通配符**（MQTT-4.7.0-1）。不校验的后果是往路由表
	// 里塞一个非法主题名，而它在发布侧完全不报错。
	//
	// 不做转义：转义之后 `.../connected/+` 这个订阅就匹配不上它了，而那是
	// 唯一有用的订阅形状。放弃并计数是唯一诚实的处置——**AWS 的行为也是
	// 这个**：它的文档写着「含 # 或 + 的 clientId 收不到 lifecycle events」
	// （2026-11-30 核对）。
	if err := topic.ValidateName([]byte(name), s.limits); err != nil {
		s.presence.skippedTopic.Add(1)
		return
	}
	buf, err := json.Marshal(payload)
	if err != nil {
		// 两个负载结构只有 string、int 与 bool 字段，Marshal 不可能失败。
		// 真失败了也只能放弃这一条，但要落进计数——这里跑在事件消费者上，
		// 没有可以回传错误的对象。
		s.presence.skippedTopic.Add(1)
		return
	}
	// 按 QoS 1 发布。**AWS 的文档没有写 lifecycle events 用哪个 QoS**，所以
	// 这是本实现的选择而不是对齐出来的：QoS 1 让订阅方自己按
	// min(订阅 QoS, 消息 QoS) 决定要不要可靠投递（MQTT-3.8.4），发 QoS 0 会
	// 把这个选择替订阅方做掉。代价要知道：订阅方用持久会话且离线时，这些
	// 消息会进它的离线队列，而集群下每次入队是一条会话分片的 Raft 日志
	// ——那与任何 QoS 1 主题一样，只是 presence 的速率跟着建连速率走。
	// AWS 文档也说明 lifecycle 消息可能重复、可能乱序，与至少一次语义一致。
	s.brk.PublishInternal(name, buf, true)
	if prefix == presenceConnectedPrefix {
		s.presence.connected.Add(1)
	} else {
		s.presence.disconnected.Add(1)
	}
}

// presenceConnected 是 $aws/events/presence/connected/{clientId} 的负载。
//
// 字段名与顺序照 AWS IoT Core 的文档照抄，连 ipAddress 只出现在上线事件里
// 这一点也一样——订阅方多半是直接拿 AWS 的样例写的解析代码。
type presenceConnected struct {
	ClientID string `json:"clientId"`
	// ThingName 是绑定的设备名。
	//
	// AWS 只在 exclusive thing 那个特性下才带这个字段，本实现只要证书绑定了
	// 设备就带——这是刻意的超集：本项目的注册表以设备名为主键，而没有它，
	// 订阅方拿到的只有 clientId 与证书指纹，得自己再查一次才知道是哪台设备。
	// 多一个字段不会破坏按 AWS 样例写的解析代码。
	ThingName string `json:"thingName,omitempty"`
	Timestamp int64  `json:"timestamp"`
	EventType string `json:"eventType"`
	// SessionIdentifier 对同一次会话的上线与下线两条事件相同，见 presenceSession。
	SessionIdentifier string `json:"sessionIdentifier"`
	// PrincipalIdentifier 是证书指纹，与 AWS「TLS 双向认证时放证书 ID」对齐
	// ——AWS 的证书 ID 本身就是证书的 SHA-256。SigV4 接入时为空串，
	// 见 presence.go 顶部的说明。
	PrincipalIdentifier string `json:"principalIdentifier"`
	IPAddress           string `json:"ipAddress"`
	// VersionNumber 取所有权 epoch，来路见本文件末尾那段说明——它必须对
	// 同一次连接的上下线两条**相同**，这是 AWS 的语义。
	VersionNumber uint64 `json:"versionNumber"`
}

// presenceDisconnected 是 $aws/events/presence/disconnected/{clientId} 的负载。
type presenceDisconnected struct {
	ClientID                  string `json:"clientId"`
	ThingName                 string `json:"thingName,omitempty"`
	Timestamp                 int64  `json:"timestamp"`
	EventType                 string `json:"eventType"`
	SessionIdentifier         string `json:"sessionIdentifier"`
	PrincipalIdentifier       string `json:"principalIdentifier"`
	ClientInitiatedDisconnect bool   `json:"clientInitiatedDisconnect"`
	DisconnectReason          string `json:"disconnectReason"`
	VersionNumber             uint64 `json:"versionNumber"`
}

// presenceSession 构造 sessionIdentifier。
//
// 取「节点 ID + 所有权 epoch」：订阅方对它的唯一要求是把同一次会话的上线
// 与下线配成一对，而 epoch 正是本项目里「一次会话所有权」的标识（契约 01），
// 同一条连接的两条事件必然带同一个值。AWS 那边是个 UUID，所以这个串只能
// 当不透明标识用——不要去解析它，格式随实现变。
//
// 为什么带节点 ID：epoch 跨节点不可比（CLU-131），不带的话两个节点可能发出
// 同一个 sessionIdentifier。
func presenceSession(ev *events.Event) string {
	return string(ev.Node) + "-" + strconv.FormatUint(uint64(ev.Conn.Epoch), 16)
}

// versionNumber 取所有权 epoch，这是照 AWS 的语义选的，不是随手取一个
// 单调量：AWS 文档写明「**同一次连接的上线与下线两条消息带同一个
// versionNumber**」，它是每个 clientId 每次连接递增一个的长整数，供订阅方
// 推断**连接之间**的先后（文档同时说明它可能跳号、不保证每次加一）。
// epoch 正好是这个形状——一次所有权授予一个号，同一条连接的两条事件自然
// 相同。用事件总线的 Seq 就错了：那是每条事件一个号，于是同一次连接的两条
// 消息版本不同，按 AWS 样例写的订阅方会把它们当成两次连接。
//
// 一条要记住的偏差：epoch 跨节点可比**取决于 ownership 的实现**。分片
// ownership（cluster.ShardOwnership，CLU-137）发的 epoch 由分片 leader 用真
// Raft term 加 term 内序号产生，全局有序；而回落到 LocalOwnership 时 term 恒
// 为 1、序号各节点各自递增，设备从 a 换到 c 重连时拿到的 epoch 可能比上一次
// **小**（CLU-131）。AWS 那边也不是无条件单调（断开约一小时后重置为 0），
// 所以订阅方本来就不该把它当全序；但这条偏差要写明。

// presenceIP 取对端地址，不带端口。
//
// AWS 的 ipAddress 只有地址。地址无效时回空串而不是 netip 的 "invalid IP"
// ——后者会让订阅方把一个占位字符串当成地址。
func presenceIP(ev *events.Event) string {
	if !ev.Conn.Remote.IsValid() {
		return ""
	}
	return ev.Conn.Remote.Addr().String()
}

// awsDisconnectReason 把 MQTT 原因码翻成 AWS 的 disconnectReason。
//
// clientInitiated 单独传，因为**主动断开与掉线落在同一个原因码上**：
// 客户端发 DISCONNECT 与 TCP 直接断开都走到 NormalDisconnection
// （handleDisconnect 与 closeGraceful），而 AWS 把它们分成
// CLIENT_INITIATED_DISCONNECT 与 CONNECTION_LOST。这个区别对排查有意义
// ——「设备自己走的」与「网络断了」是两种方向，所以 broker 那边专门留了
// 一个标记位来记它（connClientDisconnMask）。
//
// 两个 AWS 取值本实现产出不了，已按 AWS 文档逐条核对过（2026-11-30）：
//   - WEBSOCKET_TTL_EXPIRATION：AWS 指的就是本项目 NET-023 那件事（WebSocket
//     连接时长到期），但这里**分不出来**——到期时发的原因码是
//     NormalDisconnection 或 UseAnotherServer（见 armLifetime），与正常关闭
//     和管理面重定向撞在一起。要产出它得让那条路径带一个自己的信号，而那是
//     接入层的改动，不在本轮内。
//   - CUSTOMAUTH_TTL_EXPIRATION：自定义授权器的凭据 TTL，本实现没有这个概念。
//
// AUTH_ERROR **会**产出：AWS 用它表示「认证或鉴权失败」，并注明前提是
// 「设备在此之前有一条活着的连接」——那正好是这里唯一可能走到的情形
// （CONNECT 阶段失败的连接从未上线，按 WasOnline 根本不发 disconnected）。
//
// 另外 AWS 还有第三个 presence 主题
// `$aws/events/presence/connect_failed/{clientId}`（负载带
// connectFailureReason=AUTHORIZATION_FAILED），本实现**没有**，记在 OBS-171。
func awsDisconnectReason(rc reason.Code, clientInitiated bool) string {
	switch rc {
	case reason.NormalDisconnection:
		// NormalDisconnection 与 Success 是同一个值（0x00），也是 closedRC
		// 没有登记过原因时的默认值，所以「没人登记原因」也落在这里——
		// 那恰好就是对端把连接丢掉的情形。
		if clientInitiated {
			return "CLIENT_INITIATED_DISCONNECT"
		}
		return "CONNECTION_LOST"
	case reason.KeepAliveTimeout:
		return "MQTT_KEEP_ALIVE_TIMEOUT"
	case reason.SessionTakenOver:
		// 同一个 clientId 被另一条连接抢占（本节点或别的节点）。
		return "DUPLICATE_CLIENTID"
	case reason.NotAuthorized, reason.Banned:
		// 证书吊销后的踢出走 NotAuthorized（见 broker.kickByCert）。
		return "FORBIDDEN_ACCESS"
	case reason.BadUserNameOrPassword, reason.BadAuthenticationMethod:
		return "AUTH_ERROR"
	case reason.QuotaExceeded, reason.ConnectionRateExceeded,
		reason.MessageRateTooHigh, reason.ReceiveMaximumExceeded:
		return "THROTTLED"
	case reason.MalformedPacket, reason.ProtocolError,
		reason.UnsupportedProtocolVersion, reason.ClientIdentifierNotValid,
		reason.TopicNameInvalid, reason.TopicFilterInvalid,
		reason.TopicAliasInvalid, reason.PacketTooLarge,
		reason.PayloadFormatInvalid,
		reason.PacketIdentifierInUse, reason.PacketIdentifierNotFound,
		reason.RetainNotSupported, reason.QoSNotSupported,
		reason.SharedSubsNotSupported, reason.WildcardSubsNotSupported,
		reason.SubscriptionIDsNotSupported:
		return "CLIENT_ERROR"
	case reason.AdministrativeAction:
		// 管理面的「踢出连接」走这个码（adminapi 的 KickClient），而 AWS 给
		// 「用 API 断开某条连接」留的是单独一个值，描述与它完全对应。
		return "API_INITIATED_DISCONNECT"
	case reason.ServerShuttingDown,
		reason.UseAnotherServer, reason.ServerMoved, reason.MaximumConnectTime:
		return "SERVER_INITIATED_DISCONNECT"
	case reason.ServerUnavailable, reason.ServerBusy,
		reason.UnspecifiedError, reason.ImplementationSpecificError:
		return "SERVER_ERROR"
	default:
		// 新增原因码时宁可回 UNKNOWN 也不要猜：AWS 自己有这个取值，
		// 而猜错会让订阅方按一个错误的方向排查。
		return "UNKNOWN"
	}
}
