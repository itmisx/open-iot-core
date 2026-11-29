// Package session 实现会话状态与会话运行时的分离（契约 04）。
//
// 这是契约清单里事后代价最高的一条。绝大多数单机 broker 把 net.Conn、
// chan、sync.Mutex 直接塞进 session 结构体；一旦如此，持久会话落盘、
// 会话迁移、跨节点接管、控制台的会话快照全部无从下手。而会话结构体是
// 全系统引用最密集的类型，拆分它意味着协议状态机、投递、保活、流控、
// 持久化、指标采集全改一遍，且极易引入并发竞态——等于重写 broker。
//
// 因此本包把两者彻底分开：
//   - SessionState 是纯数据，可序列化、可复制、可跨节点搬运；
//   - SessionRuntime 持有连接与 goroutine，不可序列化，生命周期短于 State。
package session

import "github.com/itmisx/open-iot-core/internal/cluster"

// InflightState 是一条出站未确认消息所处的阶段。
type InflightState uint8

const (
	// AwaitPuback 是 QoS 1 已发出、等待 PUBACK。
	AwaitPuback InflightState = iota
	// AwaitPubrec 是 QoS 2 已发出、等待 PUBREC。
	AwaitPubrec
	// AwaitPubcomp 是 QoS 2 已发 PUBREL、等待 PUBCOMP。
	AwaitPubcomp
)

// Subscription 是会话持有的一条订阅。
type Subscription struct {
	Filter string
	// Share 非空表示这是共享订阅的成员，Filter 为其内层过滤器。
	// 共享订阅的组成员由契约 10 的 SharedGroups 管理，此处仅记录以便重放。
	Share          string
	QoS            uint8
	NoLocal        bool
	RetainAsPub    bool
	RetainHandling uint8
	ID             uint32
}

// InflightMsg 是一条出站未确认消息。
type InflightMsg struct {
	Retain   bool
	PacketID uint16
	QoS      uint8
	Dup      bool
	State    InflightState
	Topic    string
	Payload  []byte
	// Props 是已编码的 MQTT 5 属性，原样保存以便重传时逐字节一致。
	Props []byte
	// Retries 是已重传次数，用于退避（retryDelay）与放弃判定。
	Retries uint16
	// ExpiryUnixMs 是放弃重试的时刻：首次发出后的重试预算与消息过期时刻
	// 取较早者，0 表示不放弃。只用于超时与过期判定，禁止用于比较消息
	// 先后（契约 08）。
	ExpiryUnixMs int64
	// 以下三项都**没有读取方，也不再写入**，保留只为让已落盘的记录仍能
	// 解出来（见本文件末尾那段说明）。不要读它们，也不要「补上」写入。
	//
	// SentUnixMs 曾声称是「最近一次发出的时刻」，而重投的时刻判定其实在
	// AfterFunc 定时器加 retryDelay(Retries) 那条路上，从来没有人读它；
	// 更要紧的是它连写都不全——resumePendingInflight 发了消息却不记
	// （那是有意的，见那里的说明），所以它的值本身就是假的。
	// Origin 与 Seq 曾声称「消息顺序由 (Origin, Seq) 确定」，而会话状态里
	// 这两项**一次也没被写过**，恒为零值；跨节点顺序是 cluster.Frame 上的
	// 同名字段在管，与这里无关。
	SentUnixMs int64          `json:"SentUnixMs,omitempty"`
	Origin     cluster.NodeID `json:"Origin,omitempty"`
	Seq        uint64         `json:"Seq,omitempty"`
}

// QueuedMsg 是一条离线队列中的消息。
type QueuedMsg struct {
	QoS     uint8
	Retain  bool
	Topic   string
	Payload []byte
	Props   []byte
	// SubIDs 是命中的订阅标识符，投递时须随 PUBLISH 回传。
	SubIDs       []uint32
	ExpiryUnixMs int64
	// 与 InflightMsg 的同名两项一样：没有读取方、从未被写入，保留只为让
	// 已落盘的记录仍能解出来。
	Origin cluster.NodeID `json:"Origin,omitempty"`
	Seq    uint64         `json:"Seq,omitempty"`
}

// TopicAlias 是一条主题别名映射。
type TopicAlias struct {
	Alias uint16
	Topic string
}

// WillMsg 是遗嘱消息。
type WillMsg struct {
	Topic         string
	Payload       []byte
	Props         []byte
	QoS           uint8
	Retain        bool
	DelaySeconds  uint32
	ExpirySeconds uint32
}

// Props 是 MQTT 5 协商出的会话级参数。
type Props struct {
	ReceiveMaximum    uint16
	MaximumPacketSize uint32
	TopicAliasMaximum uint16
	RequestProblem    bool
	RequestResponse   bool
	// InboundAliases 是客户端建立的别名表（客户端发往服务端方向）。
	InboundAliases []TopicAlias
	// OutboundAliases 是服务端建立的别名表。
	OutboundAliases []TopicAlias
}

// State 是一个 MQTT 会话的全部持久状态。
//
// 本结构体必须保持为纯数据：禁止出现 net.Conn、chan、func、sync.*、
// unsafe.Pointer，也不使用指针字段（遗嘱以 HasWill 加值字段表达，
// 而非 *WillMsg），以便 CI 的字段类型白名单检查足够简单可靠
// （PRD ARCH-018、ARCH-053、TST-058）。
//
// 一切涉及会话状态变更的操作都必须携带并校验 Epoch，单机下的本地操作
// 也不例外（PRD ARCH-011）。
type InboundPublish struct {
	PacketID uint16
	Message  QueuedMsg
}

type State struct {
	ClientID string
	// Epoch 是本会话持有的所有权围栏令牌（契约 01）。
	Epoch cluster.Epoch
	// Owner 是当前承载本会话的节点。
	Owner cluster.NodeID
	// ProtoVer 是协议级别：4 为 3.1.1，5 为 5.0。
	ProtoVer uint8

	CleanStart bool
	// ExpiryInterval 是会话过期间隔（秒）。0 表示连接断开即删除。
	ExpiryInterval uint32
	KeepAlive      uint16

	// Thing 是认证时解析出的设备名，为空表示该连接未绑定 Thing。
	// 策略变量求值会用到它（PRD AUTH-031）。
	Thing string

	Subscriptions []Subscription
	// Inflight 是出站未确认消息，按发送顺序排列。
	Inflight []InflightMsg
	// Queued 是离线队列。
	Queued []QueuedMsg
	// PendingQueued 是**在线积压**的检查点，与并发追加的离线 Queued 分开存。
	//
	// 分开是必须的：Queued 由发布者协程随时追加，而连接自己要把「在途窗口
	// 满时压回来的那条尾巴」落盘。放在同一个字段里，后者那次写回就会把前者
	// 并发加进来的抹掉——MQTT-135 修的正是这个形状，而它当时是靠「Save 传
	// nil 表示不碰队列」这条约定兜住的，约定写对了实现没照着做。
	PendingQueued []QueuedMsg
	// InboundUnacked 是入站未确认的 QoS 2 报文标识符，用于去重。
	InboundUnacked []uint16
	InboundPending []InboundPublish

	HasWill bool
	Will    WillMsg

	Props Props

	// 时间字段仅用于 TTL、超时与展示，禁止用于比较先后（契约 08）。
	CreatedUnixMs    int64
	DisconnectUnixMs int64
}

// IsV5 报告会话是否为 MQTT 5。
func (s *State) IsV5() bool { return s.ProtoVer == 5 }

// Expired 报告会话是否已超过过期间隔。nowUnixMs 由注入的时钟提供。
func (s *State) Expired(nowUnixMs int64) bool {
	if s.DisconnectUnixMs == 0 {
		return false // 仍在线
	}
	if s.ExpiryInterval == 0 {
		return true
	}
	return nowUnixMs-s.DisconnectUnixMs >= int64(s.ExpiryInterval)*1000
}

// CheckEpoch 校验操作携带的 epoch 是否仍然有效。
//
// 小于当前 epoch 表示本会话已被接管，操作必须被拒绝；
// 大于当前 epoch 表示调用方持有更新的授权，属调用方错误。
func (s *State) CheckEpoch(e cluster.Epoch) error {
	if e != s.Epoch {
		return cluster.ErrStaleEpoch
	}
	return nil
}

// Clone 返回一份深拷贝，其切片与原状态不共享底层数组。
// 会话迁移与控制台快照需要它。
func (s *State) Clone() *State {
	c := *s
	c.PendingQueued = cloneQueued(s.PendingQueued)
	if s.InboundPending != nil {
		c.InboundPending = make([]InboundPublish, len(s.InboundPending))
	}
	for i, p := range s.InboundPending {
		p.Message = cloneQueued([]QueuedMsg{p.Message})[0]
		c.InboundPending[i] = p
	}
	c.Subscriptions = append([]Subscription(nil), s.Subscriptions...)
	c.InboundUnacked = append([]uint16(nil), s.InboundUnacked...)
	c.Inflight = make([]InflightMsg, len(s.Inflight))
	for i, m := range s.Inflight {
		m.Payload = cloneBytes(m.Payload)
		m.Props = cloneBytes(m.Props)
		c.Inflight[i] = m
	}
	c.Queued = make([]QueuedMsg, len(s.Queued))
	for i, m := range s.Queued {
		m.Payload = cloneBytes(m.Payload)
		m.Props = cloneBytes(m.Props)
		m.SubIDs = append([]uint32(nil), m.SubIDs...)
		c.Queued[i] = m
	}
	c.Will.Payload = cloneBytes(s.Will.Payload)
	c.Will.Props = cloneBytes(s.Will.Props)
	c.Props.InboundAliases = append([]TopicAlias(nil), s.Props.InboundAliases...)
	c.Props.OutboundAliases = append([]TopicAlias(nil), s.Props.OutboundAliases...)
	return &c
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

// 为什么退场的字段保留而不是删掉
//
// 会话记录落盘走 JSON，而 store.decodeSession 用的是
// DisallowUnknownFields——这是房规（NFR-060a、API-088、REG-101 都是「未知
// 字段一律报错」），代价是**本结构体的字段只能进、不能出**：删掉一个字段，
// 已落盘的记录里那个键就变成"未知字段"，于是 Load 报错，而 broker 把读不出
// 持久会话当成「拒绝连接以免覆盖未知状态」（见 handleConnect）——升级之后
// 所有持有持久会话的设备被锁在门外，而错误信息指向"读不出持久会话"，不指向
// "有人删了一个字段"。
//
// 所以退场的办法是**退值不退字段**：停止写入、加 omitempty，于是新记录里
// 不再出现这个键，而旧记录照旧解得出（严格解码只拒绝多出来的键，缺键不拒）。
// tag 里的键名必须保持与旧记录一致——换一个拼法（`sent_unix_ms` 一类）与删
// 字段等价，旧记录里那个键又成了未知字段，白绕一圈。只改大小写无妨：
// encoding/json 匹配键名不区分大小写。
//
// 反方向也有一条约束，一并记下：**往本结构体加字段，旧版本的二进制就读不出
// 新记录**。单节点升级不受影响（只有新二进制读），但混版本集群下每个节点读
// 自己那份 bbolt，所以滚动升级期间老节点会拒连那些被新节点改写过的会话。
// 复制那条路径（store/sessionrepl.go）用的是宽容解码，不在此列。
//
// 判据是 store 包里那条「legacy 记录仍可解码」的用例。

func cloneQueued(src []QueuedMsg) []QueuedMsg {
	if src == nil {
		return nil
	}
	out := make([]QueuedMsg, len(src))
	for i, m := range src {
		m.Payload = append([]byte(nil), m.Payload...)
		m.Props = append([]byte(nil), m.Props...)
		m.SubIDs = append([]uint32(nil), m.SubIDs...)
		out[i] = m
	}
	return out
}
