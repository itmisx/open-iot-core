package broker

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itmisx/open-iot-core/internal/authz"
	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/session"
)

// conn 是一个 MQTT 连接。
//
// 每连接只有一个读 goroutine（PRD LANG-005）：写出由共享池完成，
// 后台监听由 broker 持有，因此连接本身不再派生协程。
type conn struct {
	b    *Broker
	nc   net.Conn
	info liveConnInfo
	ver  packet.Version
	// persistSession 为假表示协商出来的会话过期间隔是 0。
	// 这种会话只存在于连接运行时，不得产生任何复制写入。
	// 与 ver 一起填入 compact transport 后的两个对齐字节。
	persistSession bool
	// aux 合并 CONNECT 分段与短命认证输入。它只归读 goroutine 所有；
	// 稀有但会被踢线/管理 goroutine 读取的传输扩展放在原子 retry sidecar，
	// 避免释放 CONNECT sidecar 时与外部断连竞态。
	aux *connAux

	princ livePrincipal
	epoch cluster.Epoch
	rt    *session.Runtime
	// 读缓冲由读 goroutine 独占。
	// 默认 192 B 直接内联在连接对象里，避免百万连接再多一百万个
	// heap object 和 allocator span 开销。大报文仍在 readPacket 里按需扩容。
	rsmall [defaultReadBuffer]byte
	rbuf   []byte
	// roff 是已消费到的位置，rlen 是已读入的位置。
	//
	// 分成两个游标而不是读完就把缓冲压实，是因为 packet.Decode 是
	// 零拷贝的：解出的报文直接引用 rbuf。压实会把后续报文的字节搬到
	// 前一个报文的字段上，而那时调用方还没用它。见 readPacket。
	roff uint32
	rlen uint32

	// queued 是写出池的入队标记，保证同一连接不被重复入队。
	queued atomic.Bool
	// acked 记 CONNACK 的进度；Load 为真表示它已经写出。
	//
	// 在它为真之前这条连接**不算在线**（见 deliverTo 的 MQTT-136）：
	// register 把 clientId 索引指向本连接的时刻比 CONNACK 入队早整整一段
	// ——中间还夹着会话落盘，集群下那是一次复制往返。这期间投给它的消息
	// 会排在 CONNACK 前面写出，而 CONNACK 必须是服务端发出的第一个报文
	// （MQTT-3.2.0-1）。
	//
	// 位置挨着 queued 是为了用掉 wnext 之前那几个对齐字节：conn 结构体
	// 正好卡在 480 B 的 size class 上限（TestConnStructBudget），放在尾部
	// 会让它涨到 488 B，于是每条连接多占一个档。
	acked connackState
	// wnext 是写出池就绪队列的后继指针。
	//
	// 它放在连接上而不是队列里另分节点，是为了让入队零分配：唤醒发生在
	// 每条消息的投递路径上。所有权**归写出池的锁**，不归本连接的读协程
	// ——这是 ARCH-073 的例外而非违反：读协程从不碰它，它也不是连接状态，
	// 只是池子借连接的一个字段存链表。除 writerPool 的 push/pop 之外
	// 不得有任何地方读写它。
	wnext *conn

	// retry 仅在连接真的发出 QoS 1/2 消息后分配；百万条只保活或只发
	// QoS 0 的连接不应各自常驻一把 mutex 和一张 nil map。
	retry atomic.Pointer[connRetryState]

	connectedAtMs int64
	keepAliveMs   uint32

	closeOnce sync.Once
	closedRC  atomic.Uint32
	// evictWhy 是外部协程请求断开时登记的原因，存的是 why+1，
	// 因为 EvictTakenOver 的值就是 0，零值分不出"没登记"。
	evictWhy atomic.Uint32
}

type connAux struct {
	stages connectStages
	// auth 只活到 Authenticator 返回；成功连接不永久保留认证输入副本。
	auth *connAuthInfo
}

var connAuxPool = sync.Pool{New: func() any { return new(connAux) }}

type connRetryState struct {
	deliveryMu sync.Mutex
	// Protected by deliveryMu: do not overwrite a newer durable claim after
	// failing to materialize it within the node memory budget.
	preserveCheckpoint bool
	// disconnectSent 由 disconnectMu 保护；挨着上面那个 bool 只为用掉对齐字节。
	disconnectSent bool
	// disconnectMu 让服务端的 DISCONNECT 整条连接只写一次，并让关套接字的
	// 一方等得到正在写的那一方（MQTT-166）。它不与其他锁嵌套。
	disconnectMu sync.Mutex
	// checkpoints 是本连接已成功落盘的检查点次数，**只在 deliveryMu 下
	// 读写**（saveCheckpointLocked 的全部调用方都持着它）。
	//
	// 它只回答一个问题：确认路径移除一条在途记录之后，级联里是不是已经
	// 有一次写入覆盖过这次移除。能这么判是因为会话写入是**整份状态**——
	// 一次 Save 落的是 CloneState 那一刻的全部在途记录，所以移除之后发生
	// 的任何一次成功检查点都已经包含它，确认再写一次是纯冗余
	// （MQTT-162）。
	//
	// 判据只认**本协程**在持锁期间的增量：并发的发布协程也可能在写，而它
	// 的快照可能取在移除**之前**，拿它当"已覆盖"就会漏掉这次移除。所以
	// 读写一律在同一次 deliveryMu 持有期内完成——持着锁时别人不可能检查点。
	checkpoints uint64
	// flowMu 只保护 sent。它与下面的 mu 互不嵌套：undoInflight 之类
	// 先后各取一次，没有谁在持有一把时去取另一把。
	flowMu sync.Mutex
	// sent 是本次连接已经占用接收窗口的 Packet ID；持久在途记录可能
	// 比重连后的窗口大，尚未重投的记录不能被丢弃。
	sent map[uint16]bool
	// pending 表示还有在途记录因窗口已满而没发出去，等确认腾位置后补发。
	pending atomic.Bool
	// routesAtMs 是恢复的订阅装进路由表的时刻，0 表示还没装。补转来的帧靠它
	// 判断是否已经由正常那条路投过（CLU-327）。
	routesAtMs atomic.Int64
	// sessionWriteMu 是本连接的会话写入门，见 enterSessionWrite。它不
	// 保护任何状态，只用来给「旧连接的写入」与「新连接登记之后的删除」
	// 排序（MQTT-142、MQTT-144）。
	sessionWriteMu sync.Mutex
	// peerMaxPacket 是客户端声明的 Maximum Packet Size，0 表示未声明。
	// 它在 CONNECT 里一次写定、此后只读；对其他协程的可见性由 register
	// 的索引写锁给出（投递方一律先经 b.lookup 才拿到这条连接）。
	peerMaxPacket uint32
	mu            sync.Mutex
	stops         map[uint16]func() bool
	nextPacketID  atomic.Uint32
	// extra 与 QoS 重试同属按需、并发可见状态。复用 conn 上已有的原子
	// sidecar 指针，使普通空闲连接不因罕见 ALPN/WSS 字段涨回 512 B 档。
	extra *connExtras
}

const connWriteFailedMask uint32 = 1 << 31

// connackState 是 CONNACK 的进度：未写、正在写、已写出。
//
// 「正在写」单列一档，是因为设备看到 CONNACK 早于本连接记下「已写出」。只有
// 两档时，恰好落在中间的踢出要么抢在 CONNACK 前面发 DISCONNECT，要么把该带的
// 原因码丢掉（MQTT-167）。大小与原来的 atomic.Bool 相同，见 TestConnStructBudget。
type connackState struct{ v atomic.Uint32 }

const (
	connackWriting uint32 = iota + 1
	connackSent
)

// Load 报告 CONNACK 是否已经写出，即这条连接算不算在线。
func (s *connackState) Load() bool { return s.v.Load() == connackSent }

// connClientDisconnMask 记下「客户端发了 DISCONNECT」这件事。
//
// closedRC 存的是原因码加一（最大 0xA3），高位是空的，所以这两个标记
// 搭在同一个原子量上，不必给 conn 再加字段——conn 的大小有门禁上限
// （memory_test.go 的 unsafe.Sizeof），一个 bool 会把空闲连接推进下一个
// 分配档。
//
// 为什么要分开记：主动断开与「TCP 掉了」落到的原因码是同一个
// （NormalDisconnection，见 handleDisconnect 与 closeGraceful），而
// presence 事件要把它们分成 CLIENT_INITIATED_DISCONNECT 与
// CONNECTION_LOST 两种 disconnectReason（OBS-164）。
const connClientDisconnMask uint32 = 1 << 30

// connRCMask 取出 closedRC 里的原因码部分。
//
// 新增标记位时必须一并加进这里：漏掉的后果是 rc 被解成一个巨大的数，
// 而 reason.Code 是单字节，截断之后恰好是个看起来正常的原因码。
const connRCMask uint32 = ^(connWriteFailedMask | connClientDisconnMask)

func (c *conn) retryState() *connRetryState {
	if st := c.retry.Load(); st != nil {
		return st
	}
	st := new(connRetryState)
	if c.retry.CompareAndSwap(nil, st) {
		return st
	}
	return c.retry.Load()
}

func newConn(b *Broker, nc net.Conn, info ConnInfo) *conn {
	alpn, customALPN := compactALPN(info.ALPN)
	live, remoteZone := compactLiveConnInfo(info.Remote, info.TLSVersion, alpn)
	c := &conn{
		b:    b,
		nc:   nc,
		aux:  connAuxPool.Get().(*connAux),
		info: live,
	}
	c.aux.stages.handshakeMS = info.HandshakeMS
	if customALPN != "" || info.MaxLifetime != 0 || info.RedirectTo != "" || remoteZone != "" {
		c.retryState().extra = &connExtras{alpn: customALPN, maxLifetime: info.MaxLifetime,
			redirectTo: info.RedirectTo, remoteZone: remoteZone}
	}
	if b.opt.ReadBufferSize <= len(c.rsmall) {
		c.rbuf = c.rsmall[:b.opt.ReadBufferSize]
	} else {
		c.rbuf = make([]byte, b.opt.ReadBufferSize)
	}
	if info.HasCert || info.AccessKeyID != "" || info.CertSerial != "" ||
		info.CertSubject != (authz.DN{}) || info.CertIssuer != (authz.DN{}) {
		c.aux.auth = connAuthInfoPool.Get().(*connAuthInfo)
		*c.aux.auth = connAuthInfo{
			HasCert: info.HasCert, CertFP: info.CertFP,
			CertSubject: info.CertSubject, CertIssuer: info.CertIssuer,
			CertSerial: info.CertSerial, AccessKeyID: info.AccessKeyID,
		}
	}
	return c
}

func compactLiveConnInfo(remote netip.AddrPort, tlsVersion uint16, alpn connALPN) (liveConnInfo, string) {
	info := liveConnInfo{TLSVersion: tlsVersion, ALPN: alpn}
	if !remote.IsValid() {
		return info, ""
	}
	addr := remote.Addr()
	info.IP = addr.As16()
	info.Port = remote.Port()
	info.flags = connRemoteValid
	if addr.Is4() {
		info.flags |= connRemoteV4
	}
	return info, addr.Zone()
}

func (c *conn) remote() netip.AddrPort {
	if c.info.flags&connRemoteValid == 0 {
		return netip.AddrPort{}
	}
	addr := netip.AddrFrom16(c.info.IP)
	if c.info.flags&connRemoteV4 != 0 {
		addr = addr.Unmap()
	}
	if st := c.retry.Load(); st != nil && st.extra != nil && st.extra.remoteZone != "" {
		addr = addr.WithZone(st.extra.remoteZone)
	}
	return netip.AddrPortFrom(addr, c.info.Port)
}

func compactALPN(v string) (connALPN, string) {
	switch v {
	case "":
		return connALPNNone, ""
	case ALPNMQTTCert:
		return connALPNMQTTCert, ""
	case ALPNMQTTCustom:
		return connALPNMQTTCustom, ""
	case ALPNHTTPCert:
		return connALPNHTTPCert, ""
	default:
		return connALPNOther, v
	}
}

func (c *conn) alpn() string {
	switch c.info.ALPN {
	case connALPNMQTTCert:
		return ALPNMQTTCert
	case connALPNMQTTCustom:
		return ALPNMQTTCustom
	case connALPNHTTPCert:
		return ALPNHTTPCert
	case connALPNOther:
		if st := c.retry.Load(); st != nil && st.extra != nil {
			return st.extra.alpn
		}
	}
	return ""
}

func (c *conn) maxLifetime() time.Duration {
	st := c.retry.Load()
	if st == nil || st.extra == nil {
		return 0
	}
	return st.extra.maxLifetime
}

func (c *conn) redirectTo() string {
	st := c.retry.Load()
	if st == nil || st.extra == nil {
		return ""
	}
	return st.extra.redirectTo
}

func (c *conn) clientID() string { return c.princ.AuthzCtx.ClientID }

func (c *conn) releaseConnectStages() {
	if c.aux == nil {
		return
	}
	c.releaseAuthInfo()
	c.aux.stages = connectStages{}
	aux := c.aux
	c.aux = nil
	*aux = connAux{}
	connAuxPool.Put(aux)
}

func (c *conn) releaseAuthInfo() {
	if c.aux == nil || c.aux.auth == nil {
		return
	}
	auth := c.aux.auth
	c.aux.auth = nil
	// pool 不得延长证书 DN、序列号或 access key 标识的生命周期。
	*auth = connAuthInfo{}
	connAuthInfoPool.Put(auth)
}

func (c *conn) authenticationInfo() ConnInfo {
	handshakeMS := float64(0)
	if c.aux != nil {
		handshakeMS = c.aux.stages.handshakeMS
	}
	info := ConnInfo{
		Remote: c.remote(), TLSVersion: c.info.TLSVersion, ALPN: c.alpn(),
		HandshakeMS: handshakeMS, MaxLifetime: c.maxLifetime(),
		RedirectTo: c.redirectTo(),
	}
	if c.aux != nil && c.aux.auth != nil {
		auth := c.aux.auth
		info.HasCert, info.CertFP = auth.HasCert, auth.CertFP
		info.CertSubject, info.CertIssuer = auth.CertSubject, auth.CertIssuer
		info.CertSerial, info.AccessKeyID = auth.CertSerial, auth.AccessKeyID
	}
	return info
}

// serve 运行读循环。
func (c *conn) serve(ctx context.Context) error {
	defer c.cleanup()
	if err := c.serveConnect(ctx); err != nil {
		return err
	}
	return c.serveEstablished(ctx)
}

// serveConnect 只运行会撑大栈的 CONNECT 建连阶段。Listener 路径在它成功
// 后把连接交给一个从最小栈开始的新 goroutine；公开 Serve 的同步路径则继续
// 在当前 goroutine 运行，以保持嵌入调用方的等待语义。
func (c *conn) serveConnect(ctx context.Context) error {
	// 时长从握手交给 broker 的这一刻起算，包含还没发出 CONNECT 的时间。
	c.armLifetime()

	// 第一个报文必须是 CONNECT。
	p, err := c.readPacket(ctx)
	if err != nil {
		c.emitConn(events.ConnProtocolError, reason.MalformedPacket, "读取 CONNECT 失败")
		return err
	}
	cp, ok := p.(*packet.Connect)
	if !ok {
		c.emitConn(events.ConnProtocolError, reason.ProtocolError, "首个报文不是 CONNECT")
		return errors.New("broker: 首个报文不是 CONNECT")
	}
	if err := c.handleConnect(ctx, cp); err != nil {
		return err
	}
	return nil
}

func (c *conn) serveEstablished(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			c.close(reason.ServerShuttingDown, cluster.EvictAdministrative)
			return err
		}
		if c.closedRC.Load()&connWriteFailedMask != 0 {
			return errors.New("broker: 写出失败，连接终止")
		}
		p, err := c.readPacket(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				c.closeGraceful()
				return nil
			}
			var pe *reason.Error
			if errors.As(err, &pe) {
				c.close(pe.Code, cluster.EvictAdministrative)
				return err
			}
			c.close(reason.KeepAliveTimeout, cluster.EvictAdministrative)
			return err
		}
		if err := c.dispatch(p); err != nil {
			return err
		}
		if c.closedRC.Load() != 0 {
			return nil
		}
	}
}

// readPacket 从连接流式读取一个完整报文。
//
// 返回的报文**引用读缓冲**（packet.Decode 是零拷贝的），有效期到下一次
// 调用本函数为止。调用方 serve 是读一个、派发一个，正好吻合。
//
// 这里曾经在返回之前就把缓冲压实，于是一次读取里收到多个报文时，
// 后一个报文的字节会盖在前一个报文的主题、过滤器或负载上——而前一个
// 报文还没被处理。症状极其隐蔽：客户端订阅 pipe/x，服务端却给它订上了
// 另一个主题并回 Granted，两边都不报错。只有一次读取里真的来了多个
// 报文才会显形，所以单条用例几乎碰不到；它是确定性模拟跑出来的。
//
// 修法是把压实推迟到"确实需要更多字节"的时候：那时上一个报文早已派发完。
func (c *conn) readPacket(ctx context.Context) (packet.Packet, error) {
	for {
		if c.rlen > c.roff {
			p, n, err := packet.Decode(c.rbuf[c.roff:c.rlen], c.ver)
			switch {
			case err == nil:
				// 只推进游标，不搬动字节：p 还指着它们。
				c.roff += uint32(n)
				return p, nil
			case errors.Is(err, packet.ErrIncomplete):
				// 继续读。
			default:
				return nil, err
			}
		}
		// 要读更多了，此刻才压实：上一个报文已经派发完毕。
		if c.roff > 0 {
			copy(c.rbuf, c.rbuf[c.roff:c.rlen])
			c.rlen -= c.roff
			c.roff = 0
		}
		if c.rlen == uint32(len(c.rbuf)) {
			// 缓冲不足：按需扩张，上限由最大包长配额约束。
			max := c.b.opt.Limiter.Limit(quota.PacketSize)
			if max <= 0 {
				max = 146 * 1024
			}
			if len(c.rbuf) >= max {
				return nil, reason.Errorf(reason.PacketTooLarge,
					"报文超出最大包长 %d", max)
			}
			grown := make([]byte, min(len(c.rbuf)*2, max))
			copy(grown, c.rbuf[:c.rlen])
			c.rbuf = grown
		}
		if err := c.setReadDeadline(); err != nil {
			return nil, err
		}
		n, err := c.nc.Read(c.rbuf[c.rlen:])
		if n > 0 {
			c.rlen += uint32(n)
		}
		if err != nil {
			if n > 0 && errors.Is(err, io.EOF) {
				continue
			}
			return nil, err
		}
		_ = ctx
	}
}

// setReadDeadline 按保活间隔设置读超时。
//
// MQTT 要求服务端在 1.5 倍保活间隔内未收到任何报文时断开（MQTT-3.1.2.10）。
// 这里用注入时钟推导绝对时间，而不是直接取系统时间（契约 08）。
func (c *conn) setReadDeadline() error {
	if c.keepAliveMs <= 0 {
		return nil
	}
	d := time.Duration(c.keepAliveMs) * time.Millisecond
	// contract:allow-time-now 读超时是 net.Conn 的绝对时间接口要求，
	// 仅用于超时判定，不参与任何排序或版本比较。
	return c.nc.SetReadDeadline(time.Now().Add(d))
}

func (c *conn) dispatch(p packet.Packet) error {
	if !c.b.serviceAllowed() {
		c.close(reason.ServerUnavailable, cluster.EvictAdministrative)
		return ErrServiceUnavailable
	}
	switch v := p.(type) {
	case *packet.Publish:
		return c.handlePublish(v)
	case *packet.Subscribe:
		return c.handleSubscribe(v)
	case *packet.Unsubscribe:
		return c.handleUnsubscribe(v)
	case *packet.Ack:
		return c.handleAck(v)
	case *packet.Pingreq:
		return c.send(&packet.Pingresp{})
	case *packet.Disconnect:
		return c.handleDisconnect(v)
	case *packet.Connect:
		// 一个连接上只能有一个 CONNECT（MQTT-3.1.0-2）。
		c.close(reason.ProtocolError, cluster.EvictAdministrative)
		return errors.New("broker: 收到第二个 CONNECT")
	case *packet.Auth:
		// 增强认证尚未实现（PRD AUTH-005，v0.3）。
		c.close(reason.BadAuthenticationMethod, cluster.EvictAdministrative)
		return errors.New("broker: 尚不支持增强认证")
	default:
		c.close(reason.ProtocolError, cluster.EvictAdministrative)
		return errors.New("broker: 收到服务端不应接收的报文")
	}
}

// send 编码并入队一个报文。
//
// 只能由连接自己的读协程调用：它借用连接的编码缓冲，而那归读协程独占
// （见 ebuf 的字段注释）。从别的协程投递请走 sendForeign。
func (c *conn) send(p packet.Packet) error {
	// 队列必须取得字节所有权，因此即使复用连接级编码缓冲也仍要再复制
	// 一次。直接编码到新缓冲保持每次发送一次分配，并省掉每条空闲连接
	// 常驻的 slice header 与首个报文后被长期保留的 backing array。
	buf, err := p.EncodeTo(nil, c.ver)
	if err != nil {
		return err
	}
	err = c.enqueue(buf)
	if errors.Is(err, session.ErrOutboundFull) {
		// 出站队列满：对慢客户端施加背压的唯一正确做法是断开它，
		// 否则服务端会为它无界积压（PRD MQTT-035）。
		c.close(reason.QuotaExceeded, cluster.EvictAdministrative)
	}
	return err
}

// sendForeign 由**其他协程**编码并入队一个报文。
//
// 投递路径（route → deliverTo → deliver）跑在**发布者**的读协程上，而
// 编码缓冲归订阅者自己的读协程独占。借用它是一条实打实的数据竞态：两个
// 发布者同时投给同一个订阅者时，两次 EncodeTo 写进同一块缓冲，各自再从
// 里面拷出来的那份就是两个报文的混合——订阅者收到一个畸形报文，然后按
// 协议错误断连。这不需要罕见时序，只要有两个发布者同时命中同一个订阅者，
// 而那是 IoT 里最普通的拓扑。竞态检测器实证，见
// TestConcurrentDeliveryDoesNotShareEncodeBuffer。
//
// 编码到一块新缓冲，分配次数没有增加：入队本来就要求一份副本，这里只是
// 把"复用缓冲再拷一份"换成"直接编码进那一份"。
//
// 这与 conn.evict 是同一条纪律的两面：外部协程不得碰连接的编码缓冲
// 和读缓冲，也不得绕过 Runtime 的锁去改会话状态。在途表是被允许的
// 那一处例外，投递与确认都走那把锁（见 trackAndSend）。
func (c *conn) sendForeign(p packet.Packet) error {
	buf, err := p.EncodeTo(nil, c.ver)
	if err != nil {
		return err
	}
	err = c.enqueue(buf)
	if errors.Is(err, session.ErrOutboundFull) {
		// 慢客户端照样要断开（MQTT-035），但拆解不能在这里跑——这是
		// 发布者的协程。evict 只发 DISCONNECT 并关套接字，持久化、遗嘱、
		// 路由清理留给对方的读循环自己走（见 conn.evict）。
		c.evict(reason.QuotaExceeded, cluster.EvictAdministrative)
	}
	return err
}

// enqueue 把已编码的字节放进出站队列并唤醒写出池。
//
// bytes 的所有权移交给队列：调用方不得再写它。
var errPeerPacketTooLarge = errors.New("broker: 报文超过客户端 Maximum Packet Size")

func (c *conn) enqueue(bytes []byte) error {
	if !c.packetSizeAllowed(len(bytes)) {
		return errPeerPacketTooLarge
	}
	out := session.Outbound{Bytes: bytes}
	if c.rt == nil {
		// CONNACK 之前还没有会话运行时，直接写出——同样要带写超时，
		// 理由见 writeDirect。
		return c.writeDirect(out.Bytes, c.b.opt.WriteTimeout)
	}
	// 队列满时怎么处置由调用方决定：自己的读协程可以直接拆解，别人的
	// 协程只能 evict。错放在这里会让投递路径在发布者的协程上跑完整的
	// close，而那正是 conn.evict 存在的理由。
	if err := c.rt.Enqueue(c.epoch, out); err != nil {
		return err
	}
	c.b.writer.wake(c)
	return nil
}

// sendDirect 在没有会话运行时的阶段直接写出（仅用于 CONNACK 失败路径）。
func (c *conn) sendDirect(p packet.Packet) {
	buf, err := p.EncodeTo(nil, c.ver)
	if err != nil || !c.packetSizeAllowed(len(buf)) {
		return
	}
	_ = c.writeDirect(buf, c.b.opt.WriteTimeout)
}

// writeDirect 同步写出一个已编码的报文，绕过出站队列与写出池。
//
// **必须设写超时。** 这是本仓库付过三次代价的那个形状：压测器的发布侧不设
// 写超时会在服务端被打满时永久卡住（§6.20），自定义 raft 传输层不逐帧设写
// 超时会让 leader 从此不再跟某个跟随者说话（CLU-119）。这里的调用方全在
// 连接自己的读协程上（CONNACK、拒绝用的 CONNACK、close 的 DISCONNECT），
// 一个把 TCP 接收窗口压到 0 的客户端就能让这次写永不返回——于是那条协程、
// 它占的连接配额与整个 cleanup 一起卡住，既不报错也不超时。
//
// 三处直写此前是三种做法：evict 有 1 秒超时、CONNACK 有 WriteTimeout、
// 而 sendDirect 与 enqueue 的 rt==nil 分支一个都没有。统一到这里。
// 超时时长由调用方给：外部协程（evict）不该等上 WriteTimeout 那么久。
func (c *conn) writeDirect(buf []byte, timeout time.Duration) error {
	if !c.b.serviceAllowed() {
		return ErrServiceUnavailable
	}
	if timeout <= 0 {
		timeout = defaultWriteTimeout
	}
	// contract:allow-time-now 写超时，不参与消息排序
	if err := c.nc.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	n, err := c.nc.Write(buf)
	// 清掉截止时间：这条连接后续的写由写出池按它自己的超时管。
	_ = c.nc.SetWriteDeadline(time.Time{})
	if err != nil {
		return err
	}
	if n != len(buf) {
		return io.ErrShortWrite
	}
	return nil
}

// allocPacketID 分配一个非零、且不与在途表冲突的出站报文标识符。
//
// 续上会话时在途表里已经占了一批标识。计数器从 0 再数会把新消息编成
// 和还没确认的那条一样的号，客户端会把它们当成同一条。
func (c *conn) allocPacketID() uint16 {
	for {
		v := uint16(c.retryState().nextPacketID.Add(1))
		if v == 0 {
			continue
		}
		if c.rt != nil && c.rt.InflightHas(v) {
			continue
		}
		return v
	}
}

// closeGraceful 处理对端正常关闭连接。
func (c *conn) closeGraceful() {
	c.close(reason.NormalDisconnection, cluster.EvictAdministrative)
}

// close 断开连接。幂等。
//
// 会话状态在关闭套接字之前持久化。顺序颠倒会产生竞态：客户端一旦观察到
// 连接断开就可能立刻重连，而此时旧连接的清理尚未把会话写入存储，
// 重连会被当成新会话，持久会话的订阅与离线队列就丢了。
func (c *conn) close(rc reason.Code, why cluster.EvictReason) {
	c.closeOnce.Do(func() {
		if st := c.retry.Load(); st != nil && st.extra != nil && st.extra.lifetimeStop != nil {
			st.extra.lifetimeStop()
		}
		c.closedRC.Store(uint32(rc) + 1)
		c.stopRetries()
		now := c.b.opt.Now()
		c.flushWill()
		c.persist(now)
		// MQTT 5 的服务端主动断开须携带原因码（PRD MQTT-078）。
		//
		// 落盘那段时间里 evict 可能已经替本连接发过，或者正在发：拿到锁
		// 才往下走，否则下面关套接字会把它写到一半的报文截断（MQTT-166）。
		if c.ver == packet.V5 && rc != reason.NormalDisconnection {
			st := c.retryState()
			st.disconnectMu.Lock()
			if !st.disconnectSent {
				st.disconnectSent = true
				c.sendDirect(c.disconnectPacket(rc))
			}
			st.disconnectMu.Unlock()
		}
		if c.rt != nil {
			_ = c.rt.Close(now, why)
		} else {
			_ = c.nc.Close()
		}
	})
}

// armLifetime 登记 WebSocket 连接时长上限（NET-023）。
//
// 有 redirect 目标时，到期发出 MQTT 5 的 0x9C 并带上 Server Reference。
// 没有目标时只关连接：0x9C 的含义是「请连到另一台服务器」，
// 指不出来就不是这个原因码。
func (c *conn) armLifetime() {
	maxLifetime := c.maxLifetime()
	if maxLifetime <= 0 || c.b.opt.AfterFunc == nil {
		return
	}
	// maxLifetime > 0 保证 newConn 已经创建 extra。
	st := c.retry.Load()
	st.extra.lifetimeStop = c.b.opt.AfterFunc(maxLifetime, func() {
		rc := reason.NormalDisconnection
		if c.redirectTo() != "" {
			rc = reason.UseAnotherServer
		}
		c.evict(rc, cluster.EvictAdministrative)
	})
}

// disconnectPacket 构造服务端主动断开的 DISCONNECT。
func (c *conn) disconnectPacket(rc reason.Code) *packet.Disconnect {
	d := &packet.Disconnect{Code: rc}
	if redirectTo := c.redirectTo(); rc == reason.UseAnotherServer && redirectTo != "" {
		d.Props.ServerReference = []byte(redirectTo)
		d.Props.Set(packet.PropServerReference)
	}
	return d
}

// evict 由**其他协程**请求断开本连接。
//
// 它只做两件事：发出带原因码的 DISCONNECT（MQTT-078），然后关套接字。
// 持久化、遗嘱、路由清理一概不做——那些都要读写会话状态与编码缓冲。
// 在途表虽然改由 Runtime 的锁保护，编码缓冲和读缓冲仍然归读协程独占。
// 在外部协程上跑完整的 close 就是在违反这条独占：竞态检测器实证过，
// KickClient 的 persist 与连接自己的 flushQueued 撞在同一个 State.Queued 上。
//
// 套接字一关，读循环立刻醒来，带着这里登记的原因码走正常的拆解路径。
// 对客户端而言时序没有变化：DISCONNECT 与断开仍是即刻的。
func (c *conn) evict(rc reason.Code, why cluster.EvictReason) {
	if c.closedRC.CompareAndSwap(0, uint32(rc)+1) {
		c.evictWhy.Store(uint32(why) + 1)
	} else if v := c.closedRC.Load() & connRCMask; v != 0 {
		// 已经在关了：原因码以先登记的为准。
		//
		// 这里不能只关套接字（MQTT-166）：读协程的 close 先落盘、后发
		// DISCONNECT，集群下落盘是一次复制往返，这时关掉套接字，设备看到
		// 的就是连接被掐断。优雅关闭每次都有机会撞上——上下文先取消，读
		// 协程自己开始关，随后 Broker.Close 才走到这里。
		rc = reason.Code(v - 1)
	} else {
		// 只有写失败标记：这条连接已经写不出东西了。
		_ = c.nc.Close()
		return
	}
	// 编码到局部缓冲；外部协程不共享连接读协程的任何可变缓冲。
	//
	// 超时刻意比 WriteTimeout 短：这一段跑在**别人的**协程上（投递路径、
	// 管理面踢出），不该让它为一个卡死的对端等满写超时。
	//
	// CONNACK 还没发出时只关套接字（MQTT-167）：它必须是服务端的第一个报文，
	// 先收到 DISCONNECT 的客户端会按协议错误处理。正在写的那一刻交给读协程：
	// 上面已经登记了原因，它写完会看到并补做（见 finishConnack）。
	ack := c.acked.v.Load()
	if ack == connackWriting {
		return
	}
	if c.ver == packet.V5 && rc != reason.NormalDisconnection && ack == connackSent {
		st := c.retryState()
		if !st.disconnectMu.TryLock() {
			// 另一方正在写这条 DISCONNECT，它写完自己会关套接字。不等它
			// （理由同上），也不抢先关——那会把它截断。
			return
		}
		if !st.disconnectSent {
			st.disconnectSent = true
			if buf, err := c.disconnectPacket(rc).EncodeTo(nil, c.ver); err == nil && c.packetSizeAllowed(len(buf)) {
				_ = c.writeDirect(buf, time.Second)
			}
		}
		st.disconnectMu.Unlock()
	}
	_ = c.nc.Close()
}

// failWrite 由写出池在写失败时调用。
func (c *conn) failWrite(error) {
	c.closedRC.Or(connWriteFailedMask)
	// 直接关闭底层连接，使读循环立刻解除阻塞。
	_ = c.nc.Close()
}

// cleanup 在读循环退出后释放连接占用的全部资源。
// persist 落盘会话状态并释放会话级资源。
//
// 它在 close 中、关闭套接字之前同步执行，使客户端观察到断开时
// 会话已经可被重连读取。幂等由 close 的 closeOnce 保证。
func (c *conn) persist(nowMs int64) {
	if c.rt == nil {
		return
	}
	// 落盘读的是快照。在途表会从发布者的协程追加，直接把 State 指针
	// 交给存储会让编码与追加撞在同一片切片上。
	c.retryState().deliveryMu.Lock()
	c.rt.SetDisconnectTime(nowMs)
	// 保留已提交的检查点这件事只改变**怎么落盘**，不改变清理。
	//
	// 这个分支此前直接 return，于是下面那三项——在途额度、入站额度、
	// 路由表加全局订阅配额——在它上面全被跳过。后果写在下面那段注释里：
	// Subscriptions 的上限是全局 50 万，耗尽之后任何设备都不能再订阅任何
	// 主题且只能重启恢复（MQTT-148、QTA-020）；路由表里那几条留着而连接
	// 已经没了，正是确定性模拟报的「路由泄漏」（CLU-129 同一形状）。
	// 设 preserveCheckpoint 的三处（flushQueued 领取失败、pushQueued 的
	// 预算拒绝、CONNECT 的检查点冲突）里，前两处是**已经 CONNACK、装好
	// 订阅**的在线连接。
	preserve := c.retryState().preserveCheckpoint

	// 被抢占后不得改动共享状态。
	//
	// 存储层的 epoch 围栏能拦住会话写入，但路由表与所有权没有 epoch——
	// 若不在此处判断，被抢占的旧连接会把新连接的订阅一并清掉。
	// 这是集成测试才暴露出的问题：单独看会话层，围栏是完整的。
	//
	// 判定、内存记账与「占住本连接的会话写入门」都在同一次索引读锁里
	// 完成，而 I/O 一律在锁外（enterSessionWrite 的说明讲了这条分界）。
	//
	// 路由表与额度的清理**必须**与接管原子，它们没有 epoch 围栏：锁外做
	// 的话，新连接可能已经完成接管并装好订阅，而这里的 RemoveClient 按
	// clientId 删，会把新连接那几条一起删掉——新连接收到了 SUBACK，随后
	// 订阅凭空消失（MQTT-148）。
	st := c.rt.CloneState()
	// Closing has already disabled new delivery. Once the snapshot is captured,
	// its storage write needs only the session-write gate and epoch fencing;
	// keeping deliveryMu across I/O would unnecessarily block local takeover.
	c.retryState().deliveryMu.Unlock()
	if !c.enterSessionWrite(func() {
		if c.persistSession {
			return
		}
		// 在途额度跟着消息走。清洁会话的消息不会再被重投，
		// 额度若只在 ACK 时归还，这个 clientId 的接收窗口就空不出来了。
		c.releaseInflightQuota(len(st.Inflight))
		// 入站未确认额度同理（QTA-020）：清洁会话的去重记录随连接消失，
		// PUBREL 不会再来，额度只能在这里归还。持久会话不在此列——它的
		// 记录留在存储里继续生效，与出站在途是同一条原则。
		c.releaseInboundQuota(len(st.InboundUnacked))
		// 全局订阅配额跟着"订阅是否还在路由表里"走，而不是跟着连接走。
		//
		// 此前它只在显式 UNSUBSCRIBE 时归还，于是最常见的那条路径——
		// 设备订阅完直接断开——每次都永久吃掉若干份额度。上限是全局
		// 50 万，耗尽之后任何设备都不能再订阅任何主题，且只能重启恢复。
		// 持久会话不在此列：它的订阅仍留在路由表里继续占用资源，
		// 额度自然也该继续占着。
		c.b.opt.Limiter.Release(quota.Subscriptions, "",
			c.b.opt.Router.RemoveClient(c.clientID()))
	}) {
		return
	}
	defer c.exitSessionWrite()

	ctx := context.Background()

	// 非持久会话只存在于连接的运行时里，断开时不得写一条复制的 Delete：
	// 存储里可能残留的那条旧记录，已经在 CONNECT 的索引切换之后
	// 就删掉了（见 handleConnect）。
	if !c.persistSession {
		// 归还所有权留在锁外：它可能是一次跨节点转发，而 epoch 围栏保证
		// 迟到的 Release 不会删掉更新的 owner（见 handleConnect 的说明）。
		_ = c.b.opt.Owners.Release(ctx, c.clientID(), c.epoch)
		return
	}
	if preserve {
		// 领取已经提交、而运行时那份是领取之前的快照：写回去会把已提交的
		// 积压抹掉。只把断开时刻记上，让会话过期的计时开始走。
		//
		// 围栏用的是相等的 epoch，所以「检查点冲突被拒的那条新连接」在这里
		// 必然不匹配——它的 epoch 从来没进过存储。那不是故障，不报事件。
		if err := c.b.opt.Sessions.MarkDisconnected(c.clientID(), c.epoch, nowMs); err != nil &&
			!errors.Is(err, cluster.ErrStaleEpoch) {
			c.emitPersistenceFailure(err)
		}
		return
	}
	st.PendingQueued = st.Queued
	st.Queued = nil
	if err := c.b.opt.Sessions.Save(ctx, st); err != nil {
		c.emitPersistenceFailure(err)
	}
}

// cleanup 在读循环退出后释放连接占用的资源并产出断开事件。
func (c *conn) cleanup() {
	c.releaseConnectStages()
	c.releaseAuthInfo()
	// rt 为 nil 表示 CONNECT 未走到创建会话运行时那一步：
	// 认证失败、配额超限、策略拒绝都会落到这里，而此时 clientID 可能已设置。
	// 这条路径只有端到端测试能覆盖到——单元测试里 rt 总是存在的。
	if c.clientID() == "" || c.rt == nil {
		if c.clientID() != "" {
			c.b.unregister(c)
		}
		_ = c.nc.Close()
		return
	}
	now := c.b.opt.Now()
	nsubs := len(c.rt.State().Subscriptions)

	closed := c.closedRC.Load()
	rc := reason.Code(0)
	if v := closed & connRCMask; v > 0 {
		rc = reason.Code(v - 1)
	}
	// 外部协程登记过原因就用它的——被接管与被踢出的清理语义不同。
	why := cluster.EvictAdministrative
	if v := c.evictWhy.Load(); v > 0 {
		why = cluster.EvictReason(v - 1)
	}
	// close 是幂等的；此处确保异常退出路径也走完持久化。
	c.close(rc, why)

	c.b.unregister(c)
	c.b.opt.Limiter.Release(quota.Connections, "", 1)
	c.b.opt.Limiter.Release(quota.SubsPerConn, c.clientID(), nsubs)
	c.emitDisconnect(rc, now, closed&connClientDisconnMask != 0)
}

// authzCtx 构造策略求值上下文。
func (c *conn) authzCtx() *authz.Context {
	return &c.princ.AuthzCtx
}

// allowed 判定一个动作是否被策略放行，并在拒绝时产出事件。
//
// 热路径传 nil 轨迹不付代价；拒绝时才填充完整轨迹，
// 使控制台能回放「为什么被拒」（契约 11、PRD AUTH-035）。
func (c *conn) allowed(act authz.Action, resource string) bool {
	req := authz.Request{Action: act, Resource: resource}
	if authz.Allowed(c.princ.Policies, c.authzCtx(), req) {
		return true
	}
	var tr authz.Trace
	authz.Eval(c.princ.Policies, c.authzCtx(), req, &tr)
	c.emitAuthz(act, resource, &tr)
	return false
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// 在创建 Runtime 之前也要约束拒绝 CONNACK；客户端的上限从 CONNECT
// 解码后即生效，而关闭路径不能通过直接写 socket 绕开同一限制。
func (c *conn) packetSizeAllowed(size int) bool {
	if c.ver != packet.V5 {
		return true
	}
	if s := c.retry.Load(); s != nil && s.peerMaxPacket != 0 {
		return uint32(size) <= s.peerMaxPacket
	}
	return true
}

// finishConnack 写出成功的 CONNACK 并把连接标为在线。
//
// 与 evict 的分工靠先后顺序保证，不加锁：evict 先登记原因再读进度，这里先改
// 进度再读原因，所以两边至少有一边看得到对方，踢出不会漏。
func (c *conn) finishConnack(ack *packet.Connack) error {
	c.acked.v.Store(connackWriting)
	if c.closedRC.Load() != 0 {
		return errors.New("broker: 连接在 CONNACK 之前已被断开")
	}
	if err := c.sendConnack(ack); err != nil {
		return err
	}
	c.acked.v.Store(connackSent)
	// 写的过程中被踢出：此刻补做，效果与刚应答完就被踢出相同。
	if v := c.closedRC.Load() & connRCMask; v != 0 {
		why := cluster.EvictAdministrative
		if w := c.evictWhy.Load(); w > 0 {
			why = cluster.EvictReason(w - 1)
		}
		c.evict(reason.Code(v-1), why)
	}
	return nil
}

// sendConnack 同步写出 CONNACK。
//
// 它跑在 acked 置位之前，所以此刻没有任何投递协程会用这条连接——connect.go
// 里也只有这一处发包（拒绝用的是 sendDirect），因此绕过出站队列不会把顺序
// 弄反。走同步写而不是入队，是为了让「紧随其后的恢复失败 DISCONNECT」一定
// 排在 CONNACK 后面：CONNACK 必须是服务端发出的第一个报文（MQTT-3.2.0-1）。
func (c *conn) sendConnack(p *packet.Connack) error {
	buf, err := p.EncodeTo(nil, c.ver)
	if err != nil {
		return err
	}
	if !c.packetSizeAllowed(len(buf)) {
		return errPeerPacketTooLarge
	}
	return c.writeDirect(buf, c.b.opt.WriteTimeout)
}
