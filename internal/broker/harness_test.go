package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/authz"
	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/mqtt/topic"
	"github.com/itmisx/open-iot-core/internal/quota"
	"github.com/itmisx/open-iot-core/internal/router"
	"github.com/itmisx/open-iot-core/internal/session"
)

// testPatience 是测试等**真实时钟**的上限。它是死锁探测器，不是性能断言。
//
// 为什么要有这个名字：全仓库的测试等待原先一律写 2 秒，而那个值在开发机上
// 够、在 CI 上不够——runner 是 4 核共享机，门禁又连着跑 `-race` 与覆盖率两
// 种插桩，于是「等投递开始」「等连接数降到 0」「等 PUBLISH 到达」这类等待会
// 在管道完全正常的情况下超时。2026-11-23 至 11-28 的五次门禁失败全是这个
// 形状（失败时长清一色 2.00 秒），而每次红的用例还不一样；更难受的是
// `release.yml` 的 image 任务 `needs: gate`，于是一个打好的 tag 不产出镜像。
//
// 放宽它不削弱任何判据：这些等待要么等到、要么说明真的卡住了，中间不存在
// 「慢一点但仍然正确」需要被拦住的情形——用例真正的断言都在等到之后。反过来
// 调小它只会把「机器忙」报成「实现错」。
//
// 注入时钟的推进（`r.clk.advance`）与这个值无关，不要混起来改：那是逻辑时间，
// 用例靠它跨过配额窗口与定时器，改了会改变被测行为。
//
// 本机想要快速失败可以设 OPENIOT_TEST_PATIENCE（例如 `2s`）。
var testPatience = func() time.Duration { // contract:allow-time-now 测试超时
	if v := os.Getenv("OPENIOT_TEST_PATIENCE"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return 30 * time.Second
}()

// testClock 是可推进的注入时钟（契约 08）。
type testClock struct {
	mu sync.Mutex
	ms int64
}

func newClock() *testClock { return &testClock{ms: 1_700_000_000_000} }

func (c *testClock) now() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ms
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	c.ms += d.Milliseconds()
	c.mu.Unlock()
}

// fakeTimers 是由测试时钟驱动的定时器。
//
// 装置里的时钟是冻结的，真实定时器与它对不上：遗嘱延迟（MQTT-061）
// 这类行为就只能靠 sleep 去验，既慢又不稳，而"延迟 3600 秒"根本没法验。
// 这里让定时器跟着 rig.advance 走，时间推到哪里就触发到哪里。
type fakeTimers struct {
	mu      sync.Mutex
	clk     *testClock
	pending []*fakeTimer
}

type fakeTimer struct {
	at   int64
	f    func()
	done bool
}

func (ft *fakeTimers) afterFunc(d time.Duration, f func()) func() bool {
	ft.mu.Lock()
	defer ft.mu.Unlock()
	t := &fakeTimer{at: ft.clk.now() + d.Milliseconds(), f: f}
	ft.pending = append(ft.pending, t)
	return func() bool {
		ft.mu.Lock()
		defer ft.mu.Unlock()
		if t.done {
			return false
		}
		t.done = true
		return true
	}
}

// fire 触发所有到期的定时器。回调在锁外执行：它会回到 broker 里取
// broker 自己的锁，持锁调用是一条现成的锁序倒置。
func (ft *fakeTimers) fire() {
	ft.mu.Lock()
	now := ft.clk.now()
	var due []*fakeTimer
	keep := ft.pending[:0]
	for _, t := range ft.pending {
		switch {
		case t.done:
		case t.at <= now:
			t.done = true
			due = append(due, t)
		default:
			keep = append(keep, t)
		}
	}
	ft.pending = keep
	ft.mu.Unlock()
	for _, t := range due {
		t.f()
	}
}

// rig 是一套完整的 broker 测试装置。
//
// 它把前面各个横切面真实地接起来——这正是端到端测试的意义：
// 单元测试证明每个契约自身成立，集成测试证明它们协同成立。
type rig struct {
	t     *testing.T
	clk   *testClock
	store *meta.LocalStore
	rt    *router.Router
	sess  *session.MemStore
	// sessFault 是套在 sess 外面的故障注入层，默认透传。
	sessFault *faultySessions
	owners    *cluster.LocalOwnership
	lim       *quota.Local
	bus       *events.Bus
	b         *Broker
	timers    *fakeTimers

	nextPolicy atomic.Int32
	wg         sync.WaitGroup

	ln net.Listener
	// mu 保护 nextInfo：dial 与 Accept 循环之间的交接。
	mu       sync.Mutex
	nextInfo ConnInfo
}

// advance 推进测试时钟并触发到期的定时器。
//
// 直接用 r.clk.advance 的地方不需要定时器语义；凡是在等"过了多久之后
// 应该发生什么"的测试都该走这里，否则定时器永远不会响。
func (r *rig) advance(d time.Duration) {
	r.clk.advance(d)
	r.timers.fire()
}

// diag 把服务端侧的状态拼成一行，供等待超时的那几处打印。
//
// 为什么要有它：2026-11-27 与 11-28 的门禁三次红在「期望收到 PUBLISH，读取
// 失败: i/o timeout」，而本机（含 -race、少核、CPU 竞争、10 轮以上）复现不了。
// 那句话只说明「客户端没读到」，它分不开四种原因完全不同的情况：
//
//  1. 发布根本没到 broker（发布侧的写卡在内核缓冲里）；
//  2. 路由表里没有这条订阅（投递时按「无匹配订阅者」丢掉）；
//  3. 进了出站队列却没被写出（写出池的唤醒丢了，或工作协程全卡住）；
//  4. 这条连接已经被驱逐（慢订阅者背压，MQTT-035）。
//
// 四种的处置完全不同，而失败现场原先一个字都不说。门禁的可诊断性与它的
// 严格程度同等重要（TST-234）：查不出原因的红会被当成抖动重跑掉，而这一次
// 正是那样——先被当成「CI 机器慢」，放宽超时之后才看出 30 秒也等不到。
func (r *rig) diag() string {
	ws := r.b.writer.stats()
	conns, _ := r.b.ListConns(ConnQuery{Limit: 64})
	ids := make([]string, 0, len(conns))
	for _, c := range conns {
		ids = append(ids, c.ClientID)
	}
	return fmt.Sprintf(
		"服务端状态：在线连接 %d %v；写出池 flushed=%d writeErrs=%d timeouts=%d 队列中=%d 工作协程=%d",
		r.b.Conns(), ids, ws.Flushed, ws.WriteErrs, ws.Timeouts, ws.Pending, ws.Workers)
}

// waitClientGone 等到 broker 不再把这个 clientId 当成在线连接。
//
// 它比 waitConns 精确，而精确在这里是必须的：用例里常有别的连接按设计活着
// （上一轮的发布者、接管上来的那条），数总数会把它们算进去，于是「等到 0」
// 根本等不到。要等的是**这一条**的清理走完——清理跑在连接自己的读协程上、
// 在关套接字之后，而 `lookup(clientId)` 在那之前仍然返回它：投给它的消息
// 于是既不入离线队列也到不了设备，静默丢掉。
func (r *rig) waitClientGone(clientID string) {
	r.t.Helper()
	deadline := time.Now().Add(testPatience) // contract:allow-time-now 测试超时
	for time.Now().Before(deadline) {
		online := false
		conns, _ := r.b.ListConns(ConnQuery{Limit: 256})
		for _, c := range conns {
			if c.ClientID == clientID {
				online = true
				break
			}
		}
		if !online {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	r.t.Fatalf("等 %q 从在线连接里消失超时；%s", clientID, r.diag())
}

// waitConns 等到在线连接数降到 n。
//
// 掐断套接字之后必须先等服务端把 EOF 处理完，再推进时钟：连接的清理是
// 异步的，而遗嘱的定时器正是在那一步登记的。先推时钟的话，表会以推完
// 之后的时刻为起点登记，后面怎么推都差着那一段——这个坑踩过一次。
func (r *rig) waitConns(n int64) {
	r.t.Helper()
	deadline := time.Now().Add(testPatience) // contract:allow-time-now 测试超时
	for time.Now().Before(deadline) {
		if r.b.Conns() == n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	r.t.Fatalf("等待连接数降到 %d 超时，当前 %d", n, r.b.Conns())
}

// insecureAuth 构造一个带指定策略的测试认证器。
func insecureAuth(t *testing.T, src string) InsecureNoAuth {
	t.Helper()
	cs, err := authz.CompileJSON("test", []byte(src), authz.DefaultEnv())
	if err != nil {
		t.Fatalf("编译策略失败: %v", err)
	}
	return InsecureNoAuth{Acknowledged: true, Policies: []*authz.CompiledSet{cs}}
}

// newPolicyRig 构造一套以 InsecureNoAuth 加给定策略为认证器的装置。
func newPolicyRig(t *testing.T, policy string, overrides map[quota.ID]int, allowed ...func() bool) *rig {
	t.Helper()
	return newRig(t, insecureAuth(t, policy), overrides, allowed...)
}

func newRig(t *testing.T, auth Authenticator, overrides map[quota.ID]int, allowed ...func() bool) *rig {
	t.Helper()
	clk := newClock()
	limits := topic.DefaultLimits()

	r := &rig{
		t:   t,
		clk: clk,
		store: meta.NewLocalStore(meta.LocalOptions{
			Now: clk.now, ChangeBuffer: 64,
			// 策略现在随命令传文档，由 apply 编译（CLU-064）。
			// broker 读回来要断言成 *authz.CompiledSet，所以这里注入
			// 真的编译器而不是占位实现。
			Compile: func(name string, doc []byte) (any, error) {
				return authz.CompileJSON(name, doc, authz.DefaultEnv())
			},
		}),
		sess:      session.NewMemStore(),
		sessFault: &faultySessions{},
		owners:    cluster.NewLocalOwnership("node-1", 64),
		lim:       quota.NewLocal(quota.Options{Now: clk.now, Overrides: overrides}),
		bus:       events.New(events.Options{Node: "node-1", Now: clk.now}),
	}
	r.sessFault.MemStore = r.sess
	r.timers = &fakeTimers{clk: clk}
	r.rt = router.New(router.Options{Self: "node-1", Limits: limits, Now: clk.now})

	var serviceAllowed func() bool
	if len(allowed) != 0 {
		serviceAllowed = allowed[0]
	}
	b, err := New(Options{
		Node:               "node-1",
		ServiceAllowed:     serviceAllowed,
		Meta:               r.store,
		Router:             r.rt,
		Sessions:           r.sessFault,
		Owners:             r.owners,
		Limiter:            r.lim,
		Bus:                r.bus,
		Auth:               auth,
		Limits:             limits,
		Now:                clk.now,
		AfterFunc:          r.timers.afterFunc,
		MaxViewStalenessMs: 0, // 单机测试不启用陈旧度判定，另有专项测试
		OutboundBuffer:     64,
	})
	if err != nil {
		t.Fatalf("创建 broker 失败: %v", err)
	}
	r.b = b
	r.listen()
	// 清理顺序很要紧：必须先关监听器让 Accept 循环退出，再关 broker
	// 断开连接，最后才等协程。顺序颠倒会死锁——wg.Wait 会等一个
	// 仍阻塞在 Accept 上的协程。
	t.Cleanup(func() {
		_ = r.ln.Close()
		_ = b.Close()
		r.wg.Wait()
		_ = r.store.Close()
		_ = r.owners.Close()
	})
	return r
}

// faultySessions 给会话存储加一层可控的写入失败。
//
// 为什么要它：集群下每一次会话写入都是一轮共识，它会因为分片没选出
// leader、失去多数派或超时而失败，而那条路径在单机测试里永远不出现
// ——于是"写入失败时 CONNECT 怎么办"这个问题在 Go 测试里不可观测，
// 只能等到真集群的某次 leader 选举（CLU-130）。
//
// 默认透传：armWriteFailure 之前它与 MemStore 完全一样，因此所有既有
// 用例不受影响。
type faultySessions struct {
	*session.MemStore
	failRead atomic.Bool
	fail     atomic.Bool
	stale    atomic.Bool
	// onSave 在 Save 真正落盘之前回调，用来把一个本来很窄的时序窗口
	// 撑开成确定的（TestConnackPrecedesDelivery 用它停在 CONNECT 的
	// 会话落盘里）。默认 nil，不影响其他用例。
	onSave atomic.Pointer[func(clientID string)]
	// changed 记下哪些 clientId 的恢复因检查点已变而被拒。设备只看得到
	// Server unavailable，与真的写不进去分不开，模拟靠它区分（TST-413）。
	changed sync.Map
}

// errSessionWriteFailed 模拟复制层写不进去。
var errSessionWriteFailed = errors.New("test: 会话写入失败（注入）")
var errSessionReadFailed = errors.New("test: 会话读取失败（注入）")

func (f *faultySessions) armSaveHook(fn func(clientID string)) {
	if fn == nil {
		f.onSave.Store(nil)
		return
	}
	f.onSave.Store(&fn)
}

func (f *faultySessions) armWriteFailure(on bool) { f.fail.Store(on) }
func (f *faultySessions) armReadFailure(on bool)  { f.failRead.Store(on) }
func (f *faultySessions) armStaleWrite(on bool)   { f.stale.Store(on) }

func (f *faultySessions) Load(ctx context.Context, clientID string) (*session.State, bool, error) {
	if f.failRead.Load() {
		return nil, false, errSessionReadFailed
	}
	return f.MemStore.Load(ctx, clientID)
}

func (f *faultySessions) Save(ctx context.Context, st *session.State) error {
	if fn := f.onSave.Load(); fn != nil {
		(*fn)(st.ClientID)
	}
	if f.fail.Load() {
		return errSessionWriteFailed
	}
	if f.stale.Load() {
		return cluster.ErrStaleEpoch
	}
	return f.MemStore.Save(ctx, st)
}

func (f *faultySessions) SaveQueuedBounded(ctx context.Context, st *session.State, limit int) error {
	if fn := f.onSave.Load(); fn != nil {
		(*fn)(st.ClientID)
	}
	if f.fail.Load() {
		return errSessionWriteFailed
	}
	if f.stale.Load() {
		return cluster.ErrStaleEpoch
	}
	return f.MemStore.SaveQueuedBounded(ctx, st, limit)
}

func (f *faultySessions) SaveResumed(ctx context.Context, st, expected *session.State, liveEpoch cluster.Epoch) error {
	if fn := f.onSave.Load(); fn != nil {
		(*fn)(st.ClientID)
	}
	if f.fail.Load() {
		return errSessionWriteFailed
	}
	if f.stale.Load() {
		return cluster.ErrStaleEpoch
	}
	err := f.MemStore.SaveResumed(ctx, st, expected, liveEpoch)
	if errors.Is(err, session.ErrCheckpointChanged) {
		f.changed.Store(st.ClientID, true)
	}
	return err
}

// 下面三个也要包起来。
//
// armWriteFailure 这个名字说的是「写入会失败」，而漏掉任何一个写方法就
// 让它变成一个**静默无效**的开关：用它测 ClaimQueued 或 MarkDisconnected
// 的失败路径时，调用落到嵌入的 MemStore 上正常成功，于是测试绿、而被测
// 的那条分支一次都没跑到。这与 §6.3 里「源码切片锚点找不到时返回空串会
// 让后续断言全部通过」是同一个形状。
func (f *faultySessions) ClaimQueued(st *session.State) ([]session.QueuedMsg, error) {
	if fn := f.onSave.Load(); fn != nil {
		(*fn)(st.ClientID)
	}
	if f.fail.Load() {
		return nil, errSessionWriteFailed
	}
	if f.stale.Load() {
		return nil, cluster.ErrStaleEpoch
	}
	return f.MemStore.ClaimQueued(st)
}

func (f *faultySessions) MarkDisconnected(clientID string, epoch cluster.Epoch, nowMs int64) error {
	if f.fail.Load() {
		return errSessionWriteFailed
	}
	if f.stale.Load() {
		return cluster.ErrStaleEpoch
	}
	return f.MemStore.MarkDisconnected(clientID, epoch, nowMs)
}

func (f *faultySessions) AppendQueuedBounded(clientID string, msg session.QueuedMsg,
	limit int, epoch cluster.Epoch,
) error {
	if f.fail.Load() {
		return errSessionWriteFailed
	}
	if f.stale.Load() {
		return cluster.ErrStaleEpoch
	}
	return f.MemStore.AppendQueuedBounded(clientID, msg, limit, epoch)
}

func (f *faultySessions) Replace(ctx context.Context, st *session.State) error {
	if f.fail.Load() {
		return errSessionWriteFailed
	}
	if f.stale.Load() {
		return cluster.ErrStaleEpoch
	}
	return f.MemStore.Replace(ctx, st)
}

func (f *faultySessions) Delete(ctx context.Context, clientID string,
	e cluster.Epoch,
) error {
	if f.fail.Load() {
		return errSessionWriteFailed
	}
	return f.MemStore.Delete(ctx, clientID, e)
}

// addPolicy 编译一份策略并写入元数据，返回其策略集编号。
func (r *rig) addPolicy(src string) meta.PolicySetID {
	r.t.Helper()
	id := meta.PolicySetID(r.nextPolicy.Add(1))
	if _, err := r.store.Apply(context.Background(), meta.Command{
		Kind:   meta.CmdSetPolicySet,
		Policy: &meta.PolicyCmd{ID: id, Name: "p", Doc: []byte(src)},
	}); err != nil {
		r.t.Fatalf("写入策略失败: %v", err)
	}
	return id
}

// addCert 注册一张证书并绑定设备与策略。
func (r *rig) addCert(fp meta.CertFingerprint, thing string, ps meta.PolicySetID, st meta.CertStatus) {
	r.t.Helper()
	if _, err := r.store.Apply(context.Background(), meta.Command{
		Kind: meta.CmdSetCert,
		Cert: &meta.CertCmd{Fingerprint: fp, Status: st, PolicySet: ps, Thing: thing},
	}); err != nil {
		r.t.Fatalf("注册证书失败: %v", err)
	}
	if thing != "" {
		if _, err := r.store.Apply(context.Background(), meta.Command{
			Kind:  meta.CmdSetThing,
			Thing: &meta.ThingCmd{Name: thing, PolicySet: ps},
		}); err != nil {
			r.t.Fatalf("注册设备失败: %v", err)
		}
	}
}

// revoke 吊销一张证书。
func (r *rig) revoke(fp meta.CertFingerprint, thing string, ps meta.PolicySetID, why string) {
	r.t.Helper()
	if _, err := r.store.Apply(context.Background(), meta.Command{
		Kind: meta.CmdSetCert,
		Cert: &meta.CertCmd{
			Fingerprint: fp, Status: meta.CertRevoked,
			PolicySet: ps, Thing: thing, Reason: why,
		},
	}); err != nil {
		r.t.Fatalf("吊销失败: %v", err)
	}
}

// listen 在回环地址上启动一个监听器。
//
// 用真实 TCP 而不是 net.Pipe：net.Pipe 完全同步、没有内部缓冲，
// 任何「服务端写了但客户端暂时不读」的场景都会直接阻塞写出池，
// 这既掩盖真实行为也让测试互相干扰。真实套接字有内核缓冲，
// 行为与生产一致。
func (r *rig) listen() {
	r.t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		r.t.Fatalf("监听失败: %v", err)
	}
	r.ln = ln
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			r.mu.Lock()
			info := r.nextInfo
			r.mu.Unlock()
			r.wg.Add(1)
			go func() {
				defer r.wg.Done()
				_ = r.b.Serve(context.Background(), nc, info)
			}()
		}
	}()
}

// dial 建立一条到 broker 的连接。
//
// 传输层事实经 nextInfo 交给 Accept 循环：真实部署里它来自 TLS 握手，
// 测试里由调用方直接指定，使 broker 可以在没有真实 TLS 的情况下被完整验证。
func (r *rig) dial(info ConnInfo) *testClient {
	r.t.Helper()
	r.mu.Lock()
	r.nextInfo = info
	r.mu.Unlock()

	nc, err := net.Dial("tcp", r.ln.Addr().String())
	if err != nil {
		r.t.Fatalf("连接失败: %v", err)
	}
	c := &testClient{t: r.t, nc: nc, ver: packet.V5, r: r}
	r.t.Cleanup(func() { _ = nc.Close() })
	return c
}

// dialCtx 像 dial，但用调用方给定的上下文服务该连接，
// 并返回一个在 Serve 返回时关闭的通道。
func (r *rig) dialCtx(ctx context.Context, info ConnInfo) (*testClient, <-chan struct{}) {
	r.t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		r.t.Fatalf("监听失败: %v", err)
	}
	done := make(chan struct{})
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer close(done)
		defer func() { _ = ln.Close() }()
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		_ = r.b.Serve(ctx, nc, info)
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		r.t.Fatalf("连接失败: %v", err)
	}
	c := &testClient{t: r.t, nc: nc, ver: packet.V5, r: r}
	r.t.Cleanup(func() { _ = nc.Close() })
	return c, done
}

// testClient 是一个最小的 MQTT 客户端，够用来驱动端到端测试。
type testClient struct {
	t    *testing.T
	nc   net.Conn
	ver  packet.Version
	buf  []byte
	rlen int
	ebuf []byte
	pid  uint16
	// r 是这条客户端所属的装置，仅用于等待失败时打印服务端状态。
	// 别的测试文件里有几处自建 testClient（mtls、proxyv2、handoff），
	// 它们没有 rig，所以这一项可以为 nil。
	r *rig
}

func (c *testClient) nextPID() uint16 {
	c.pid++
	if c.pid == 0 {
		c.pid = 1
	}
	return c.pid
}

func (c *testClient) send(p packet.Packet) {
	c.t.Helper()
	buf, err := p.EncodeTo(c.ebuf[:0], c.ver)
	if err != nil {
		c.t.Fatalf("编码 %s 失败: %v", p.Type(), err)
	}
	c.ebuf = buf
	if err := c.nc.SetWriteDeadline(time.Now().Add(testPatience)); err != nil {
		c.t.Fatal(err)
	}
	if _, err := c.nc.Write(buf); err != nil {
		c.t.Fatalf("写出 %s 失败: %v", p.Type(), err)
	}
}

// trySend 发送一个报文，失败时返回错误而不终止测试。
//
// 模拟测试要用它：连接随时可能被服务端关掉（接管、吊销、踢出），
// 那不是测试失败而是被测行为之一，send 的 t.Fatalf 会把它变成误报。
func (c *testClient) trySend(p packet.Packet) error {
	buf, err := p.EncodeTo(c.ebuf[:0], c.ver)
	if err != nil {
		return err
	}
	c.ebuf = buf
	if err := c.nc.SetWriteDeadline(time.Now().Add(testPatience)); err != nil {
		return err
	}
	_, err = c.nc.Write(buf)
	return err
}

// recv 读取一个报文。超时或连接关闭时返回错误。
func (c *testClient) recv() (packet.Packet, error) {
	if c.buf == nil {
		c.buf = make([]byte, 8192)
	}
	for {
		if c.rlen > 0 {
			p, n, err := packet.Decode(c.buf[:c.rlen], c.ver)
			switch {
			case err == nil:
				// packet.Decode 是零拷贝的：返回的报文引用读缓冲。
				// 因此必须先把这一帧复制出来再压缩缓冲，否则
				// 紧随其后的 copy 会覆盖掉刚解出的主题与负载。
				//
				// 这个缺陷只在一次读取里收到多个报文时显形——写出池会把
				// 多条消息批量合进一次 TCP 写，于是缓冲里有残留数据。
				// 症状是主题被截断或带上后一帧的字节。
				frame := make([]byte, n)
				copy(frame, c.buf[:n])
				copy(c.buf, c.buf[n:c.rlen])
				c.rlen -= n
				p, _, err = packet.Decode(frame, c.ver)
				if err != nil {
					return nil, err
				}
				return p, nil
			case errors.Is(err, packet.ErrIncomplete):
			default:
				return nil, err
			}
		}
		if err := c.nc.SetReadDeadline(time.Now().Add(testPatience)); err != nil {
			return nil, err
		}
		n, err := c.nc.Read(c.buf[c.rlen:])
		if n > 0 {
			c.rlen += n
			continue
		}
		if err != nil {
			return nil, err
		}
	}
}

// expect 读取一个报文并断言其类型。
func (c *testClient) expect(want packet.Type) packet.Packet {
	c.t.Helper()
	p, err := c.recv()
	if err != nil {
		// 带上服务端侧状态：光凭「读取失败」分不出是没发、没路由、没写出
		// 还是被驱逐（见 rig.diag）。
		c.t.Fatalf("期望收到 %s，读取失败: %v%s", want, err, c.diagSuffix())
	}
	if p.Type() != want {
		c.t.Fatalf("收到 %s，期望 %s", p.Type(), want)
	}
	return p
}

// diagSuffix 在有装置时附上服务端状态，没有时返回空串。
func (c *testClient) diagSuffix() string {
	if c.r == nil {
		return ""
	}
	// 刻意**不换行**：门禁打印失败详情时按行过滤（Makefile 的 cover-check 只
	// 留 FAIL 行与带 `_test.go:NN:` 的消息行），而 Fatalf 的续行两者都不是，
	// 会被整行吃掉。2026-11-28 的门禁就这样丢过一次诊断——用例打了，日志里
	// 没有。接在同一行上它就被那条消息行一起带出去。
	return "；" + c.r.diag()
}

// expectNothing 断言在给定时间内没有报文到达。
func (c *testClient) expectNothing(d time.Duration) {
	c.t.Helper()
	// recv 可能一次读入多帧；先检查其尚未消费的部分，再检查 socket。
	if c.rlen > 0 {
		c.t.Fatalf("不应收到任何报文，客户端缓冲区却还有 %d 字节", c.rlen)
	}
	if err := c.nc.SetReadDeadline(time.Now().Add(d)); err != nil {
		c.t.Fatal(err)
	}
	var tmp [256]byte
	n, err := c.nc.Read(tmp[:])
	if n > 0 {
		c.t.Fatalf("不应收到任何报文，却收到 %d 字节", n)
	}
	if err == nil {
		c.t.Fatal("读取应超时")
	}
}

// expectClosed 断言连接被服务端关闭。
//
// MQTT 5 下服务端会先发一个带原因码的 DISCONNECT（PRD MQTT-078），
// 因此返回该原因码供断言。
func (c *testClient) expectClosed(d time.Duration) reason.Code {
	c.t.Helper()
	deadline := time.Now().Add(d)
	rc := reason.Code(0)
	for {
		if err := c.nc.SetReadDeadline(deadline); err != nil {
			c.t.Fatal(err)
		}
		p, err := c.recv()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) ||
				errors.Is(err, net.ErrClosed) {
				return rc
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				c.t.Fatalf("连接未被关闭（已收到原因码 %s）", rc)
			}
			return rc
		}
		if d, ok := p.(*packet.Disconnect); ok {
			rc = d.Code
		}
	}
}

// connect 完成一次 CONNECT 握手并返回 CONNACK。
func (c *testClient) connect(clientID string, clean bool) *packet.Connack {
	c.t.Helper()
	cp := &packet.Connect{
		Version:    c.ver,
		ClientID:   []byte(clientID),
		CleanStart: clean,
		KeepAlive:  0,
	}
	if !clean && c.ver == packet.V5 {
		cp.Props.SessionExpiry = 3600
		cp.Props.Set(packet.PropSessionExpiry)
	}
	c.send(cp)
	return c.expect(packet.CONNACK).(*packet.Connack)
}

// subscribe 订阅一个过滤器并返回 SUBACK 的原因码。
func (c *testClient) subscribe(filter string, qos packet.QoS) reason.Code {
	c.t.Helper()
	c.send(&packet.Subscribe{
		PacketID: c.nextPID(),
		Filters:  []packet.Subscription{{Filter: []byte(filter), QoS: qos}},
	})
	ack := c.expect(packet.SUBACK).(*packet.Suback)
	if len(ack.Codes) != 1 {
		c.t.Fatalf("SUBACK 原因码数 = %d", len(ack.Codes))
	}
	return ack.Codes[0]
}

// publish 发布一条消息。QoS 大于 0 时等待并返回确认的原因码。
func (c *testClient) publish(name string, payload string, qos packet.QoS, retain bool) reason.Code {
	c.t.Helper()
	pp := &packet.Publish{
		Topic:   []byte(name),
		Payload: []byte(payload),
		QoS:     qos,
		Retain:  retain,
	}
	if qos > packet.QoS0 {
		pp.PacketID = c.nextPID()
	}
	c.send(pp)
	switch qos {
	case packet.QoS1:
		return c.expect(packet.PUBACK).(*packet.Ack).Code
	case packet.QoS2:
		rec := c.expect(packet.PUBREC).(*packet.Ack)
		c.send(&packet.Ack{Kind: packet.PUBREL, PacketID: rec.PacketID})
		c.expect(packet.PUBCOMP)
		return rec.Code
	}
	return reason.Success
}

// expectPublish 读取一条投递过来的消息。
func (c *testClient) expectPublish() *packet.Publish {
	c.t.Helper()
	pp := c.expect(packet.PUBLISH).(*packet.Publish)
	// 收到后按 QoS 回确认，避免服务端侧的在途表堆积。
	switch pp.QoS {
	case packet.QoS1:
		c.send(&packet.Ack{Kind: packet.PUBACK, PacketID: pp.PacketID})
	case packet.QoS2:
		c.send(&packet.Ack{Kind: packet.PUBREC, PacketID: pp.PacketID})
		rel := c.expect(packet.PUBREL).(*packet.Ack)
		c.send(&packet.Ack{Kind: packet.PUBCOMP, PacketID: rel.PacketID})
	}
	return pp
}

// 常用的策略片段。
const (
	// policyFull 放行一切，用于验证非策略相关的行为。
	policyFull = `{"Statement":[{"Effect":"Allow","Action":"iot:*","Resource":"*"}]}`
	// policyDeviceScoped 只放行设备自己名下的主题，是 IoT 的典型形态。
	policyDeviceScoped = `{"Statement":[
	  {"Effect":"Allow","Action":"iot:Connect",
	   "Resource":"arn:aws:iot:*:*:client/${iot:ClientId}"},
	  {"Effect":"Allow","Action":["iot:Publish","iot:Receive","iot:RetainPublish"],
	   "Resource":"arn:aws:iot:*:*:topic/$aws/things/${iot:Connection.Thing.ThingName}/*"},
	  {"Effect":"Allow","Action":"iot:Subscribe",
	   "Resource":"arn:aws:iot:*:*:topicfilter/$aws/things/${iot:Connection.Thing.ThingName}/*"}
	]}`
)

func fp(n byte) meta.CertFingerprint {
	var f meta.CertFingerprint
	f[0], f[31] = n, n
	return f
}

// certInfo 构造一个带证书的连接信息。
func certInfo(f meta.CertFingerprint, cn string) ConnInfo {
	return ConnInfo{
		HasCert:     true,
		CertFP:      f,
		CertSerial:  "SN-" + cn,
		CertSubject: authz.DN{CommonName: cn, Organization: "Acme"},
		CertIssuer:  authz.DN{CommonName: "Acme CA"},
		TLSVersion:  0x0304,
		ALPN:        "x-amzn-mqtt-ca",
		HandshakeMS: 1.5,
	}
}

// collect 订阅事件总线并收集事件，返回取消函数。
func (r *rig) collect(f events.Filter) (func() []events.Event, func()) {
	ch, cancel := r.bus.Subscribe(f, 256)
	var mu sync.Mutex
	var got []events.Event
	done := make(chan struct{})
	go func() {
		for e := range ch {
			mu.Lock()
			got = append(got, e)
			mu.Unlock()
		}
		close(done)
	}()
	return func() []events.Event {
			mu.Lock()
			defer mu.Unlock()
			return append([]events.Event(nil), got...)
		}, func() {
			cancel()
			<-done
		}
}
