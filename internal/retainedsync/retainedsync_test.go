package retainedsync

import (
	"context"
	"errors"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/mqtt/topic"
	"github.com/itmisx/open-iot-core/internal/router"
)

// captureMesh 是一个只记不发的 mesh 出口。
//
// 它把"发给对端"退化成"追加到一个切片"，于是用例可以自己决定什么时候、
// 以什么顺序把这些更新交给对端——而乱序与重复恰好是覆盖判据唯一会出错
// 的地方。
type captureMesh struct {
	peer cluster.NodeID
	out  *[]cluster.RetainedUpdate
	// failures 非零时按失败处理，用来验证一个对端发不出去不影响计数之外
	// 的东西。
	fail bool
}

func (m captureMesh) Peers() []cluster.NodeID { return []cluster.NodeID{m.peer} }

func (m captureMesh) SendMesh(_ cluster.NodeID, p cluster.MeshPayload) error {
	if m.fail {
		return cluster.ErrRequestUnsent
	}
	*m.out = append(*m.out, p.Retained...)
	return nil
}

// 保留消息跨节点同步的收敛不变量（TST-155）。
//
// 这里不起真的三节点：那一套在 tests/cluster/run.sh（要 openssl、要等
// 选举，不进门禁）。可以分叉的东西只有一个——**覆盖判据**，所以这条用例
// 把两个真的 router.RetainedStore 接在真的转换函数两头，再把投递刻意打乱
// 并重复，然后断言两边逐条相同。
//
// 判据是"两边的集合相同"，不是"两边各有一条"：后者在分叉时同样成立，
// 证明不了任何东西。

// retainedNode 是模拟里的一个节点：一个真路由器加一个真同步器。
type retainedNode struct {
	id  string
	rt  *router.Router
	sy  *Syncer
	now int64
}

func newRetainedNode(t *testing.T, id string, out *[]cluster.RetainedUpdate) *retainedNode {
	t.Helper()
	rt := router.New(router.Options{
		Self: cluster.NodeID(id), Limits: topic.DefaultLimits(),
		Now: func() int64 { return 1 },
	})
	n := &retainedNode{id: id, rt: rt, now: 1}
	n.sy = New(Options{
		Router: rt,
		Mesh:   captureMesh{peer: "peer", out: out},
		NowMs:  func() int64 { return n.now },
	})
	// 不给 Cold：这些用例里磁盘不参与判定，而 Attach 的其余部分
	// （挂复制钩子）正是要验的。
	if _, _, err := n.sy.Attach(); err != nil {
		t.Fatal(err)
	}
	return n
}

// drain 把本节点排出的广播搬到发往对端的队列里。
func (n *retainedNode) drain() {
	for n.sy.flushOnce() {
	}
}

// snapshot 取本节点全部条目（含墓碑）的可比较形式。
func (n *retainedNode) snapshot() map[string]string {
	out := map[string]string{}
	for _, m := range n.rt.Retained().All() {
		kind := "live:" + string(m.Payload)
		if m.Tombstone() {
			kind = "tomb"
		}
		out[m.Topic] = kind + "@" + itoaU(m.Version.Counter) + ":" + m.Version.Node
	}
	return out
}

func itoaU(v uint64) string {
	if v == 0 {
		return "0"
	}
	var b []byte
	for v > 0 {
		b = append([]byte{byte('0' + v%10)}, b...)
		v /= 10
	}
	return string(b)
}

func TestRetainedConvergesAcrossNodes(t *testing.T) {
	topics := []string{"a/1", "a/2", "b/1"}
	// 固定种子集，与确定性模拟同一个路子：失败时可直接复现。
	for _, seed := range []int64{1, 2, 3, 7, 11, 23, 101} {
		t.Run("seed="+itoaU(uint64(seed)), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			var aToB, bToA []cluster.RetainedUpdate
			a := newRetainedNode(t, "node-a", &aToB)
			b := newRetainedNode(t, "node-b", &bToA)
			nodes := []*retainedNode{a, b}

			for step := 0; step < 200; step++ {
				n := nodes[rng.Intn(len(nodes))]
				name := topics[rng.Intn(len(topics))]
				switch rng.Intn(3) {
				case 0, 1:
					// 本地发布一条 retained。
					n.rt.Retained().Set(name, &router.Message{
						Topic:   name,
						Payload: []byte(n.id + "-" + itoaU(uint64(step))),
					}, n.rt.NextVersion())
				default:
					// 本地清除。
					n.rt.Retained().Set(name, &router.Message{Topic: name},
						n.rt.NextVersion())
				}
				n.drain()

				// 投递一部分，刻意**乱序并重复**：收端必须靠 Version 定序，
				// 而不是靠到达顺序。
				if rng.Intn(2) == 0 {
					deliverSome(rng, &aToB, b)
				}
				if rng.Intn(2) == 0 {
					deliverSome(rng, &bToA, a)
				}
			}

			// 收敛窗口：把两边的队列彻底排空，互投到不再有新东西。
			// 这几轮同样打乱顺序——两个节点收到的是同一批更新而顺序不同，
			// 这正是"谁后到谁赢"会分叉、而确定性全序不会的那个情形。
			for i := 0; i < 8; i++ {
				a.drain()
				b.drain()
				deliverAll(rng, &aToB, b)
				deliverAll(rng, &bToA, a)
			}

			sa, sb := a.snapshot(), b.snapshot()
			if len(sa) != len(sb) {
				t.Fatalf("条数不同: a=%d b=%d\na=%v\nb=%v", len(sa), len(sb), sa, sb)
			}
			keys := make([]string, 0, len(sa))
			for k := range sa {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				if sa[k] != sb[k] {
					t.Fatalf("主题 %q 分叉: a=%q b=%q（覆盖判据不是确定性全序时就会这样）",
						k, sa[k], sb[k])
				}
			}
		})
	}
}

// deliverSome 投递队列里的一部分，顺序打乱，并有一定概率重复投递一条。
func deliverSome(rng *rand.Rand, q *[]cluster.RetainedUpdate, to *retainedNode) {
	if len(*q) == 0 {
		return
	}
	n := rng.Intn(len(*q)) + 1
	batch := (*q)[:n]
	*q = (*q)[n:]
	rng.Shuffle(len(batch), func(i, j int) { batch[i], batch[j] = batch[j], batch[i] })
	to.sy.ApplyRemote(batch)
	// 重复投递一次：广播会重复（事件广播与 dump 会撞在一起），
	// 合并必须是幂等的。
	if rng.Intn(3) == 0 {
		to.sy.ApplyRemote(batch)
	}
	// 远端更新**不得**再被广播回去，否则两个节点之间无限弹。
	to.drainExpectEmpty()
}

func deliverAll(rng *rand.Rand, q *[]cluster.RetainedUpdate, to *retainedNode) {
	if len(*q) == 0 {
		return
	}
	batch := *q
	*q = nil
	rng.Shuffle(len(batch), func(i, j int) { batch[i], batch[j] = batch[j], batch[i] })
	to.sy.ApplyRemote(batch)
	to.drainExpectEmpty()
}

// drainExpectEmpty 丢掉应用远端更新后本不该存在的广播。
//
// 它不断言为空，而是把它们丢掉——断言放在 TestRemoteRetainedIsNotReflected
// 里单独做，这样这条用例失败时指向的是收敛，不是转发。
func (n *retainedNode) drainExpectEmpty() {
	for {
		select {
		case <-n.sy.queue:
		default:
			return
		}
	}
}

// TestRemoteRetainedIsNotReflected 钉住"远端来的更新不再广播回去"。
//
// 反过来写的后果是两个节点之间无限弹（与帧的不再转发同理，CLU-077），
// 而现象是 mesh 被一条 retained 打满。
func TestRemoteRetainedIsNotReflected(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	n.sy.ApplyRemote([]cluster.RetainedUpdate{{
		Topic: "a/1", Payload: []byte("x"), Counter: 9, Node: "node-b",
	}})
	select {
	case u := <-n.sy.queue:
		t.Fatalf("远端更新被广播回去了: %+v", u)
	default:
	}
	// 顺带验 Lamport 的接收规则：本地计数器被抬到对端之上（MQTT-123）。
	if v := n.rt.NextVersion(); v.Counter <= 9 {
		t.Fatalf("收到远端版本 9 之后的下一个版本 = %d，应大于 9；"+
			"不抬的后果是本节点新发的 retained 被更老的远端那条盖掉", v.Counter)
	}
}

// TestRetainedBroadcastDropsAreCounted 钉住队列满时的计数（MQTT-126）。
//
// 丢弃本身是允许的（发布路径不能等网络），但它是这条路径上唯一的外部
// 信号——不计数就等于"部分节点缺几条 retained"这件事没有任何地方能看出来。
func TestRetainedBroadcastDropsAreCounted(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	// 换一条容量为 1 的队列，第二条起必丢。
	n.sy.queue = make(chan cluster.RetainedUpdate, 1)
	for i := 0; i < 5; i++ {
		n.rt.Retained().Set("a/1", &router.Message{
			Topic: "a/1", Payload: []byte("x"),
		}, n.rt.NextVersion())
	}
	if got := n.sy.Stats().Drops; got != 4 {
		t.Fatalf("丢弃计数 = %d，期望 4", got)
	}
}

// retainedDumpTo 把 from 的全集按 dumpRetainedTo 的那套转换搬给 to。
//
// 不直接调 dumpRetainedTo：那一支要一个真的复制组（它走 SendMesh）。这里
// 复制的是它唯一有判定意义的那部分——**含墓碑的全集**（CLU-108），漏掉
// 墓碑的话"补齐"反而会把已清除的主题复活。
func retainedDumpTo(from, to *retainedNode) {
	all := from.rt.Retained().All()
	ups := make([]cluster.RetainedUpdate, 0, len(all))
	for _, m := range all {
		ups = append(ups, cluster.RetainedUpdate{
			Topic: m.Topic, Payload: m.Payload, Props: m.Props, QoS: m.QoS,
			Counter: m.Version.Counter, Node: m.Version.Node,
			ExpiryUnixMs: m.ExpiryUnixMs, StoredAtUnixMs: m.StoredAtUnixMs,
		})
	}
	to.sy.ApplyRemote(ups)
	// 补齐同样不得把远端的东西再广播回去。
	to.drainExpectEmpty()
}

// TestRetainedDigestHealsDroppedBroadcast 丢掉的那一条广播要能自愈
// （MQTT-163，取代 MQTT-125 写下的那条边界）。
//
// 这是整条特性存在的理由：稳态下丢一条广播，原先没有任何机制会发现——
// 那个节点一直缺这一条，直到该主题下一次发布或有新对端出现，而两边都
// 不报错。用例因此刻意**丢掉**一条广播（队列满时就是这样），再走一遍
// 对账的判定，断言补齐之后两边相等。
func TestRetainedDigestHealsDroppedBroadcast(t *testing.T) {
	var aToB, bToA []cluster.RetainedUpdate
	a := newRetainedNode(t, "node-a", &aToB)
	b := newRetainedNode(t, "node-b", &bToA)

	// 第一条正常同步过去：此时两边摘要必须相等，否则后面的判定没有意义。
	a.rt.Retained().Set("sensor/1", &router.Message{
		Topic: "sensor/1", Payload: []byte("v1"),
	}, a.rt.NextVersion())
	a.drain()
	b.sy.ApplyRemote(aToB)
	aToB = aToB[:0]
	if da, db := a.rt.Retained().Digest(), b.rt.Retained().Digest(); !da.Equal(db) {
		t.Fatalf("正常同步之后摘要就不等: %+v vs %+v", da, db)
	}

	// 第二条的广播**丢掉**：排出来就扔了，等价于 broadcastRetained 入队
	// 时发现队列已满。
	a.rt.Retained().Set("sensor/2", &router.Message{
		Topic: "sensor/2", Payload: []byte("v2"),
	}, a.rt.NextVersion())
	a.drain()
	aToB = aToB[:0]

	da, db := a.rt.Retained().Digest(), b.rt.Retained().Digest()
	if da.Equal(db) {
		t.Fatal("丢了一条广播之后摘要仍然相等——摘要没有覆盖这类分歧")
	}

	// 对账的判定：本地集合稳定之后，连续不等满了轮数才请求全量。
	// 走真的入口（通告进来 → 开一轮 → 问一次），而不是单独验那个计数器：
	// 判定与"摘要从哪来"接错过一次就全盘失效，而那恰恰不在计数器里。
	a.announceFrom("node-b", db)
	// 第一轮没有上一轮可比，所以"稳定"不成立——这正是防止一次写入之后
	// 立刻判定分歧的那一条。
	if a.sy.BeginRound().WantsDumpFrom("node-b") {
		t.Fatal("第一轮就请求了全量：本地集合还没判定稳定")
	}
	for round := 1; round <= mismatchRounds; round++ {
		asked := a.sy.BeginRound().WantsDumpFrom("node-b")
		if asked != (round == mismatchRounds) {
			t.Fatalf("第 %d 轮的判定 = %v，期望只在第 %d 轮请求",
				round+1, asked, mismatchRounds)
		}
	}

	// b 按请求回一份全量，a 据此补齐。
	retainedDumpTo(b, a)
	// 真正让 b 补上的是 a 这一侧的对称判定：同一份摘要在两边算出同样的
	// 不等，所以 b 也会请求，于是 a 也 dump 过去。
	retainedDumpTo(a, b)
	if da, db := a.rt.Retained().Digest(), b.rt.Retained().Digest(); !da.Equal(db) {
		t.Fatalf("补齐之后仍不等: %+v vs %+v", da, db)
	}
	if _, ok := b.rt.Retained().Get([]byte("sensor/2")); !ok {
		t.Fatal("补齐之后 b 仍然缺那条被丢掉的 retained")
	}
}

// TestRetainedDigestHealsDroppedClear 丢掉的是**清除**时同样要自愈。
//
// 这一半单独测，因为它走的是墓碑那条路：b 本地留着一条活的记录，而 a 上
// 是墓碑。补齐必须把墓碑带过去（CLU-108），否则 b 那条活记录会一直在，
// 而且下一次 dump 还会把它送回 a——已清除的 retained 自己回来了。
func TestRetainedDigestHealsDroppedClear(t *testing.T) {
	var aToB, bToA []cluster.RetainedUpdate
	a := newRetainedNode(t, "node-a", &aToB)
	b := newRetainedNode(t, "node-b", &bToA)

	a.rt.Retained().Set("sensor/1", &router.Message{
		Topic: "sensor/1", Payload: []byte("v1"),
	}, a.rt.NextVersion())
	a.drain()
	b.sy.ApplyRemote(aToB)
	aToB = aToB[:0]

	// 清除，并丢掉这次广播。
	a.rt.Retained().Set("sensor/1", &router.Message{Topic: "sensor/1"},
		a.rt.NextVersion())
	a.drain()
	aToB = aToB[:0]

	da, db := a.rt.Retained().Digest(), b.rt.Retained().Digest()
	if da.Equal(db) {
		t.Fatalf("漏掉一次清除之后摘要仍相等: %+v", da)
	}
	// a 这边已经没有可见条目，b 那边还有一条——摘要的条数差能直接看出来。
	if da.Entries != 0 || db.Entries != 1 {
		t.Fatalf("条数 = a:%d b:%d，期望 0 与 1", da.Entries, db.Entries)
	}

	retainedDumpTo(a, b)
	retainedDumpTo(b, a)
	if da, db := a.rt.Retained().Digest(), b.rt.Retained().Digest(); !da.Equal(db) {
		t.Fatalf("补齐之后仍不等: %+v vs %+v", da, db)
	}
	if _, ok := b.rt.Retained().Get([]byte("sensor/1")); ok {
		t.Fatal("b 上那条已被清除的 retained 没有被撤掉")
	}
	if _, ok := a.rt.Retained().Get([]byte("sensor/1")); ok {
		t.Fatal("a 上已清除的 retained 被 b 的全量复活了（墓碑没起作用）")
	}
}

// announceFrom 模拟收到一条对端通告，只带摘要。
func (n *retainedNode) announceFrom(peer cluster.NodeID, d router.RetainedDigest) {
	n.sy.OnAnnounce(peer, cluster.MeshPayload{
		RetainedDigestSet: true,
		RetainedDigest:    d.Sum,
		RetainedEntries:   d.Entries,
	})
}

// setRetained 在本节点写一条 retained，并把它排出的广播扔掉。
//
// 扔掉是故意的：这几条用例要的就是"本地变了而对端没收到"。
func (n *retainedNode) setRetained(topic, payload string) {
	n.rt.Retained().Set(topic, &router.Message{
		Topic: topic, Payload: []byte(payload),
	}, n.rt.NextVersion())
	for n.sy.flushOnce() {
	}
}

// TestReconcilerHoldsOffWhileWriting 本地集合在变时不判定分歧（MQTT-163）。
//
// 没有这一条的后果不是误报一次，而是**持续**误报：一个每轮都有 retained
// 写入的集群里摘要几乎永远不等，于是每三轮就对每个对端拉一次全量，而
// 集合其实一直在收敛。表现是"集群一忙起来内网流量就翻几倍"。
func TestReconcilerHoldsOffWhileWriting(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	// 对端的摘要固定在一个与本地永远不等的值上。
	n.announceFrom("peer", router.RetainedDigest{Entries: 99, Sum: 99})
	for i := range 10 {
		// 每轮都写一条新主题：本地摘要每轮都变。
		n.setRetained("t/"+itoaU(uint64(i)), "x")
		if n.sy.BeginRound().WantsDumpFrom("peer") {
			t.Fatalf("第 %d 轮：持续写入期间请求了全量", i)
		}
	}
	// 写入停下来之后它才该判定——否则这条闸等于把对账整个关掉了。
	var asked bool
	for i := 0; i <= mismatchRounds; i++ {
		if n.sy.BeginRound().WantsDumpFrom("peer") {
			asked = true
			break
		}
	}
	if !asked {
		t.Fatal("写入停止之后仍然不判定分歧：这条闸把对账关掉了")
	}
}

// TestReconcilerRateLimitsResync 修不好的分歧不得变成每三轮一次全量
// （MQTT-163）。
//
// dump 与消息帧共用同一条 TLS 连接，所以"一直补"比"偶尔补"更坏。限速
// 之后指标仍然在涨，于是问题可见而不伤运行。
func TestReconcilerRateLimitsResync(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	n.now = 5_000_000
	n.setRetained("t/1", "x")
	n.announceFrom("peer", router.RetainedDigest{Entries: 99, Sum: 99})
	ask := func() bool { return n.sy.BeginRound().WantsDumpFrom("peer") }
	// 第一轮不稳定（没有上一轮可比），之后连续不等到第 mismatchRounds
	// 轮才请求。
	ask()
	for i := 1; i < mismatchRounds; i++ {
		if ask() {
			t.Fatalf("第 %d 轮就请求了全量", i+1)
		}
	}
	if !ask() {
		t.Fatal("连续不等满了轮数却没请求全量")
	}
	if got := n.sy.Stats().Resyncs; got != 1 {
		t.Fatalf("补齐计数 = %d，期望 1", got)
	}
	// 紧接着再数满轮数也不该再请求：限速窗口还没过。
	n.now += 1000
	for i := 0; i < mismatchRounds*2; i++ {
		if ask() {
			t.Fatal("限速窗口内又请求了一次全量")
		}
	}
	// 窗口一过就该立刻再补一次，而不是重新数三轮：分歧从头到尾一直在，
	// 重新数会让每次补齐之间多出三个通告周期。
	n.now += resyncMinIntervalMs + 1
	if !ask() {
		t.Fatal("限速窗口过了之后没有再请求")
	}
	// 而且紧接着又进入下一个限速窗口。
	if ask() {
		t.Fatal("连续两轮都请求了全量")
	}
	// 不等的次数一直在涨，而补齐只有两次——两个数分开给就是为了这个
	// 读法（OBS-177）。
	st := n.sy.Stats()
	if st.Resyncs != 2 || st.Mismatches < uint64(mismatchRounds) {
		t.Fatalf("补齐 = %d 不等 = %d", st.Resyncs, st.Mismatches)
	}
}

// TestReconcilerResetsOnMatch 摘要一相等就把计数清零。
//
// 不清零的话，几次互不相干的瞬态不等会攒够轮数，于是一个从来没丢过广播
// 的集群也会周期性地拉全量。
func TestReconcilerResetsOnMatch(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	n.setRetained("t/1", "x")
	local := n.rt.Retained().Digest()
	diff := router.RetainedDigest{Entries: 99, Sum: 99}
	// 先让本地稳定一轮。
	n.announceFrom("peer", local)
	n.sy.BeginRound().WantsDumpFrom("peer")
	for i := 0; i < mismatchRounds*3; i++ {
		// 不等一轮、相等一轮，交替。
		if i%2 == 0 {
			n.announceFrom("peer", diff)
		} else {
			n.announceFrom("peer", local)
		}
		if n.sy.BeginRound().WantsDumpFrom("peer") {
			t.Fatalf("第 %d 轮：瞬态不等攒够了轮数", i)
		}
	}
}

// TestUnknownPeerDigestIsNotCompared 没带过摘要的对端不参与对账
// （MQTT-163）。
//
// 旧版本的节点根本不填那两个字段，而空集合的摘要正是条数 0、和 0。混同
// 的后果是：只要本节点自己有一条 retained，就每轮都判定分歧，于是每三轮
// 对那个旧节点拉一次全量。
func TestUnknownPeerDigestIsNotCompared(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	n.setRetained("t/1", "x")
	// 对端只发了一条不带摘要的通告。
	n.sy.OnAnnounce("peer", cluster.MeshPayload{Filters: []string{}})
	for i := 0; i < mismatchRounds*3; i++ {
		if n.sy.BeginRound().WantsDumpFrom("peer") {
			t.Fatal("对没带过摘要的对端判定了分歧")
		}
	}
	if got := n.sy.Stats().Mismatches; got != 0 {
		t.Fatalf("不等计数 = %d，期望 0", got)
	}
}

// TestDumpRequestIsRecordedAndTakenOnce 对端的全量请求只该被执行一次。
//
// 取走即清空：留着的话，一次请求会让每个通告周期都发一份全量，而 dump
// 与消息帧共用同一条 TLS 连接。
func TestDumpRequestIsRecordedAndTakenOnce(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	n.sy.OnAnnounce("peer", cluster.MeshPayload{RetainedSync: true})
	reqs := n.sy.TakeDumpRequests()
	if !reqs["peer"] {
		t.Fatal("对端的全量请求没记下来")
	}
	if len(n.sy.TakeDumpRequests()) != 0 {
		t.Fatal("全量请求被取走之后还在：会每个周期都发一份")
	}
}

// TestDumpCarriesTombstones 全量必须带墓碑（CLU-108、MQTT-124）。
//
// 漏掉墓碑的"补齐"会把已清除的主题复活，而两边都不报错。
func TestDumpCarriesTombstones(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	n.setRetained("t/live", "x")
	n.setRetained("t/gone", "y")
	n.rt.Retained().Set("t/gone", &router.Message{Topic: "t/gone"},
		n.rt.NextVersion())
	for n.sy.flushOnce() {
	}
	out = out[:0]
	n.sy.Dump("peer")
	var sawTomb bool
	for _, u := range out {
		if u.Topic == "t/gone" && len(u.Payload) == 0 {
			sawTomb = true
		}
	}
	if !sawTomb {
		t.Fatal("全量里没有墓碑：补齐会让已清除的主题复活")
	}
}

// TestReconcilerRestartsCountAfterLocalWrite 本地写一次就要重新数轮数
// （MQTT-163）。
//
// 这一条与 HoldsOffWhileWriting 不是同一件事：那条说的是"正在写的那几轮
// 不判定"，这条说的是写完之后**不能接着之前的计数**。接着数的后果是
// 偶尔写一次的集群里，攒了两轮的不等加上写完后的一轮就凑够三轮——而
// 那三轮里有一轮的不等本来就是传播窗口。
//
// 判据必须是"轮数从头开始"而不是"这一轮没请求"：后者在只去掉清零那一步
// 时照样成立（另一条闸会挡住），于是测不出清零有没有生效。
func TestReconcilerRestartsCountAfterLocalWrite(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	n.setRetained("t/1", "x")
	n.announceFrom("peer", router.RetainedDigest{Entries: 99, Sum: 99})
	// 稳定地攒到"还差一轮"。
	for i := 0; i < mismatchRounds-1; i++ {
		if n.sy.BeginRound().WantsDumpFrom("peer") {
			t.Fatalf("第 %d 轮就请求了全量", i+1)
		}
	}
	// 本地写一次：计数必须归零。
	n.setRetained("t/2", "y")
	n.announceFrom("peer", router.RetainedDigest{Entries: 99, Sum: 99})
	// 写入那一轮本身不判定（本地摘要变了）。
	if n.sy.BeginRound().WantsDumpFrom("peer") {
		t.Fatal("本地刚写过就判定了分歧")
	}
	// 之后要重新数满 mismatchRounds 轮。少一轮就请求，说明清零没生效。
	for i := 0; i < mismatchRounds-1; i++ {
		if n.sy.BeginRound().WantsDumpFrom("peer") {
			t.Fatalf("本地写过之后第 %d 轮就请求了全量：轮数没有从头数", i+1)
		}
	}
	if !n.sy.BeginRound().WantsDumpFrom("peer") {
		t.Fatal("重新数满轮数之后没有请求全量")
	}
}

// fakeCold 是内存里的冷层替身。
//
// 它同时是写穿透的出口与装载来源——Attach 要求这两件事是同一个库
// （见 ColdStore 的说明），用两个对象就测不出那一条。
type fakeCold struct {
	entries map[string]*router.Message
	maxVer  router.Version
	loadErr error
}

func newFakeCold() *fakeCold {
	return &fakeCold{entries: map[string]*router.Message{}}
}

func (c *fakeCold) PutRetained(topic string, m *router.Message, v router.Version) error {
	cp := *m
	cp.Topic = topic
	cp.Version = v
	c.entries[topic] = &cp
	if v.Counter > c.maxVer.Counter {
		c.maxVer = v
	}
	return nil
}

func (c *fakeCold) DeleteRetained(topic string) error {
	delete(c.entries, topic)
	return nil
}

func (c *fakeCold) LoadInto(s *router.RetainedStore) (int, router.Version, error) {
	if c.loadErr != nil {
		return 0, router.Version{}, c.loadErr
	}
	all := make([]*router.Message, 0, len(c.entries))
	for _, m := range c.entries {
		all = append(all, m)
	}
	s.Replace(all)
	return len(all), c.maxVer, nil
}

// TestAttachWiresLoadSeedAndSink Attach 的四件事要一起生效。
//
// 顺序与完整性都有判据：少了 SeedVersion，新发的 retained 会拿到版本 1
// 而被恢复出来的旧记录挡住并静默丢失；少了 SetSink，写入不落盘而且要到
// 下次重启才看得出来。
func TestAttachWiresLoadSeedAndSink(t *testing.T) {
	cold := newFakeCold()
	_ = cold.PutRetained("old/1", &router.Message{Payload: []byte("v")},
		router.Version{Counter: 40, Node: "node-z"})
	rt := router.New(router.Options{
		Self: "node-a", Limits: topic.DefaultLimits(), Now: func() int64 { return 1 },
	})
	var out []cluster.RetainedUpdate
	sy := New(Options{
		Router: rt, Cold: cold,
		Mesh:  captureMesh{peer: "peer", out: &out},
		NowMs: func() int64 { return 1 },
	})
	n, maxVer, err := sy.Attach()
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || maxVer.Counter != 40 {
		t.Fatalf("装载 = %d 条，水位 = %+v", n, maxVer)
	}
	// 计数器被抬到水位之上：不抬的后果是下面这条新发布拿到版本 1，
	// 而它比 40 小，于是**写不进去**。
	if v := rt.NextVersion(); v.Counter <= 40 {
		t.Fatalf("下一个版本 = %d，应大于水位 40", v.Counter)
	}
	// 写穿透：新写入要进冷层。
	rt.Retained().Set("new/1", &router.Message{Payload: []byte("x")}, rt.NextVersion())
	if _, ok := cold.entries["new/1"]; !ok {
		t.Fatal("新写入没有落到冷层：SetSink 没挂上")
	}
	// 复制钩子：同一次写入也要排进广播队列。
	if len(out) == 0 {
		for sy.flushOnce() {
		}
	}
	if len(out) == 0 {
		t.Fatal("新写入没有进广播队列：SetReplicator 没挂上")
	}
}

// TestAttachReportsLoadError 装载失败要往上报，不得当成空库继续。
//
// 当成空库的后果是这个节点带着一张空的保留表开始服务，而它的对端有全量：
// 下一次对账会判定分歧并补齐，但在那之前订阅者读到的是"这条 retained
// 不存在"。启动失败比这个好。
func TestAttachReportsLoadError(t *testing.T) {
	cold := newFakeCold()
	cold.loadErr = errors.New("盘坏了")
	rt := router.New(router.Options{
		Self: "node-a", Limits: topic.DefaultLimits(), Now: func() int64 { return 1 },
	})
	sy := New(Options{Router: rt, Cold: cold, NowMs: func() int64 { return 1 }})
	if _, _, err := sy.Attach(); err == nil {
		t.Fatal("装载失败却返回了成功")
	}
}

// TestReloadRehydratesFromCold Reload 要把内存换成冷层那一份（CLU-107）。
//
// 它的调用点是 Raft 快照安装之后：那一步整库替换，于是磁盘上已经是
// leader 的 retained 而内存里还是自己的。不重载的表现是"重启之后
// retained 变了"。
func TestReloadRehydratesFromCold(t *testing.T) {
	cold := newFakeCold()
	rt := router.New(router.Options{
		Self: "node-a", Limits: topic.DefaultLimits(), Now: func() int64 { return 1 },
	})
	sy := New(Options{Router: rt, Cold: cold, NowMs: func() int64 { return 1 }})
	if _, _, err := sy.Attach(); err != nil {
		t.Fatal(err)
	}
	// 模拟快照安装：冷层被换成了 leader 那一份，内存还是旧的。
	rt.Retained().Apply("mine/1", &router.Message{Payload: []byte("mine")},
		router.Version{Counter: 1, Node: "node-a"})
	cold.entries = map[string]*router.Message{
		"leader/1": {Topic: "leader/1", Payload: []byte("theirs"),
			Version: router.Version{Counter: 7, Node: "node-b"}},
	}
	cold.maxVer = router.Version{Counter: 7, Node: "node-b"}
	n, err := sy.Reload()
	if err != nil || n != 1 {
		t.Fatalf("重载 = %d 条 err=%v", n, err)
	}
	if _, ok := rt.Retained().Get([]byte("leader/1")); !ok {
		t.Fatal("重载之后读不到 leader 那一条")
	}
	if _, ok := rt.Retained().Get([]byte("mine/1")); ok {
		t.Fatal("重载是整体替换，本地那条不该还在")
	}
}

// TestForgetStopsComparingDepartedPeer 对端离开之后不再与它对账（CLU-101）。
//
// 留着的话，那份永远不会再更新的摘要会一直与本地不等。
func TestForgetStopsComparingDepartedPeer(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	n.setRetained("t/1", "x")
	n.announceFrom("peer", router.RetainedDigest{Entries: 99, Sum: 99})
	n.sy.OnAnnounce("peer", cluster.MeshPayload{RetainedSync: true})
	n.sy.Forget("peer")
	for i := 0; i < mismatchRounds*2; i++ {
		if n.sy.BeginRound().WantsDumpFrom("peer") {
			t.Fatal("已经忘掉的对端又被判定了分歧")
		}
	}
	if len(n.sy.TakeDumpRequests()) != 0 {
		t.Fatal("已经忘掉的对端的全量请求还留着")
	}
}

// TestFillAlwaysMarksDigestPresent 空集合也要把"带了摘要"这一位置上。
//
// 不置位的后果见 RetainedDigestSet：对端会把本节点当成旧版本节点，于是
// 永远不与它对账——而那正是整条特性失效的样子，并且没有任何报错。
func TestFillAlwaysMarksDigestPresent(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	var p cluster.MeshPayload
	n.sy.BeginRound().Fill(&p)
	if !p.RetainedDigestSet || p.RetainedEntries != 0 || p.RetainedDigest != 0 {
		t.Fatalf("空集合的通告 = %+v，期望置位且条数与和都是 0",
			struct {
				Set     bool
				Entries uint32
				Sum     uint64
			}{p.RetainedDigestSet, p.RetainedEntries, p.RetainedDigest})
	}
	n.setRetained("t/1", "x")
	var q cluster.MeshPayload
	n.sy.BeginRound().Fill(&q)
	if !q.RetainedDigestSet || q.RetainedEntries != 1 {
		t.Fatalf("有一条时的通告 = 置位 %v 条数 %d", q.RetainedDigestSet, q.RetainedEntries)
	}
}

// TestStandaloneDoesNothingButSweep 单机下这一层只回收，不广播也不对账。
//
// 判据是"不 panic 也不入队"而不是"没有 mesh"：单机把这些调用都走一遍是
// 正常的（回收协程、以及清除走的同一条路），所以它们必须都是空操作。
func TestStandaloneDoesNothingButSweep(t *testing.T) {
	rt := router.New(router.Options{
		Self: "node-a", Limits: topic.DefaultLimits(), Now: func() int64 { return 1 },
	})
	sy := New(Options{Router: rt, NowMs: func() int64 { return 1 }})
	if _, _, err := sy.Attach(); err != nil {
		t.Fatal(err)
	}
	if sy.queue != nil {
		t.Fatal("单机下不该有广播队列")
	}
	rt.Retained().Set("t/1", &router.Message{Payload: []byte("x")}, rt.NextVersion())
	// 这几条都要是空操作，而不是 nil 解引用。
	sy.Broadcast("t/1", &router.Message{Payload: []byte("x")})
	sy.Dump("peer")
	sy.Forget("peer")
	if sy.flushOnce() {
		t.Fatal("单机下居然排出了一批广播")
	}
	if got := sy.Stats(); got.Drops != 0 || got.SendFailures != 0 {
		t.Fatalf("单机下的计数 = %+v，期望全 0", got)
	}
	// 回收照旧：墓碑在单机下也会产生。
	rt.Retained().Set("t/1", &router.Message{Topic: "t/1"}, rt.NextVersion())
	if rt.Retained().Digest().Entries != 0 {
		t.Fatal("清除之后摘要里还有可见条目")
	}
}

// TestSendFailuresAreCounted 发不出去要计数（OBS-177）。
//
// 一个对端发不出去不影响其余对端：为了一个慢节点放弃其余节点会把一次
// 发送失败放大成全网缺这一批。而计数是这件事唯一的外部信号。
func TestSendFailuresAreCounted(t *testing.T) {
	rt := router.New(router.Options{
		Self: "node-a", Limits: topic.DefaultLimits(), Now: func() int64 { return 1 },
	})
	var out []cluster.RetainedUpdate
	sy := New(Options{
		Router: rt, NowMs: func() int64 { return 1 },
		Mesh: captureMesh{peer: "peer", out: &out, fail: true},
	})
	if _, _, err := sy.Attach(); err != nil {
		t.Fatal(err)
	}
	rt.Retained().Set("t/1", &router.Message{Payload: []byte("x")}, rt.NextVersion())
	if !sy.flushOnce() {
		t.Fatal("队列里应当有一批")
	}
	if got := sy.Stats().SendFailures; got != 1 {
		t.Fatalf("发送失败计数 = %d，期望 1", got)
	}
	sy.Dump("peer")
	if got := sy.Stats().SendFailures; got != 2 {
		t.Fatalf("dump 失败没有计数: %d", got)
	}
}

// TestRunLoopsStopOnContextCancel 两个后台循环都要响应 ctx。
//
// 不响应的后果是关闭卡在 wg.Wait 上直到超时——这个坑在本仓库踩过三次
// （见 Server.bgCtx 的说明），所以每个新循环都要有这一条。
func TestRunLoopsStopOnContextCancel(t *testing.T) {
	var out []cluster.RetainedUpdate
	n := newRetainedNode(t, "node-a", &out)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{}, 2)
	go func() { n.sy.RunBroadcast(ctx); done <- struct{}{} }()
	go func() { n.sy.RunSweep(ctx); done <- struct{}{} }()
	cancel()
	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-time.After(testPatience):
			t.Fatal("后台循环没有在 ctx 取消后返回")
		}
	}
}

// testPatience 是等**真实时钟**的上限：死锁探测器，不是性能断言。
//
// 与 internal/broker 的同名值同一个理由：CI 是共享 runner，门禁又连着跑
// -race 与覆盖率两种插桩。等不到说明真的没发生，等得到就只是慢。
const testPatience = 30 * time.Second
