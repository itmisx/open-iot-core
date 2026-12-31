package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
	dbconfig "github.com/lni/dragonboat/v4/config"
	"github.com/lni/dragonboat/v4/raftio"
	pb "github.com/lni/dragonboat/v4/raftpb"
	sm "github.com/lni/dragonboat/v4/statemachine"
)

// dragonGroup 的接口面验收。
//
// 单节点仍然走真的共识路径（与 ARCH-057「单机也走一副本组」同一个理由）：
// 提案要进日志、要提交、要经状态机，只是多数派恰好是一个人。这条用例
// 要钉的是**换库之后上层看到的东西没变**——十个方法与 RaftGroup 一一对应，
// 身份映射两个方向都对得上。
func TestDragonGroupSurface(t *testing.T) {
	addr := freeLocalAddr(t)
	cold := &fakeCold{}
	g, err := newDragonGroup(DragonOptions{
		ID:           "node-a",
		Dir:          filepath.Join(t.TempDir(), "nh"),
		Replicas:     map[NodeID]uint64{"node-a": 1},
		Peers:        map[NodeID]string{"node-a": addr},
		Apply:        cold.apply,
		AppliedIndex: cold.index,
		SnapshotTo:   cold.snapshot,
		RestoreFrom:  cold.restore,
		Transport: &dragonTransportFactory{
			dial: func(string) (net.Conn, error) {
				return nil, errors.New("单节点不该拨号")
			},
		},
		Bootstrap:    true,
		RTT:          50 * time.Millisecond,
		ApplyTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("建组失败: %v", err)
	}
	t.Cleanup(func() { _ = g.Close() })

	// 等它当选。单节点也要走一次选举，不是立刻就是 leader。
	deadline := time.Now().Add(15 * time.Second)
	for !g.IsLeader() && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if !g.IsLeader() {
		t.Fatal("15 秒内没有当选 leader")
	}
	if got := g.LeaderID(); got != "node-a" {
		t.Fatalf("LeaderID = %q，期望 node-a；副本号到节点 ID 的反查没接对", got)
	}

	if err := g.Propose([]byte("x")); err != nil {
		t.Fatalf("提案失败: %v", err)
	}
	if got := cold.seen(); len(got) != 1 || got[0] != "x" {
		t.Fatalf("状态机收到 %v，期望 [x]", got)
	}
	if g.AppliedIndex() == 0 {
		t.Error("AppliedIndex 为 0：它该取自状态机（与视图 revision 一致）")
	}

	// Barrier 走 read index。它要是没接对（Lookup 把查询拒了），
	// 这里会拿到那条"读取不经状态机"的错误。
	if err := g.Barrier(10 * time.Second); err != nil {
		t.Fatalf("Barrier 失败: %v", err)
	}

	members := g.Members(context.Background())
	if len(members) != 1 || members[0].ID != "node-a" || members[0].Addr != addr {
		t.Fatalf("Members = %+v，期望一条 node-a/%s", members, addr)
	}

	if err := g.Snapshot(); err != nil {
		t.Fatalf("主动快照失败: %v", err)
	}

	// 非 leader 才能做的事在单节点上拿不到，但"没有副本号的节点加不进来"
	// 这条可以验——它是配置写错时的那条路。
	if err := g.AddMember("node-zzz", "127.0.0.1:1", 0); err == nil {
		t.Error("没有副本号的节点不该能加进来")
	}
}

// TestDragonGroupRejectsMissingReplicaID 本节点不在映射里要直接失败。
//
// 不拦的后果是它用一个零副本号去启动，而共识库把 0 当成"未指定"——
// 症状是组起不来或身份错乱，都不指向那张映射表。
func TestDragonGroupRejectsMissingReplicaID(t *testing.T) {
	_, err := newDragonGroup(DragonOptions{
		ID:       "node-a",
		Dir:      filepath.Join(t.TempDir(), "nh"),
		Replicas: map[NodeID]uint64{"node-b": 2},
		Peers:    map[NodeID]string{"node-a": freeLocalAddr(t)},
	})
	if err == nil {
		t.Fatal("本节点没有副本号时应当直接失败")
	}
}

// fakeCold 是用例里的"冷层"：一份数据加一个持久化的 applied index。
//
// 它模拟的正是 CLU-109 定下的那条规矩——**先写记录、再写 index**，
// 两者在同一份状态里，重启时一起回来。
type fakeCold struct {
	mu      sync.Mutex
	entries []string // 按应用顺序记下每条命令
	indexes []uint64 // 与 entries 对应的日志序号
	applied uint64   // 已持久化到哪一条
}

func (f *fakeCold) apply(index uint64, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if index <= f.applied {
		// 与 meta.LocalStore.ApplyCommitted 同一条判定：重放到已应用的
		// 那一段时跳过。用例里它**不该**被触发——dragonboat 根本不会
		// 把那些推过来，这里留着是为了让"真被推过来了"能看出来。
		f.entries = append(f.entries, "REPLAY:"+string(data))
		return nil
	}
	f.entries = append(f.entries, string(data))
	f.indexes = append(f.indexes, index)
	f.applied = index
	return nil
}

func (f *fakeCold) index() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.applied
}

func (f *fakeCold) snapshot(w io.Writer) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range f.entries {
		if _, err := io.WriteString(w, e+"\n"); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeCold) restore(r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries = nil
	for _, line := range bytes.Split(bytes.TrimRight(b, "\n"), []byte("\n")) {
		if len(line) > 0 {
			f.entries = append(f.entries, string(line))
		}
	}
	return nil
}

func (f *fakeCold) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := append([]string(nil), f.entries...)
	return out
}

// startSingleNode 起一个单节点的 dragonboat 组，状态机是 metaMachine。
//
// 单节点仍然走真的共识路径（与 ARCH-057 的"单机也走一副本组"同一个
// 理由）：提案要进日志、要提交、要经状态机，只是多数派恰好是一个人。
// addr 要跨重启保持不变：dragonboat 把 RaftAddress 记进数据目录，
// 换了地址再打开会报 "not the owner of the data directory"。
// 这不是用例的怪癖，是部署上的约束——见 dragonmachine.go 顶上的说明。
func startSingleNode(t *testing.T, dir, addr string, cold *fakeCold) *dragonboat.NodeHost {
	t.Helper()
	factory := &dragonTransportFactory{
		// 单节点不拨号；给一个会报错的拨号器，万一它真拨了就能看出来。
		dial: func(string) (net.Conn, error) {
			return nil, errors.New("单节点不该拨号")
		},
	}
	nhc := dbconfig.NodeHostConfig{
		NodeHostDir: dir, RTTMillisecond: 50, RaftAddress: addr,
	}
	nhc.Expert.TransportFactory = factory
	nh, err := dragonboat.NewNodeHost(nhc)
	if err != nil {
		t.Fatalf("NewNodeHost 失败: %v", err)
	}
	machine := &metaMachine{
		apply: func(index uint64, data []byte) (uint64, error) {
			return 0, cold.apply(index, data)
		},
		appliedIndex: cold.index,
		snapshotTo:   cold.snapshot,
		restoreFrom:  cold.restore,
	}
	cfg := dbconfig.Config{
		ReplicaID: 1, ShardID: 1,
		ElectionRTT: 10, HeartbeatRTT: 1, CheckQuorum: true,
	}
	if err := nh.StartOnDiskReplica(map[uint64]dragonboat.Target{1: addr}, false,
		func(uint64, uint64) sm.IOnDiskStateMachine { return machine }, cfg); err != nil {
		nh.Close()
		t.Fatalf("StartOnDiskReplica 失败: %v", err)
	}
	return nh
}

func proposeWait(t *testing.T, nh *dragonboat.NodeHost, payload string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var err error
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		_, err = nh.SyncPropose(ctx, nh.GetNoOPSession(1), []byte(payload))
		if err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("提交 %q 失败: %v", payload, err)
}

// TestOnDiskMachineHonoursPersistedIndex 钉住适配器的支点（CLU-109）。
//
// 重启之后 dragonboat 向 Open 要 applied index，并且**只重放它之后的
// 那一段**。两条判据：
//
//   - 重启后不重复应用已经应用过的命令（否则冷层里会出现 REPLAY: 前缀）；
//   - 重启后新提交的命令照样到达，且序号接着来（不丢中间那一段）。
//
// 这条用例在 Open 报 0 的实现上会**红**——那时整条日志被重放一遍，
// 第一条判据立刻失败。那正是 P1 存在的理由。
func TestOnDiskMachineHonoursPersistedIndex(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nh")
	addr := freeLocalAddr(t)
	cold := &fakeCold{}

	nh := startSingleNode(t, dir, addr, cold)
	proposeWait(t, nh, "a")
	proposeWait(t, nh, "b")
	beforeIdx := cold.index()
	before := cold.seen()
	if len(before) != 2 {
		t.Fatalf("重启前应用了 %v，期望两条", before)
	}
	nh.Close()

	// 换一个进程内的 NodeHost，同一个目录、同一份"冷层"。
	nh2 := startSingleNode(t, dir, addr, cold)
	defer nh2.Close()
	proposeWait(t, nh2, "c")

	got := cold.seen()
	for _, e := range got {
		if len(e) > 7 && e[:7] == "REPLAY:" {
			t.Fatalf("重启后重放了已应用的日志：%v；"+
				"Open 报的 applied index 没被采纳（或报了 0）", got)
		}
	}
	want := []string{"a", "b", "c"}
	if len(got) != len(want) {
		t.Fatalf("应用序列 = %v，期望 %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("应用序列 = %v，期望 %v", got, want)
		}
	}
	if cold.index() <= beforeIdx {
		t.Fatalf("重启后 applied index = %d，未超过重启前的 %d",
			cold.index(), beforeIdx)
	}
	if !sort.SliceIsSorted(cold.indexes, func(i, j int) bool {
		return cold.indexes[i] < cold.indexes[j]
	}) {
		t.Fatalf("日志序号不是严格递增的：%v", cold.indexes)
	}
}

func TestReplicaPreparationPrecedesAppliedIndex(t *testing.T) {
	prepared := false
	expected := errors.New("identity persistence failed")
	m := &metaMachine{prepare: func() error { return expected }, appliedIndex: func() uint64 { t.Fatal("初始化失败后仍读取旧进度"); return 99 }}
	if _, err := m.Open(make(chan struct{})); !errors.Is(err, expected) {
		t.Fatal(err)
	}
	m.prepare = func() error { prepared = true; return nil }
	m.appliedIndex = func() uint64 {
		if !prepared {
			t.Fatal("先读取了进度")
		}
		return 7
	}
	if index, err := m.Open(make(chan struct{})); err != nil || index != 7 {
		t.Fatal(index, err)
	}
}

// 自定义传输层的验收：两个**真的** NodeHost 跑在它上面并复制一条提案。
//
// 这条用例的意义不在覆盖率，在于它回答了换库之前唯一那个会推翻整件事的
// 问题：dragonboat 能不能不用它自带的传输。答不了的话，丢掉的是"一个端口
// 一套证书、按首字节分流、CN 认身份"这条写进四份部署文档的产品属性。
//
// 这里用明文 TCP 而不是 TLS：被测的是帧格式与收发接线，而 TLS 与
// CommonName 那一套是 tlsnode.go 里既有且已被 tls_test.go 与
// tests/cluster/run.sh 覆盖的代码，拨号函数原样复用即可（见 raftDialer）。

// kvSM 是用例用的最小状态机：记住最后一次写入的值。
type kvSM struct {
	mu   sync.Mutex
	last []byte
}

func (s *kvSM) Update(e sm.Entry) (sm.Result, error) {
	s.mu.Lock()
	s.last = append([]byte(nil), e.Cmd...)
	s.mu.Unlock()
	return sm.Result{Value: uint64(len(e.Cmd))}, nil
}

func (s *kvSM) Lookup(interface{}) (interface{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.last...), nil
}

func (s *kvSM) SaveSnapshot(w io.Writer, _ sm.ISnapshotFileCollection,
	_ <-chan struct{},
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := w.Write(s.last)
	return err
}

func (s *kvSM) RecoverFromSnapshot(r io.Reader, _ []sm.SnapshotFile,
	_ <-chan struct{},
) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.last = b
	s.mu.Unlock()
	return nil
}

func (s *kvSM) Close() error { return nil }

// dragonNode 是用例里的一个节点：监听、传输层与 NodeHost。
type dragonNode struct {
	addr string
	ln   net.Listener
	nh   *dragonboat.NodeHost
	tr   *dragonTransport
	smp  *kvSM
}

func startDragonNode(t *testing.T, replicaID uint64, members map[uint64]string) *dragonNode {
	t.Helper()
	addr := members[replicaID]
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("监听 %s 失败: %v", addr, err)
	}

	n := &dragonNode{addr: addr, ln: ln, smp: &kvSM{}}

	factory := &dragonTransportFactory{
		// 生产装配给的是 TLSGroup.dialRaftConn（含 CN 校验与分流标记）；
		// 这里只验帧与接线，所以是一次朴素的 TCP 拨号。
		dial: func(target string) (net.Conn, error) {
			return net.DialTimeout("tcp", target, 2*time.Second)
		},
		bound: func(tr *dragonTransport) { n.tr = tr },
	}

	nhc := dbconfig.NodeHostConfig{
		NodeHostDir:    filepath.Join(t.TempDir(), "nh"),
		RTTMillisecond: 50,
		RaftAddress:    addr,
	}
	nhc.Expert.TransportFactory = factory

	nh, err := dragonboat.NewNodeHost(nhc)
	if err != nil {
		t.Fatalf("NewNodeHost 失败: %v", err)
	}
	n.nh = nh

	// 接受入站连接并交给传输层——生产里这一步在 TLSGroup.intake 的
	// markRaft 分支上，这里直接交，因为没有第二种协议要分流。
	go func() {
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			if n.tr != nil {
				n.tr.Incoming(c)
			} else {
				_ = c.Close()
			}
		}
	}()

	cfg := dbconfig.Config{
		ReplicaID: replicaID, ShardID: 1,
		ElectionRTT: 10, HeartbeatRTT: 1, CheckQuorum: true,
		SnapshotEntries: 0,
	}
	if err := nh.StartReplica(members, false,
		func(uint64, uint64) sm.IStateMachine { return n.smp }, cfg); err != nil {
		t.Fatalf("StartReplica 失败: %v", err)
	}
	t.Cleanup(func() {
		nh.Close()
		_ = ln.Close()
	})
	return n
}

func TestDragonboatRunsOverOurTransport(t *testing.T) {
	members := map[uint64]string{
		1: freeLocalAddr(t),
		2: freeLocalAddr(t),
	}
	a := startDragonNode(t, 1, members)
	b := startDragonNode(t, 2, members)

	// 等选出 leader。选举要跑几个 RTT，等不到就是传输层没通。
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var leader *dragonboat.NodeHost
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
		if _, _, ok, err := a.nh.GetLeaderID(1); err == nil && ok {
			leader = a.nh
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if leader == nil {
		t.Fatal("20 秒内没有选出 leader：报文没有经自定义传输送达")
	}

	// 写一条，再从**另一个节点**读回来——这才证明它是复制过去的。
	want := []byte("over-our-transport")
	if _, err := leader.SyncPropose(ctx, leader.GetNoOPSession(1), want); err != nil {
		t.Fatalf("提案失败: %v", err)
	}

	var got []byte
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		v, err := b.nh.SyncRead(ctx, 1, nil)
		if err == nil {
			if bs, ok := v.([]byte); ok && len(bs) > 0 {
				got = bs
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if string(got) != string(want) {
		t.Fatalf("在另一个节点上读到 %q，期望 %q", got, want)
	}
}

// freeLocalAddr 取一个空闲的本地地址。
//
// 与 raftgroup_test.go 的 freeAddr 同一个理由：成员名单里必须是别人能
// 拨过来的那个地址，不能用 :0 让内核挑。
func freeLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// 注：原先这里还有一条 TestDragonboatOverTheTLSMux，手工在 TLSGroup 上
// 架一个 NodeHost 来验"dragonboat 能跑在首字节分流之后"。换库完成之后
// 它被取代了——`startTLSGroup` 建的就是 dragonboat 组，于是 tls_test.go
// 里每一条用例都在验这件事，再留一条手工搭的反而会和真装配抢端口。

// TestTicksForKeepsTimeoutsConstant 钉住 CLU-132：RTT 变了之后，心跳与
// 选举的**时长**不变。
//
// 这条用例拦的是一个很容易犯的改动：把 RTT 调小而刻度数留在 10 与 1。
// 那样选举超时会从 1 秒缩到几十毫秒，后果不是「更快」，而是节点一忙
// 就开始换 leader——而换届要重放未提交的日志，于是越忙越慢。症状在
// 日志里是「频繁的 leader 变更」，不会有人把它联系到一个 tick 参数上。
func TestTicksForKeepsTimeoutsConstant(t *testing.T) {
	for _, rtt := range []time.Duration{
		time.Millisecond, 5 * time.Millisecond, 20 * time.Millisecond,
		defaultRTT, 250 * time.Millisecond, time.Second,
	} {
		ht, et := raftTicks(rtt)
		// RTT 能整除目标时长时，时长必须一个毫秒都不差。整除不了时
		// （RTT 比目标时长还大）一个 tick 就是能表达的最细粒度，那时
		// 只要求不短于目标时长——短了才是危险的那一侧。
		if hb := time.Duration(ht) * rtt; rtt <= defaultHeartbeatInterval &&
			hb != defaultHeartbeatInterval {
			t.Errorf("RTT=%s 时心跳间隔 = %s，应为 %s", rtt, hb, defaultHeartbeatInterval)
		} else if hb < defaultHeartbeatInterval && rtt > defaultHeartbeatInterval {
			t.Errorf("RTT=%s 时心跳间隔 = %s，短于 %s", rtt, hb, defaultHeartbeatInterval)
		}
		if el := time.Duration(et) * rtt; el < defaultElectionTimeout {
			t.Errorf("RTT=%s 时选举超时 = %s，短于 %s", rtt, el, defaultElectionTimeout)
		}
		if rtt <= defaultHeartbeatInterval {
			if el := time.Duration(et) * rtt; el != defaultElectionTimeout {
				t.Errorf("RTT=%s 时选举超时 = %s，应为 %s", rtt, el, defaultElectionTimeout)
			}
		}
		// 选举超时至少是心跳的 10 倍，否则一次心跳晚到就触发选举。
		if et < ht*electionHeartbeatRatio {
			t.Errorf("RTT=%s 时选举刻度 %d 不足心跳刻度 %d 的 %d 倍",
				rtt, et, ht, electionHeartbeatRatio)
		}
	}
	// 默认 RTT 下必须恰好是历史上那两个值：既有部署的行为一个字节都不能变。
	if ht, et := raftTicks(defaultRTT); ht != 1 || et != 10 {
		t.Errorf("默认 RTT 下心跳/选举刻度 = %d/%d，应为 1/10", ht, et)
	}
	// RTT 大于目标时长时不得退化成 0 个刻度（0 在库那边表示"取默认"）。
	if n := ticksFor(50*time.Millisecond, time.Second); n != 1 {
		t.Errorf("RTT 大于目标时长时刻度 = %d，应为 1", n)
	}
}

// TestShardElectionTimeoutSurvivesSmallRTT 钉住 CLU-321：会话与影子分片的选举
// 超时同样不随 RTT 变。
//
// 上面那条只验折算函数，而分片曾经根本没有调用它，刻度写死为 10：RTT 取 5 毫秒
// 时分片 50 毫秒没收到心跳就换 leader。这里量真实分片：单副本要等满一个选举超时
// 才会竞选自己，所以「多久才有 leader」的下界就是选举超时。下界不怕机器慢，
// 负载只会让它更晚。
func TestShardElectionTimeoutSurvivesSmallRTT(t *testing.T) {
	const rtt = 5 * time.Millisecond
	addr := freeLocalAddr(t)
	cold := &fakeCold{}
	g, err := newDragonGroup(DragonOptions{
		ID: "a", Dir: t.TempDir(), Replicas: map[NodeID]uint64{"a": 1}, Peers: map[NodeID]string{"a": addr},
		Apply: cold.apply, AppliedIndex: cold.index, SnapshotTo: cold.snapshot, RestoreFrom: cold.restore,
		Transport: &dragonTransportFactory{dial: func(string) (net.Conn, error) { return nil, errors.New("单节点不应拨号") }},
		Bootstrap: true, RTT: rtt, ApplyTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()

	const shard = shardSessionBase
	fsm := newShardFSM()
	opt := ShardOptions{Apply: fsm.apply, AppliedIndex: fsm.appliedIndex}
	began := time.Now()
	if err := g.nh.StartOnDiskReplica(map[uint64]dragonboat.Target{1: addr}, false,
		func(uint64, uint64) sm.IOnDiskStateMachine { return newShardMachine(opt, shard, 1, false) },
		shardReplicaConfig(g.nh, shard, 1, false)); err != nil {
		t.Fatal(err)
	}
	for {
		if leader, _, ok, err := g.nh.GetLeaderID(shard); err == nil && ok && leader == 1 {
			break
		}
		if time.Since(began) > 15*time.Second {
			t.Fatal("分片没有选出 leader")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// 留一成余量给启动时已经走过的刻度。
	if took := time.Since(began); took < defaultElectionTimeout*9/10 {
		t.Fatalf("RTT=%s 时分片 %s 就竞选了，选举超时应为 %s", rtt, took, defaultElectionTimeout)
	}
}

// 慢状态机模拟新副本回放：同一NodeHost上的另一分片仍须能提交，不能
// 仅靠Raft日志独立就假定状态机应用也是独立的。
func TestShardApplyIsolation(t *testing.T) {
	groups, addrs := newTLSCluster(t, []NodeID{"a"})
	g := groups["a"]
	waitLeader(t, []*TLSGroup{g}, 10*time.Second)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	start := func(base uint64, slow bool) *ShardGroup {
		fsm := newShardFSM()
		sg, err := g.StartShardGroup(ShardOptions{
			Base: base, Count: 1, LayoutName: fmt.Sprintf("isolation-%d.json", base),
			Replicas: replicasOf(addrs), Peers: addrs, Bootstrap: true,
			Apply: func(shard, index uint64, data []byte) (uint64, error) {
				if slow {
					close(entered)
					<-release
				}
				return fsm.apply(shard, index, data)
			}, AppliedIndex: fsm.appliedIndex,
			SnapshotTo:   func(uint64, io.Writer) error { return nil },
			RestoreFrom:  func(uint64, io.Reader) error { return nil },
			ApplyTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sg.Close() })
		deadline := time.Now().Add(10 * time.Second)
		for !sg.Ready() && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if !sg.Ready() {
			t.Fatal("分片未就绪", base)
		}
		return sg
	}
	shadow, session := start(2, true), start(18, false)
	slowDone := make(chan error, 1)
	go func() { _, err := shadow.ProposeShard(2, []byte("replay")); slowDone <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("未进入受阻状态机")
	}
	fastDone := make(chan error, 1)
	go func() { _, err := session.ProposeShard(18, []byte("checkpoint")); fastDone <- err }()
	select {
	case err := <-fastDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("影子分片应用阻塞了独立会话分片")
	}
	unblock()
	if err := <-slowDone; err != nil {
		t.Fatal(err)
	}
}

func TestApplyIsolationCoversSupportedShardRange(t *testing.T) {
	got, original := isolatedApplyEngineConfig(), dbconfig.GetDefaultEngineConfig()
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
	seen := make(map[uint64]uint64)
	for shard := uint64(1); shard < shardSessionBase+64; shard++ {
		slot := shard % got.ApplyShards
		if previous, exists := seen[slot]; exists {
			t.Fatalf("分片%d与%d共享应用线程", previous, shard)
		}
		seen[slot] = shard
	}
	got.ApplyShards = original.ApplyShards
	if got != original {
		t.Fatal("隔离应用线程修改了其他执行/日志分区参数")
	}
}

func TestApplyIsolationReopensDefaultEngineData(t *testing.T) {
	dir, addr, cold := t.TempDir(), freeLocalAddr(t), &fakeCold{}
	old := startSingleNode(t, dir, addr, cold)
	oldClosed := false
	defer func() {
		if !oldClosed {
			old.Close()
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		leader, _, ready, err := old.GetLeaderID(metaShardID)
		if err == nil && ready && leader == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := old.SyncPropose(ctx, old.GetNoOPSession(metaShardID), []byte("before")); err != nil {
		t.Fatal(err)
	}
	before := cold.index()
	old.Close()
	oldClosed = true
	g, err := newDragonGroup(DragonOptions{
		ID: "a", Dir: dir, Replicas: map[NodeID]uint64{"a": 1}, Peers: map[NodeID]string{"a": addr},
		Apply: cold.apply, AppliedIndex: cold.index, SnapshotTo: cold.snapshot, RestoreFrom: cold.restore,
		Transport: &dragonTransportFactory{dial: func(string) (net.Conn, error) { return nil, errors.New("单节点不应拨号") }},
		Bootstrap: true, RTT: 50 * time.Millisecond, ApplyTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	deadline = time.Now().Add(10 * time.Second)
	for !g.IsLeader() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !g.IsLeader() {
		t.Fatal("升级后未当选")
	}
	if err := g.Propose([]byte("after")); err != nil {
		t.Fatal(err)
	}
	if got := cold.seen(); !reflect.DeepEqual(got, []string{"before", "after"}) {
		t.Fatal(got)
	}
	if cold.index() <= before {
		t.Fatal("原盘恢复后日志未递增")
	}
}

// filterTransport 在报文交给 Raft 之前过滤入站消息，用来把「应答还没回来」
// 这类时序固定下来，而不是靠机器慢去碰。
type filterTransport struct {
	dragonTransportFactory
	drop func(pb.Message) bool
}

func (f *filterTransport) Create(nhc dbconfig.NodeHostConfig, msgs raftio.MessageHandler, chunks raftio.ChunkHandler) raftio.ITransport {
	return f.dragonTransportFactory.Create(nhc, func(batch pb.MessageBatch) {
		batch.Requests = slices.DeleteFunc(batch.Requests, f.drop)
		msgs(batch)
	}, chunks)
}

// startFilteredGroup 在真实 TCP 上起一个复制组成员，入站消息先过 drop。
func startFilteredGroup(t *testing.T, opt DragonOptions, addr string, cold *fakeCold,
	drop func(pb.Message) bool,
) (*dragonGroup, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	var tr atomic.Pointer[dragonTransport]
	opt.Dir, opt.RTT, opt.ApplyTimeout = filepath.Join(t.TempDir(), "nh"), 50*time.Millisecond, 10*time.Second
	opt.Apply, opt.AppliedIndex, opt.SnapshotTo, opt.RestoreFrom = cold.apply, cold.index, cold.snapshot, cold.restore
	opt.Transport = &filterTransport{
		dragonTransportFactory: dragonTransportFactory{
			dial:  func(target string) (net.Conn, error) { return net.DialTimeout("tcp", target, time.Second) },
			bound: func(d *dragonTransport) { tr.Store(d) },
		},
		drop: drop,
	}
	g, err := newDragonGroup(opt)
	if err != nil {
		_ = ln.Close()
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			if d := tr.Load(); d != nil {
				d.Incoming(c)
			} else {
				_ = c.Close()
			}
		}
	}()
	stop := sync.OnceFunc(func() { _ = g.Close(); _ = ln.Close() })
	t.Cleanup(stop)
	return g, stop
}

// 只收不到、仍发得出去的节点不得靠反复竞选干扰健康的多数派（CLU-333、TST-415）。
// 判据取它自己的任期：选不出 leader 只是偶发的后果，任期一直涨才是必然的原因。
func TestOneWayPartitionDoesNotDisruptMajority(t *testing.T) {
	peers := map[NodeID]string{"a": freeLocalAddr(t), "b": freeLocalAddr(t), "c": freeLocalAddr(t)}
	var deaf atomic.Bool
	groups := map[NodeID]*dragonGroup{}
	for id, addr := range peers {
		groups[id], _ = startFilteredGroup(t, DragonOptions{
			ID: id, Replicas: map[NodeID]uint64{"a": 1, "b": 2, "c": 3}, Peers: peers, Bootstrap: true,
		}, addr, &fakeCold{}, func(pb.Message) bool { return id == "a" && deaf.Load() })
	}
	a, b, c := groups["a"], groups["b"], groups["c"]
	wait := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); !ok(); time.Sleep(50 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s：15 秒内没有发生", what)
			}
		}
	}
	wait("a 成为 leader", func() bool {
		for _, g := range []*dragonGroup{b, c} {
			if g.IsLeader() {
				_ = g.nh.RequestLeaderTransfer(metaShardID, 1)
			}
		}
		return a.IsLeader()
	})
	term := func() uint64 {
		t.Helper()
		_, v, _, err := a.nh.GetLeaderID(metaShardID)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	if !shardReplicaConfig(a.nh, shardSessionBase, 1, false).PreVote {
		t.Error("数据分片没有打开预投票")
	}
	before := term()
	deaf.Store(true)
	wait("a 发现失去多数派", func() bool { return !a.IsLeader() })
	wait("b、c 选出新 leader", func() bool { return b.IsLeader() || c.IsLeader() })
	time.Sleep(4 * time.Second) // 选举超时 1 至 2 秒，足够它竞选两次
	if after := term(); after != before {
		t.Fatalf("隔离期间任期从 %d 涨到 %d：它在反复竞选", before, after)
	}
	deaf.Store(false)
	wait("恢复后 a 追平", func() bool { return a.Barrier(time.Second) == nil })
}

// 副本从 2 缩到 1 时恰有一笔线性一致读没有确认，之后加入的非投票成员也必须
// 追得上（CLU-330）。那笔读会永远留在 leader 的队列里，而库在队列非空时不给
// 非投票成员发心跳；首条日志又因新成员尚未启动而丢失，于是再没有任何消息。
func TestNonVotingCatchesUpAfterShrinkWithPendingRead(t *testing.T) {
	peers := map[NodeID]string{"a": freeLocalAddr(t), "b": freeLocalAddr(t), "c": freeLocalAddr(t)}
	replicas := map[NodeID]uint64{"a": 1, "b": 2, "c": 3}
	stop := map[NodeID]func(){}
	var dropConfirm atomic.Bool
	start := func(id NodeID, cold *fakeCold) *dragonGroup {
		t.Helper()
		initial := map[NodeID]string{"a": peers["a"], "b": peers["b"]}
		numbers := map[NodeID]uint64{"a": 1, "b": 2}
		if id == "c" {
			initial, numbers = peers, replicas
		}
		g, stopGroup := startFilteredGroup(t, DragonOptions{
			ID: id, Replicas: numbers, Peers: initial, Bootstrap: id != "c", NonVoting: id == "c",
		}, peers[id], cold, func(m pb.Message) bool { return m.Type == pb.HeartbeatResp && dropConfirm.Load() })
		stop[id] = stopGroup
		return g
	}
	wait := func(what string, limit time.Duration, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(limit); !ok(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s：%s 内没有发生", what, limit)
			}
		}
	}
	coldA, coldC := &fakeCold{}, &fakeCold{}
	a, b := start("a", coldA), start("b", &fakeCold{})
	wait("选出 leader", 15*time.Second, func() bool { return a.IsLeader() || b.IsLeader() })
	if b.IsLeader() {
		// 让 a 当 leader，后面的步骤只写一种。
		if err := b.nh.RequestLeaderTransfer(metaShardID, 1); err != nil {
			t.Fatal(err)
		}
	}
	wait("a 成为 leader", 15*time.Second, a.IsLeader)
	if err := a.Propose([]byte("before")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	ms, err := syncMembership(ctx, a.nh, metaShardID)
	if err != nil {
		t.Fatal(err)
	}

	// 心跳应答被扣下，读因此悬着；复制应答照常，所以删除仍能提交。
	dropConfirm.Store(true)
	read, err := a.nh.ReadIndex(metaShardID, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Release()
	time.Sleep(200 * time.Millisecond)
	select {
	case <-read.ResultC():
		t.Fatal("前提不成立：读已经得到确认")
	default:
	}
	if err := a.nh.SyncRequestDeleteReplica(ctx, metaShardID, 2, ms.ConfigChangeID); err != nil {
		t.Fatal(err)
	}
	dropConfirm.Store(false)
	stop["b"]()

	// 先加入、后启动：首条复制消息必然丢失。
	if err := a.AddNonVotingMember("c", peers["c"], 3); err != nil {
		t.Fatal(err)
	}
	if err := a.Propose([]byte("lost")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	start("c", coldC)
	wait("新成员追上", 30*time.Second, func() bool { return slices.Contains(coldC.seen(), "lost") })
	wait("leader 恢复可写", 10*time.Second, func() bool { return a.Propose([]byte("after")) == nil })
	wait("后续写入到达新成员", 10*time.Second, func() bool { return slices.Contains(coldC.seen(), "after") })
	if got := coldA.seen(); !slices.Contains(got, "before") || !slices.Contains(got, "lost") {
		t.Fatalf("leader 丢了已提交的写入: %v", got)
	}
}

// 只有「对端可达却没有心跳」才算停住。对端宕机时心跳同样写不出来，那时重启
// leader 只会平白停写。
func TestLearnerStallIgnoresUnreachablePeer(t *testing.T) {
	const shard, learner, addr = uint64(16), uint64(3), "peer"
	up := false
	transport := newDragonTransport(func(string) (net.Conn, error) {
		if !up {
			return nil, errors.New("拨不通")
		}
		local, remote := net.Pipe()
		go func() { _, _ = io.Copy(io.Discard, remote) }()
		return local, nil
	}, nil, nil)
	conn := &dragonConn{target: addr, trace: &transport.trace}
	beat := func() {
		conn.trace.wrote(addr, pb.MessageBatch{Requests: []pb.Message{{Type: pb.Heartbeat, ShardID: shard, To: learner}}})
	}
	w := &learnerWatch{learners: map[uint64]string{learner: addr}}
	stalled := func(rounds int) bool {
		got := false
		for range rounds {
			got = w.stalled(transport, shard, transport.trace.take())
		}
		return got
	}

	if _, err := transport.open(addr, streamMessages); err == nil {
		t.Fatal("前提不成立：拨号应当失败")
	}
	if stalled(learnerStallTicks * 3) {
		t.Fatal("对端不可达被当成心跳停住")
	}
	// 恢复可达的那一周期只清掉旧判断，之后才开始计数。
	up = true
	if stalled(learnerStallTicks) {
		t.Fatal("对端刚恢复就判定停住")
	}
	beat()
	if stalled(1) || stalled(learnerStallTicks-1) {
		t.Fatal("收到心跳后没有重新计数")
	}
	if !stalled(1) {
		t.Fatal("可达而持续没有心跳，应判定停住")
	}
	if (&learnerWatch{}).stalled(transport, shard, nil) {
		t.Fatal("没有非投票成员时不应判定停住")
	}
}
