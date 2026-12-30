package cluster

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

func TestMetadataInitialRoleGuard(t *testing.T) {
	for _, nonVoting := range []bool{false, true} {
		dir := t.TempDir()
		if err := ensureMetadataRole(dir, nonVoting, false); err != nil {
			t.Fatal(err)
		}
		if err := ensureMetadataRole(dir, nonVoting, true); err != nil {
			t.Fatal(err)
		}
		if err := ensureMetadataRole(dir, !nonVoting, true); err == nil {
			t.Fatal("允许重启切换初始角色")
		}
	}
	dir := t.TempDir()
	if err := ensureMetadataRole(dir, true, true); err == nil {
		t.Fatal("允许旧日志静默变成非投票角色")
	}
	if err := ensureMetadataRole(dir, false, true); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "metadata-initial-role-v1"), []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ensureMetadataRole(dir, false, true); err == nil {
		t.Fatal("允许损坏角色记录")
	}
}

func TestMetadataNonVotingCannotBootstrap(t *testing.T) {
	if _, err := newDragonGroup(DragonOptions{Bootstrap: true, NonVoting: true}); err == nil {
		t.Fatal("非投票角色允许创建控制面")
	}
}

// 非投票元数据成员仍须接收完整日志；离线不能改变控制面多数派。
func TestMetadataNonVotingMemberRealRaft(t *testing.T) {
	ca, key, pem := mintCA(t)
	aAddr, bAddr := freeAddr(t), freeAddr(t)
	aCold, bCold := &fakeCold{}, &fakeCold{}
	a, err := ListenTLS(TLSOptions{ID: "a", Addr: aAddr, Peers: map[NodeID]string{"a": aAddr}, Replicas: map[NodeID]uint64{"a": 1},
		TLS: mintNode(t, ca, key, pem, "a", 20), Dir: t.TempDir(), Bootstrap: true,
		Apply: aCold.apply, AppliedIndex: aCold.index, SnapshotTo: aCold.snapshot, RestoreFrom: aCold.restore})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	waitLeader(t, []*TLSGroup{a}, 15*time.Second)
	if err := a.Propose([]byte("before-admission")); err != nil {
		t.Fatal(err)
	}
	opt := TLSOptions{ID: "b", Addr: bAddr, Peers: map[NodeID]string{"b": bAddr, "a": aAddr}, Replicas: map[NodeID]uint64{"a": 1, "b": 2},
		TLS: mintNode(t, ca, key, pem, "b", 21), Dir: t.TempDir(), NonVoting: true,
		Apply: bCold.apply, AppliedIndex: bCold.index, SnapshotTo: bCold.snapshot, RestoreFrom: bCold.restore}
	b, err := ListenTLS(opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if err := a.AddNonVotingMember("b", bAddr, 2); err != nil {
		t.Fatal(err)
	}
	barrier := func() {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			err := b.Barrier(time.Second)
			if err == nil {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal(err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	barrier()
	readCtx, readCancel := context.WithTimeout(context.Background(), 5*time.Second)
	actual, readErr := a.ReadMembers(readCtx)
	readCancel()
	if readErr != nil || len(actual) != 2 {
		t.Fatalf("权威成员读取遗漏动态节点: %+v %v", actual, readErr)
	}
	canceled, cancelRead := context.WithCancel(context.Background())
	cancelRead()
	if got, err := a.ReadMembers(canceled); err == nil || len(got) != 0 {
		t.Fatalf("权威读取失败却回退初始成员: %+v %v", got, err)
	}
	if b.IsLeader() {
		t.Fatal("非投票成员成为了元数据 leader")
	}
	members := a.Members()
	if len(members) != 2 {
		t.Fatalf("非投票成员未出现在获准集合: %+v", members)
	}
	voters, observers := 0, 0
	for _, member := range members {
		if member.NonVoting {
			observers++
		} else {
			voters++
		}
	}
	if voters != 1 || observers != 1 {
		t.Fatalf("角色错误: %+v", members)
	}
	if err := a.RemoveMember("a"); !errors.Is(err, ErrLastMember) {
		t.Fatalf("非投票成员被当作存活多数派: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	membership, err := a.g().(*dragonGroup).nh.SyncGetShardMembership(ctx, metaShardID)
	if err != nil || len(membership.Nodes) != 1 || len(membership.NonVotings) != 1 {
		t.Fatalf("实际多数派变化: %+v %v", membership, err)
	}
	if got := bCold.seen(); len(got) != 1 || got[0] != "before-admission" {
		t.Fatal(got)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Propose([]byte("observer-offline")); err != nil {
		t.Fatalf("非投票成员离线阻塞元数据写: %v", err)
	}
	b, err = ListenTLS(opt)
	if err != nil {
		t.Fatal(err)
	}
	barrier()
	if got := bCold.seen(); len(got) != 2 || got[1] != "observer-offline" {
		t.Fatalf("重启未恢复完整日志: %v", got)
	}
	// 权威策略读取期间发生另一项成员变更，旧版本接纳不得随后生效。
	err = a.AddMemberAuthorized("c", freeAddr(t), 3, true, func() (uint64, error) {
		return 0, a.RemoveMember("b")
	})
	if err == nil {
		t.Fatal("接纳策略读取期间的成员变更未使旧请求失效")
	}
	if err := a.Propose([]byte("after-removal")); err != nil {
		t.Fatal(err)
	}
	if members := a.Members(); len(members) != 1 || members[0].ID != "a" || members[0].NonVoting {
		t.Fatal(members)
	}
}

func TestMetadataVoterLimitConcurrentAdmission(t *testing.T) {
	ca, key, pem := mintCA(t)
	addrs := map[NodeID]string{"a": freeAddr(t), "b": freeAddr(t), "c": freeAddr(t)}
	groups := make(map[NodeID]*TLSGroup)
	for i, id := range []NodeID{"a", "b", "c"} {
		cold := &fakeCold{}
		peers, replicas := map[NodeID]string{id: addrs[id]}, map[NodeID]uint64{id: uint64(i + 1)}
		g, err := ListenTLS(TLSOptions{ID: id, Addr: addrs[id], Peers: peers, Replicas: replicas, TLS: mintNode(t, ca, key, pem, string(id), int64(20+i)), Dir: t.TempDir(), Bootstrap: id == "a",
			Apply: cold.apply, AppliedIndex: cold.index, SnapshotTo: cold.snapshot, RestoreFrom: cold.restore})
		if err != nil {
			t.Fatal(err)
		}
		groups[id] = g
		t.Cleanup(func() { _ = g.Close() })
	}
	a := groups["a"]
	waitLeader(t, []*TLSGroup{a}, 15*time.Second)
	var wg sync.WaitGroup
	results := make(chan error, 2)
	start := make(chan struct{})
	for i, id := range []NodeID{"b", "c"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results <- a.AddVotingMemberWithinLimit(id, addrs[id], uint64(i+2), 2)
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("并发争抢一个投票名额成功数=%d", successes)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ms, err := a.g().(*dragonGroup).nh.SyncGetShardMembership(ctx, metaShardID)
	if err != nil || len(ms.Nodes) != 2 {
		t.Fatalf("投票上限失效: %+v %v", ms, err)
	}
	if err := a.Propose([]byte("bounded-quorum")); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataPreparationWaitsForTargetApply(t *testing.T) {
	ca, key, pem := mintCA(t)
	aa, ba := freeAddr(t), freeAddr(t)
	ac, bc := &fakeCold{}, &fakeCold{}
	a, err := ListenTLS(TLSOptions{ID: "a", Addr: aa, Peers: map[NodeID]string{"a": aa}, Replicas: map[NodeID]uint64{"a": 1}, TLS: mintNode(t, ca, key, pem, "a", 20), Dir: t.TempDir(), Bootstrap: true, Apply: ac.apply, AppliedIndex: ac.index, SnapshotTo: ac.snapshot, RestoreFrom: ac.restore})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	waitLeader(t, []*TLSGroup{a}, 15*time.Second)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	b, err := ListenTLS(TLSOptions{ID: "b", Addr: ba, Peers: map[NodeID]string{"a": aa, "b": ba}, Replicas: map[NodeID]uint64{"a": 1, "b": 2}, TLS: mintNode(t, ca, key, pem, "b", 21), Dir: t.TempDir(), NonVoting: true, Apply: func(index uint64, data []byte) error {
		if string(data) == "blocked-target" {
			close(entered)
			<-release
		}
		return bc.apply(index, data)
	}, AppliedIndex: bc.index, SnapshotTo: bc.snapshot, RestoreFrom: bc.restore})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if err := a.AddNonVotingMember("b", ba, 2); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	members, err := a.ReadMembers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var candidate Member
	for _, m := range members {
		if m.ID == "b" {
			candidate = m
		}
	}
	// learner刚接纳时可能尚无leader。准备是只读探测，启动阶段在原
	// 截止时间内重试；单次预算有界，不能让失联候选占满整轮筛选期限。
	for {
		probe, stop := context.WithTimeout(ctx, time.Second)
		err := a.prepareMetadataPromotion(probe, candidate)
		stop()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("候选启动后未能准备", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := a.Propose([]byte("blocked-target")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("目标未进入受阻应用")
	}
	if err := a.Barrier(time.Second); err != nil {
		t.Fatal("协调者应保持可读", err)
	}
	short, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	err = a.prepareMetadataPromotion(short, candidate)
	stop()
	if err == nil {
		t.Fatal("目标尚未应用日志就被判定追平")
	}
	unblock()
	if err := a.prepareMetadataPromotion(ctx, candidate); err != nil {
		t.Fatal("目标释放后不能追平", err)
	}
	for _, mutate := range []func(*Member){
		func(m *Member) { m.ID = "wrong" }, func(m *Member) { m.Addr = aa }, func(m *Member) { m.replicaID = 1 }, func(m *Member) { m.membershipVersion++ }, func(m *Member) { m.NonVoting = false },
	} {
		invalid := candidate
		mutate(&invalid)
		if err := a.prepareMetadataPromotion(ctx, invalid); err == nil {
			t.Fatal("无效目标凭据获得准备结果")
		}
	}
	if err := a.g().(*dragonGroup).promoteKnownMember(ctx, candidate, 2, func() error { return a.prepareMetadataPromotion(ctx, candidate) }); err != nil {
		t.Fatal(err)
	}
	if err := a.prepareMetadataPromotion(ctx, candidate); err == nil {
		t.Fatal("已晋升角色仍接受旧准备请求")
	}
}

func TestMetadataPreparationRejectsMalformedRequests(t *testing.T) {
	g := &TLSGroup{}
	for _, raw := range []string{"", "null", "{} {}", "{\"unexpected\":1}", "[]"} {
		if err := g.dispatchMetadataPreparation(context.Background(), []byte(raw)); err == nil {
			t.Fatal("接受畸形准备请求", raw)
		}
	}
}

// 对端接受TCP但不完成TLS握手，准备探测不能退回更长的组级拨号预算。
func TestMetadataPreparationDeadlineIncludesHandshake(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := ln.Accept()
		if err == nil {
			accepted <- conn
		}
		close(accepted)
	}()
	defer func() {
		_ = ln.Close()
		if conn := <-accepted; conn != nil {
			_ = conn.Close()
		}
	}()
	g := &TLSGroup{id: "a", tlsCfg: &tls.Config{}, dialTO: 3 * time.Second, reqTO: 5 * time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = g.prepareMetadataPromotion(ctx, Member{ID: "b", Addr: ln.Addr().String(), NonVoting: true, replicaID: 2, membershipVersion: 3})
	if err == nil {
		t.Fatal("无TLS应答的候选被接受")
	}
	if time.Since(start) > time.Second {
		t.Fatal("候选握手忽略准备期限", err)
	}
}

func TestMetadataReplicaCeilingIncludesRetiredIDs(t *testing.T) {
	ms := &dragonboat.Membership{Nodes: map[uint64]string{1: "a"}, NonVotings: map[uint64]string{2: "b"}, Witnesses: map[uint64]string{9: "w"}, Removed: map[uint64]struct{}{17: {}}}
	if got := metadataReplicaCeiling(ms); got != 17 {
		t.Fatal(got)
	}
	ms.Removed[^uint64(0)] = struct{}{}
	if got := metadataReplicaCeiling(ms); got != ^uint64(0) {
		t.Fatal("最高身份溢出", got)
	}
}

func TestMetadataPromotionRequiresFreshCredentialAndAuthorization(t *testing.T) {
	ca, key, pem := mintCA(t)
	aa, ba := freeAddr(t), freeAddr(t)
	ac, bc := &fakeCold{}, &fakeCold{}
	a, err := ListenTLS(TLSOptions{ID: "a", Addr: aa, Peers: map[NodeID]string{"a": aa}, Replicas: map[NodeID]uint64{"a": 1},
		TLS: mintNode(t, ca, key, pem, "a", 20), Dir: t.TempDir(), Bootstrap: true,
		Apply: ac.apply, AppliedIndex: ac.index, SnapshotTo: ac.snapshot, RestoreFrom: ac.restore})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	waitLeader(t, []*TLSGroup{a}, 15*time.Second)
	b, err := ListenTLS(TLSOptions{ID: "b", Addr: ba, Peers: map[NodeID]string{"a": aa, "b": ba}, Replicas: map[NodeID]uint64{"a": 1, "b": 2},
		TLS: mintNode(t, ca, key, pem, "b", 21), Dir: t.TempDir(), NonVoting: true,
		Apply: bc.apply, AppliedIndex: bc.index, SnapshotTo: bc.snapshot, RestoreFrom: bc.restore})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if err := a.AddNonVotingMember("b", ba, 2); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		err := b.Barrier(time.Second)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	group := a.g().(*dragonGroup)
	read := func() Member {
		t.Helper()
		members, err := a.ReadMembers(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range members {
			if m.ID == "b" {
				return m
			}
		}
		t.Fatal("候选身份丢失")
		return Member{}
	}
	m := read()
	snapshot, err := a.ReadMetadataMembership(ctx)
	if err != nil || snapshot.Configuration != m.MetadataConfiguration() || snapshot.ReplicaCeiling != 2 || len(snapshot.Members) != 2 {
		t.Fatalf("权威快照与凭据不一致: %+v %v", snapshot, err)
	}
	authorized := func() error { return nil }
	for _, mutate := range []func(*Member){
		func(m *Member) { m.ID = "wrong" }, func(m *Member) { m.Addr = aa }, func(m *Member) { m.NonVoting = false },
		func(m *Member) { m.replicaID = 0 }, func(m *Member) { m.membershipVersion = 0 },
	} {
		invalid := m
		mutate(&invalid)
		if err := group.promoteKnownMember(ctx, invalid, 2, authorized); err == nil {
			t.Fatal("无效晋升凭据被接受")
		}
	}
	for _, limit := range []uint64{0, 1} {
		if err := group.promoteKnownMember(ctx, m, limit, authorized); err == nil {
			t.Fatal("无界或无空缺仍晋升")
		}
	}
	if err := group.promoteKnownMember(ctx, m, 2, nil); err == nil {
		t.Fatal("没有授权仍晋升")
	}
	denied := errors.New("intent no longer authorized")
	if err := group.promoteKnownMember(ctx, m, 2, func() error { return denied }); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	for _, id := range []uint64{0, 1, 2} {
		if err := group.invalidateMetadataPromotion(ctx, id, m.membershipVersion, authorized); err == nil {
			t.Fatal("取消使用真实成员或零身份", id)
		}
	}
	if err := group.invalidateMetadataPromotion(ctx, 999, m.membershipVersion, func() error { return denied }); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	if !read().NonVoting {
		t.Fatal("被拒绝的操作改变了投票角色")
	}
	// 授权读之后配置变化，最终成员命令仍必须被同一个C拒绝。
	if err := group.promoteKnownMember(ctx, m, 2, func() error {
		return group.invalidateMetadataPromotion(ctx, 999, m.membershipVersion, authorized)
	}); !errors.Is(err, dragonboat.ErrRejected) {
		t.Fatalf("并发配置变化未阻止晋升: %v", err)
	}
	if !read().NonVoting {
		t.Fatal("旧C晋升生效")
	}
	snapshot, err = a.ReadMetadataMembership(ctx)
	if err != nil || snapshot.ReplicaCeiling != 999 || snapshot.Configuration <= m.MetadataConfiguration() {
		t.Fatalf("快照遗漏取消墓碑或配置推进: %+v %v", snapshot, err)
	}
	if err := a.PromoteMetadataMember(ctx, read(), 2, authorized); err != nil {
		t.Fatal(err)
	}
	if read().NonVoting {
		t.Fatal("新凭据晋升未生效")
	}
}

// 此用例只验证有序配置变更的取消原语，不宣称上层策略与ID分配已接通。
func TestMetadataPromotionCancellationConfigBarrier(t *testing.T) {
	for _, cancelFirst := range []bool{true, false} {
		name := "promotion-wins"
		if cancelFirst {
			name = "cancellation-wins"
		}
		t.Run(name, func(t *testing.T) {
			ca, key, pem := mintCA(t)
			aa, ba := freeAddr(t), freeAddr(t)
			ac, bc := &fakeCold{}, &fakeCold{}
			aOptions := TLSOptions{ID: "a", Addr: aa, Peers: map[NodeID]string{"a": aa}, Replicas: map[NodeID]uint64{"a": 1},
				TLS: mintNode(t, ca, key, pem, "a", 20), Dir: t.TempDir(), Bootstrap: true,
				Apply: ac.apply, AppliedIndex: ac.index, SnapshotTo: ac.snapshot, RestoreFrom: ac.restore}
			a, err := ListenTLS(aOptions)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = a.Close() })
			waitLeader(t, []*TLSGroup{a}, 15*time.Second)
			bOptions := TLSOptions{ID: "b", Addr: ba, Peers: map[NodeID]string{"a": aa, "b": ba}, Replicas: map[NodeID]uint64{"a": 1, "b": 2},
				TLS: mintNode(t, ca, key, pem, "b", 21), Dir: t.TempDir(), NonVoting: true,
				Apply: bc.apply, AppliedIndex: bc.index, SnapshotTo: bc.snapshot, RestoreFrom: bc.restore}
			b, err := ListenTLS(bOptions)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = b.Close() })
			if err := a.AddNonVotingMember("b", ba, 2); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(15 * time.Second)
			for {
				err := b.Barrier(time.Second)
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal(err)
				}
				time.Sleep(20 * time.Millisecond)
			}
			nh := a.g().(*dragonGroup).nh
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			before, err := nh.SyncGetShardMembership(ctx, metaShardID)
			if err != nil {
				t.Fatal(err)
			}
			version := before.ConfigChangeID
			const marker = uint64(999)
			promote := func() error { return nh.SyncRequestAddReplica(ctx, metaShardID, 2, ba, version) }
			invalidate := func() error { return nh.SyncRequestDeleteReplica(ctx, metaShardID, marker, version) }
			first, second := promote, invalidate
			if cancelFirst {
				first, second = invalidate, promote
			}
			if err := first(); err != nil {
				t.Fatal(err)
			}
			if err := second(); !errors.Is(err, dragonboat.ErrRejected) {
				t.Fatalf("过期配置请求未拒绝: %v", err)
			}
			after, err := nh.SyncGetShardMembership(ctx, metaShardID)
			if err != nil {
				t.Fatal(err)
			}
			if after.ConfigChangeID == version {
				t.Fatal("配置版本未推进")
			}
			// 丢弃协调者与目标的运行状态，仍用最初的NonVoting配置原盘恢复。
			// 恢复后的成员读取是结果依据，不能重新执行旧C请求来猜测成败。
			cancel()
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			reopenedA, err := ListenTLS(aOptions)
			if err != nil {
				t.Fatal(err)
			}
			a = reopenedA
			reopenedB, err := ListenTLS(bOptions)
			if err != nil {
				t.Fatal(err)
			}
			b = reopenedB
			waitLeader(t, []*TLSGroup{a, b}, 15*time.Second)
			nh = a.g().(*dragonGroup).nh
			ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			// 当选leader尚不保证本任期读屏障可用；仅对明确未就绪的
			// 只读请求在原10秒期限内重试，不重发晋升或取消写入。
			var restored *dragonboat.Membership
			err = retryReadBarrier(ctx, func() error {
				var readErr error
				restored, readErr = nh.SyncGetShardMembership(ctx, metaShardID)
				return readErr
			})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(after, restored) {
				t.Fatalf("原盘恢复改变配置结果: before=%+v after=%+v", after, restored)
			}
			if err := second(); !errors.Is(err, dragonboat.ErrRejected) {
				t.Fatalf("原盘恢复后迟到请求未拒绝: %v", err)
			}
			after = restored
			_, removed := after.Removed[marker]
			if cancelFirst {
				if !removed || !reflect.DeepEqual(before.Nodes, after.Nodes) || !reflect.DeepEqual(before.NonVotings, after.NonVotings) {
					t.Fatalf("取消屏障改变真实拓扑: before=%+v after=%+v", before, after)
				}
			} else {
				if removed || after.Nodes[2] != ba || len(after.NonVotings) != 0 {
					t.Fatalf("已晋升结果被取消请求篡改: %+v", after)
				}
			}
		})
	}
}

func TestMetadataVoterGuardRequiresAuthorizationAndNeverDowngrades(t *testing.T) {
	dir := t.TempDir()
	state := testPlacementState(t)
	layout := &ShardLayout{Count: 2, Replicas: map[NodeID]uint64{"a": 1, "b": 9}}
	want := makeSessionLayout(layout.Count, layout.RF, layout.Replicas)
	if err := ensureSessionLayout(dir, want, false); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, sessionLayoutName)
	before, _ := os.ReadFile(path)
	group := &ShardGroup{base: 16, count: 2, transport: &TLSGroup{dir: dir, id: "a"}, replicaOptions: &ShardOptions{Layout: layout, PlacementSource: func(context.Context) (PlacementState, error) { return state, nil }}}
	digest, err := placementDigest(state)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: "prepare-metadata-voters", Generation: state.Generation, Digest: digest})
	invoke := func() error { return group.handleReplicaControl(context.Background(), 16, raw) }
	if err := invoke(); err == nil {
		t.Fatal("缺少授权仍升级守卫")
	}
	denied := errors.New("not authorized")
	group.replicaOptions.PrepareMetadataVotersAuthorize = func(context.Context, PlacementState) error { return denied }
	if err := invoke(); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	unchanged, _ := os.ReadFile(path)
	if string(before) != string(unchanged) {
		t.Fatal("拒绝请求改变守卫")
	}
	group.replicaOptions.PrepareMetadataVotersAuthorize = func(context.Context, PlacementState) error { return nil }
	if err := invoke(); err != nil {
		t.Fatal(err)
	}
	if err := group.prepareLayoutVersion(2); err != nil {
		t.Fatal(err)
	}
	if err := group.prepareLayoutVersion(3); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	var guard sessionLayoutRecord
	if err := json.Unmarshal(data, &guard); err != nil || guard.Version != 4 {
		t.Fatal("守卫未保持v4", guard, err)
	}
	if err := ensureSessionLayout(dir, want, true); err != nil {
		t.Fatal("新版无法原盘读取", err)
	}
	for _, unsupported := range []int{0, 6} {
		if err := group.prepareLayoutVersion(unsupported); err == nil {
			t.Fatal("接受不支持的守卫版本")
		}
	}
	group.lifecycleClosed = true
	if err := invoke(); !errors.Is(err, ErrClosed) {
		t.Fatal("关闭后接受守卫准备", err)
	}
}
