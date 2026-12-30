package cluster

import (
	"context"
	"crypto/tls"
	"net"
	"sync"
	"testing"
	"time"
)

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
