package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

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
