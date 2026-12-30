package cluster

import (
	"context"
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

func TestMetadataMemberIdentityPersistsAndRejectsConflicts(t *testing.T) {
	dir := t.TempDir()
	fresh := func() *dragonGroup {
		return &dragonGroup{identityDir: dir, byID: map[NodeID]uint64{"a": 1}, byReplica: map[uint64]NodeID{1: "a"}}
	}
	original := fresh()
	if err := original.rememberMemberIdentity(4, "offline"); err != nil {
		t.Fatal(err)
	}
	restored := fresh()
	if err := restored.restoreMemberIdentities(); err != nil {
		t.Fatal(err)
	}
	if restored.byReplica[4] != "offline" || restored.byID["offline"] != 4 {
		t.Fatal("identity lost on restart")
	}
	if err := restored.rememberMemberIdentity(4, "replacement"); err == nil {
		t.Fatal("replica identity rebound")
	}
	if err := restored.rememberMemberIdentity(5, "offline"); err == nil {
		t.Fatal("node identity reused")
	}
	for _, raw := range []string{
		`{`, `{"version":2,"members":{"1":"a"}}`, `{"version":1,"members":{"0":"a"}}`,
		`{"version":1,"members":{"1":"a","4":"a"}}`, `{"version":1,"members":{"1":"wrong"}}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, metadataIdentityFile), []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if err := fresh().restoreMemberIdentities(); err == nil {
			t.Fatal("corrupt identity file accepted", raw)
		}
	}
}

func TestMetadataIdentityWriteFailureDoesNotPublishBinding(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(path, []byte("file"), 0600); err != nil {
		t.Fatal(err)
	}
	group := &dragonGroup{identityDir: path}
	if err := group.rememberMemberIdentity(4, "d"); err == nil {
		t.Fatal("write failure ignored")
	}
	if len(group.byID) != 0 || len(group.byReplica) != 0 {
		t.Fatal("failed binding published")
	}
}

func TestReadMembersDiscoversIdentitiesThroughVerifiedTLS(t *testing.T) {
	groups, addrs := newTLSPair(t)
	waitLeader(t, []*TLSGroup{groups["a"], groups["b"]}, 10*time.Second)
	original := groups["a"].g().(*dragonGroup)
	observer := func() *TLSGroup {
		g := &TLSGroup{id: "observer", tlsCfg: groups["a"].tlsCfg.Clone(), dialTO: time.Second}
		// 同一个权威 NodeHost，但没有接纳者内存中的名字映射，也没有启动地址簿。
		g.group.Store(&groupRef{g: &dragonGroup{nh: original.nh, applyTO: 2 * time.Second, byReplica: map[uint64]NodeID{}}})
		return g
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	read := func(g *TLSGroup) ([]Member, error) {
		for {
			members, err := g.ReadMembers(ctx)
			if errors.Is(err, dragonboat.ErrShardNotReady) && ctx.Err() == nil {
				time.Sleep(20 * time.Millisecond)
				continue
			}
			return members, err
		}
	}
	bad := observer()
	bad.tlsCfg.RootCAs = x509.NewCertPool()
	if _, err := read(bad); err == nil || !strings.Contains(err.Error(), "复制 CA") {
		t.Fatal("未实际验证证书拒绝", err)
	}
	for _, addr := range addrs {
		if bad.idOf(addr) != "" {
			t.Fatal("失败握手污染身份缓存")
		}
	}
	good := observer()
	members, err := read(good)
	if err != nil || len(members) != 2 {
		t.Fatal(members, err)
	}
	for _, member := range members {
		if addrs[member.ID] != member.Addr || good.idOf(member.Addr) != member.ID {
			t.Fatal(member)
		}
	}
	stale := observer()
	stale.peers = map[NodeID]string{"retired": addrs["b"]}
	resolved, err := read(stale)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range resolved {
		if addrs[member.ID] != member.Addr || stale.idOf(member.Addr) != member.ID {
			t.Fatal("启动地址簿覆盖新成员的已验证身份", member)
		}
	}
	committed := observer()
	committed.tlsCfg.RootCAs = x509.NewCertPool() // Any attempted TLS discovery fails.
	committed.resolveMemberIdentity = func(_ context.Context, replica uint64) (NodeID, error) {
		if replica == 1 {
			return "a", nil
		}
		return "b", nil
	}
	if members, err := read(committed); err != nil || len(members) != 2 {
		t.Fatal("committed identity still required live peer", members, err)
	}
	committed.g().(*dragonGroup).byReplica[1] = "wrong"
	if _, err := read(committed); err == nil {
		t.Fatal("cached identity overrode committed identity")
	}
	failed := observer()
	unavailable := errors.New("identity authority unavailable")
	failed.resolveMemberIdentity = func(context.Context, uint64) (NodeID, error) { return "", unavailable }
	if _, err := read(failed); !errors.Is(err, unavailable) {
		t.Fatal("failed authority fell back to network", err)
	}
	duplicate := observer()
	duplicate.g().(*dragonGroup).byReplica = map[uint64]NodeID{1: "duplicate", 2: "duplicate"}
	if _, err := read(duplicate); err == nil {
		t.Fatal("权威成员被解析为重复身份")
	}
	canceled, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if _, err := observer().ReadMembers(canceled); err == nil {
		t.Fatal("取消的身份发现继续执行")
	}
}

func TestNewLeaderRemovesMemberAdmittedByLostLeader(t *testing.T) {
	ca, key, pem := mintCA(t)
	addrs := map[NodeID]string{"a": freeAddr(t), "b": freeAddr(t), "c": freeAddr(t)}
	replicas := map[NodeID]uint64{"a": 1, "b": 2, "c": 3}
	groups := map[NodeID]*TLSGroup{}
	for i, id := range []NodeID{"a", "b", "c"} {
		cold := &fakeCold{}
		g, err := ListenTLS(TLSOptions{ID: id, Addr: addrs[id], Peers: addrs, Replicas: replicas,
			TLS: mintNode(t, ca, key, pem, string(id), int64(20+i)), Dir: t.TempDir(), Bootstrap: id == "a",
			Apply: cold.apply, AppliedIndex: cold.index, SnapshotTo: cold.snapshot, RestoreFrom: cold.restore})
		if err != nil {
			t.Fatal(err)
		}
		groups[id] = g
		t.Cleanup(func() { _ = g.Close() })
	}
	original := waitLeader(t, []*TLSGroup{groups["a"], groups["b"], groups["c"]}, 15*time.Second)
	// 接纳者的名字映射不能成为唯一恢复依据。
	admitting := original
	dAddr := freeAddr(t)
	cold := &fakeCold{}
	d, err := ListenTLS(TLSOptions{ID: "d", Addr: dAddr, Peers: map[NodeID]string{"d": dAddr}, Replicas: map[NodeID]uint64{"d": 4},
		TLS: mintNode(t, ca, key, pem, "d", 24), Dir: t.TempDir(), NonVoting: true,
		Apply: cold.apply, AppliedIndex: cold.index, SnapshotTo: cold.snapshot, RestoreFrom: cold.restore})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := admitting.AddNonVotingMember("d", dAddr, 4); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(15 * time.Second)
	for d.Barrier(time.Second) != nil {
		if time.Now().After(until) {
			t.Fatal("新成员未追平")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := admitting.Close(); err != nil {
		t.Fatal(err)
	}
	var survivors []*TLSGroup
	for id, g := range groups {
		if id != original.id {
			survivors = append(survivors, g)
		}
	}
	successor := waitLeader(t, survivors, 15*time.Second)
	dragon := successor.g().(*dragonGroup)
	dragon.mu.RLock()
	cached := dragon.byID["d"]
	dragon.mu.RUnlock()
	if cached != 0 {
		t.Fatal("接管测试意外拥有接纳者映射")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var members []Member
	for {
		members, err = successor.ReadMembers(ctx)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	var captured Member
	for _, m := range members {
		if m.ID == "d" {
			captured = m
		}
	}
	if captured.replicaID != 4 {
		t.Fatal("发现的身份未绑定真实副本号", captured)
	}
	// 真实成员版本改变后，旧删除依据必须拒绝；不得误删别的成员。
	if err := successor.AddNonVotingMember("e", freeAddr(t), 5); err != nil {
		t.Fatal(err)
	}
	if err := dragon.removeKnownMember(ctx, captured); err == nil {
		t.Fatal("旧成员版本仍可删除")
	}
	if err := successor.RemoveMember("d"); err != nil {
		t.Fatal("新 leader 不能完成接纳者遗留退役", err)
	}
	current, err := successor.ReadMembers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	foundE := false
	for _, m := range current {
		if m.ID == "d" {
			t.Fatal("未移除 d")
		}
		foundE = foundE || m.ID == "e"
	}
	if !foundE {
		t.Fatal("误删了新成员")
	}
	if err := successor.Propose([]byte("surviving-quorum")); err != nil {
		t.Fatal(err)
	}
}

func TestFencedLeaderInvalidatesAccessCache(t *testing.T) {
	p, err := newShardPlacement(16, map[NodeID]uint64{"a": 1, "b": 2, "c": 3}, 1, 3)
	if err != nil {
		t.Fatal(err)
	}
	s := &ShardGroup{base: 16, count: 1, replica: 9, placement: p,
		replicaNode: map[uint64]NodeID{1: "a", 2: "b", 3: "c"}, leaderCache: make([]atomic.Uint64, 1)}
	s.leaderCache[0].Store(1)
	if n, err := s.BalanceLeadersExcluding(map[NodeID]uint64{"a": 1}); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if got := s.leaderCache[0].Load(); got != 0 {
		t.Fatal("fenced cache retained", got)
	}
	s.leaderCache[0].Store(2)
	if _, err := s.BalanceLeadersExcluding(map[NodeID]uint64{"a": 1}); err != nil {
		t.Fatal(err)
	}
	if got := s.leaderCache[0].Load(); got != 2 {
		t.Fatal("healthy cache discarded", got)
	}
}
