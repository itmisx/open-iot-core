package cluster

import (
	"context"
	"crypto/x509"
	"errors"
	"github.com/lni/dragonboat/v4"
	"strings"
	"testing"
	"time"
)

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
