package cluster

import (
	"context"
	"testing"
	"time"
)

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
