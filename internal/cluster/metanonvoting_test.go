package cluster

import (
	"context"
	"errors"
	"testing"
	"time"
)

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
