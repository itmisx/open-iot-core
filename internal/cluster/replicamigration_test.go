package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

type migrationFake struct {
	m             dragonboat.Membership
	calls         []string
	readErr       error
	barrierErr    error
	writeErr      error
	lostReply     bool
	beforeBarrier func()
}

func migrationFixture() (replicaMigration, *migrationFake) {
	p := replicaMigration{Generation: 1, Shard: 16,
		From: map[uint64]string{1: "a", 2: "b", 3: "c"},
		To:   map[uint64]string{2: "b", 3: "c", 4: "d"}}
	f := &migrationFake{m: dragonboat.Membership{ConfigChangeID: 7,
		Nodes: maps.Clone(p.From), NonVotings: map[uint64]string{}, Removed: map[uint64]struct{}{}}}
	return p, f
}

func (f *migrationFake) Membership(context.Context, uint64) (*dragonboat.Membership, error) {
	if f.readErr != nil {
		return nil, f.readErr
	}
	m := f.m
	m.Nodes, m.NonVotings, m.Removed = maps.Clone(m.Nodes), maps.Clone(m.NonVotings), maps.Clone(m.Removed)
	return &m, nil
}

func (f *migrationFake) change(index uint64, op string, apply func()) error {
	if index != f.m.ConfigChangeID {
		return dragonboat.ErrRejected
	}
	if f.writeErr != nil {
		return f.writeErr
	}
	f.calls = append(f.calls, op)
	apply()
	f.m.ConfigChangeID++
	if f.lostReply {
		return context.DeadlineExceeded
	}
	return nil
}

func (f *migrationFake) AddNonVoting(_ context.Context, _, replica uint64, addr string, index uint64) error {
	return f.change(index, "add", func() { f.m.NonVotings[replica] = addr })
}
func (f *migrationFake) Promote(_ context.Context, _, replica uint64, addr string, index uint64) error {
	return f.change(index, "promote", func() { delete(f.m.NonVotings, replica); f.m.Nodes[replica] = addr })
}
func (f *migrationFake) Remove(_ context.Context, _, replica, index uint64) error {
	return f.change(index, "remove", func() { delete(f.m.Nodes, replica); delete(f.m.NonVotings, replica); f.m.Removed[replica] = struct{}{} })
}
func (f *migrationFake) Barrier(context.Context, uint64, uint64) error {
	if f.beforeBarrier != nil {
		f.beforeBarrier()
	}
	return f.barrierErr
}

func TestReplicaMigrationRecoversLostRepliesFromMembership(t *testing.T) {
	p, f := migrationFixture()
	f.lostReply = true
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	handoff := func(context.Context, replicaMigration) error { return nil }
	for _, want := range []replicaMigrationStep{migrationAdd, migrationPromote, migrationRemove} {
		// 每轮只恢复持久意图，不保存「上次完成到哪一步」的本地标记。
		var resumed replicaMigration
		if err := json.Unmarshal(raw, &resumed); err != nil {
			t.Fatal(err)
		}
		got, err := stepReplicaMigration(context.Background(), resumed, f, handoff)
		if !errors.Is(err, context.DeadlineExceeded) || got.Step != want {
			t.Fatalf("step=%+v err=%v want=%s", got, err, want)
		}
	}
	got, err := stepReplicaMigration(context.Background(), p, f, handoff)
	if err != nil || got.Step != migrationComplete || got.Voters != 3 || got.NonVoting != 0 {
		t.Fatalf("完成状态=%+v err=%v", got, err)
	}
	if !reflect.DeepEqual(f.calls, []string{"add", "promote", "remove"}) {
		t.Fatalf("不得重复已生效操作或执行回滚: %v", f.calls)
	}
	if !maps.Equal(f.m.Nodes, p.To) {
		t.Fatal(f.m.Nodes)
	}
}

func TestReplicaMigrationNeverPromotesLaggingReplica(t *testing.T) {
	p, f := migrationFixture()
	if _, err := stepReplicaMigration(context.Background(), p, f, nil); err != nil {
		t.Fatal(err)
	}
	f.barrierErr = errors.New("目标副本未追平")
	got, err := stepReplicaMigration(context.Background(), p, f, nil)
	if !errors.Is(err, f.barrierErr) || got.Step != migrationCatchUp || len(f.calls) != 1 || len(f.m.Nodes) != 3 {
		t.Fatalf("滞后副本参与了多数派: %+v %v %+v", got, err, f.m)
	}
}

func TestReplicaMigrationRequiresFreshHandoffBeforeEveryRemoval(t *testing.T) {
	p, f := migrationFixture()
	p.To = map[uint64]string{3: "c"}
	got, err := stepReplicaMigration(context.Background(), p, f, nil)
	if !errors.Is(err, errMigrationHandoff) || got.Step != migrationHandoff || len(f.calls) != 0 {
		t.Fatal(got, err)
	}
	f.barrierErr = errors.New("保留副本不可用")
	handoffCalls := 0
	permit := func(context.Context, replicaMigration) error { handoffCalls++; return nil }
	if _, err := stepReplicaMigration(context.Background(), p, f, permit); !errors.Is(err, f.barrierErr) || handoffCalls != 0 {
		t.Fatal(err)
	}
	f.barrierErr = nil
	if got, err := stepReplicaMigration(context.Background(), p, f, permit); err != nil || got.Step != migrationRemove {
		t.Fatal(got, err)
	}
	deny := errors.New("路由版本过时")
	if _, err := stepReplicaMigration(context.Background(), p, f, func(context.Context, replicaMigration) error { return deny }); !errors.Is(err, deny) {
		t.Fatal(err)
	}
	if len(f.m.Nodes) != 2 {
		t.Fatal("第二轮复用了旧交接证明")
	}
	if _, err := stepReplicaMigration(context.Background(), p, f, permit); err != nil {
		t.Fatal(err)
	}
	if handoffCalls != 2 {
		t.Fatal(handoffCalls)
	}
}

func TestReplicaMigrationConfigChangeDuringCatchupIsRejected(t *testing.T) {
	p, f := migrationFixture()
	if _, err := stepReplicaMigration(context.Background(), p, f, nil); err != nil {
		t.Fatal(err)
	}
	f.beforeBarrier = func() { f.m.ConfigChangeID++ }
	got, err := stepReplicaMigration(context.Background(), p, f, nil)
	if !errors.Is(err, dragonboat.ErrRejected) || got.Step != migrationPromote || len(f.m.Nodes) != 3 {
		t.Fatal(got, err)
	}
	f.beforeBarrier = nil
	if _, err := stepReplicaMigration(context.Background(), p, f, nil); err != nil {
		t.Fatal(err)
	}
	if len(f.m.Nodes) != 4 {
		t.Fatal(f.m.Nodes)
	}
}

func TestReplicaMigrationCompletesOnlyAfterTargetBarriers(t *testing.T) {
	p, f := migrationFixture()
	p.To = maps.Clone(p.From)
	f.barrierErr = errors.New("本地状态未追平")
	got, err := stepReplicaMigration(context.Background(), p, f, nil)
	if got.Step == migrationComplete || !errors.Is(err, f.barrierErr) {
		t.Fatal(got, err)
	}
	f.barrierErr = nil
	f.beforeBarrier = func() { f.m.ConfigChangeID++ }
	got, err = stepReplicaMigration(context.Background(), p, f, nil)
	if got.Step == migrationComplete || !errors.Is(err, dragonboat.ErrRejected) {
		t.Fatalf("屏障期间配置已变，不得宣告完成: %+v %v", got, err)
	}
}

func TestReplicaMigrationRejectsInvalidPlansAndDivergence(t *testing.T) {
	for name, mutate := range map[string]func(*replicaMigration, *migrationFake){
		"无版本":      func(p *replicaMigration, _ *migrationFake) { p.Generation = 0 },
		"元数据组":     func(p *replicaMigration, _ *migrationFake) { p.Shard = 1 },
		"删除全部":     func(p *replicaMigration, _ *migrationFake) { p.To = nil },
		"无旧布局":     func(p *replicaMigration, _ *migrationFake) { p.From = nil },
		"零副本号":     func(p *replicaMigration, _ *migrationFake) { p.To[0] = "e" },
		"空地址":      func(p *replicaMigration, _ *migrationFake) { p.To[4] = "" },
		"同地址多副本":   func(p *replicaMigration, _ *migrationFake) { p.To[4] = "a" },
		"改变地址":     func(p *replicaMigration, _ *migrationFake) { p.To[2] = "other" },
		"不可复用移除ID": func(_ *replicaMigration, f *migrationFake) { f.m.Removed[4] = struct{}{} },
		"意外成员":     func(_ *replicaMigration, f *migrationFake) { f.m.Nodes[9] = "z" },
		"成员地址不符":   func(_ *replicaMigration, f *migrationFake) { f.m.Nodes[1] = "wrong" },
		"witness":  func(_ *replicaMigration, f *migrationFake) { f.m.Witnesses = map[uint64]string{8: "w"} },
		"无成员版本":    func(_ *replicaMigration, f *migrationFake) { f.m.ConfigChangeID = 0 },
		"无投票成员":    func(_ *replicaMigration, f *migrationFake) { f.m.Nodes = nil },
		"旧成员降级":    func(_ *replicaMigration, f *migrationFake) { delete(f.m.Nodes, 1); f.m.NonVotings[1] = "a" },
		"两种身份":     func(_ *replicaMigration, f *migrationFake) { f.m.NonVotings[2] = "b" },
	} {
		t.Run(name, func(t *testing.T) {
			p, f := migrationFixture()
			mutate(&p, f)
			if _, err := stepReplicaMigration(context.Background(), p, f, nil); err == nil {
				t.Fatal("接受了无效迁移")
			}
			if len(f.calls) != 0 {
				t.Fatal("校验失败仍修改成员")
			}
		})
	}
}

func TestReplicaMigrationPropagatesFailuresWithoutChangingMembership(t *testing.T) {
	p, f := migrationFixture()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := stepReplicaMigration(ctx, p, f, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	f.readErr = errors.New("无多数派")
	if _, err := stepReplicaMigration(context.Background(), p, f, nil); !errors.Is(err, f.readErr) {
		t.Fatal(err)
	}
	f.readErr = nil
	f.writeErr = errors.New("提交失败")
	if _, err := stepReplicaMigration(context.Background(), p, f, nil); !errors.Is(err, f.writeErr) {
		t.Fatal(err)
	}
	if len(f.calls) != 0 {
		t.Fatal(f.calls)
	}
	if err := (dragonReplicaMigration{}).Barrier(context.Background(), 16, 4); err == nil {
		t.Fatal("没有屏障仍继续")
	}
}

func TestReplicaControlRejectsUntrustedIntent(t *testing.T) {
	state := routingTestState()
	digest, err := placementDigest(state)
	if err != nil {
		t.Fatal(err)
	}
	g := &TLSGroup{id: "a"}
	reads := 0
	sg := &ShardGroup{base: 16, count: 2, transport: g, replicaOptions: &ShardOptions{PlacementSource: func(context.Context) (PlacementState, error) { reads++; return state, nil }}}
	for name, req := range map[string]replicaControlRequest{
		"old generation":    {Protocol: placementControlProtocol, Operation: "start", Generation: 1, Digest: digest, Replica: 11},
		"wrong digest":      {Protocol: placementControlProtocol, Operation: "start", Generation: 2, Digest: strings.Repeat("0", 64), Replica: 11},
		"wrong replica":     {Protocol: placementControlProtocol, Operation: "barrier", Generation: 2, Digest: digest, Replica: 99},
		"no target":         {Protocol: placementControlProtocol, Operation: "start", Generation: 2, Digest: digest, Replica: 11},
		"unknown operation": {Protocol: placementControlProtocol, Operation: "remove", Generation: 2, Digest: digest, Replica: 11},
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			if err := sg.handleReplicaControl(context.Background(), 16, raw); err == nil {
				t.Fatal("接受未授权迁移请求")
			}
		})
	}
	for _, raw := range []string{"{", strings.Repeat(" ", 1025), `{"unknown":true}`, `{} {}`} {
		if err := sg.handleReplicaControl(context.Background(), 16, []byte(raw)); err == nil {
			t.Fatal("接受无效请求")
		}
	}
	if reads == 0 {
		t.Fatal("未读权威来源")
	}
	sourceErr := errors.New("metadata barrier failed")
	sg.replicaOptions.PlacementSource = func(context.Context) (PlacementState, error) { return PlacementState{}, sourceErr }
	raw, _ := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: "barrier", Generation: 2, Digest: digest, Replica: 11})
	if err := sg.handleReplicaControl(context.Background(), 16, raw); !errors.Is(err, sourceErr) {
		t.Fatal("未传播元数据追平失败", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.controlReplica(ctx, "b", state, 16, 11, "barrier"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReplicaControlUsesReplicatedAddressWithoutLocalCache(t *testing.T) {
	groups, addrs := newTLSPair(t)
	state := routingTestState()
	for _, replicas := range state.Current {
		for id, replica := range replicas {
			replica.Address = addrs[id]
			replicas[id] = replica
		}
	}
	sourceErr := errors.New("authoritative layout unavailable")
	receiver := groups["b"]
	sg := &ShardGroup{base: state.Base, count: state.Count, transport: receiver,
		replicaOptions: &ShardOptions{PlacementSource: func(context.Context) (PlacementState, error) {
			return PlacementState{}, sourceErr
		}}}
	if err := receiver.registerShardGroup(sg); err != nil {
		t.Fatal(err)
	}
	// 单独构造发送端，避免修改运行中 Raft 的地址表；成员查询不得参与寻址。
	sender := &TLSGroup{id: "a", tlsCfg: groups["a"].tlsCfg, dialTO: time.Second, reqTO: 2 * time.Second}
	sender.group.Store(&groupRef{g: noEvictionMembershipRead{}})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := sender.controlReplica(ctx, "b", state, 16, 22, "barrier")
	if err == nil || !strings.Contains(err.Error(), sourceErr.Error()) {
		t.Fatalf("未通过复制布局地址到达权威读取器: %v", err)
	}
}

func TestReplicaControlRejectsMissingOrIncompatibleProtocolBeforeAuthority(t *testing.T) {
	reads := 0
	state := routingTestState()
	digest, err := placementDigest(state)
	if err != nil {
		t.Fatal(err)
	}
	group := &ShardGroup{base: 16, count: 2, transport: &TLSGroup{id: "a"}, replicaOptions: &ShardOptions{
		PlacementSource: func(context.Context) (PlacementState, error) { reads++; return state, nil },
	}}
	for _, protocol := range []string{"", "openiot-placement-control-v0", "openiot-placement-control-v2"} {
		raw, err := json.Marshal(replicaControlRequest{Protocol: protocol, Operation: "barrier", Generation: 2, Digest: digest, Replica: 11})
		if err != nil {
			t.Fatal(err)
		}
		err = group.handleReplicaControl(context.Background(), 16, raw)
		if err == nil || !strings.Contains(err.Error(), "不兼容") || reads != 0 {
			t.Fatalf("不兼容请求进入了迁移执行路径: %q %v reads=%d", protocol, err, reads)
		}
	}
}

func TestReplicaRetirementIdentityAndCorruption(t *testing.T) {
	dir := t.TempDir()
	if retired, err := replicaRetired(dir, 16, 2); err != nil || retired {
		t.Fatal(retired, err)
	}
	for i := 0; i < 2; i++ {
		if err := persistReplicaRetired(dir, 16, 2); err != nil {
			t.Fatal(err)
		}
	}
	if retired, err := replicaRetired(dir, 16, 2); err != nil || !retired {
		t.Fatal(retired, err)
	}
	for _, identity := range [][2]uint64{{16, 3}, {17, 2}} {
		if retired, err := replicaRetired(dir, identity[0], identity[1]); err != nil || retired {
			t.Fatal("退役串到其他生命期", retired, err)
		}
	}
	if err := os.WriteFile(retiredReplicaPath(dir, 16, 2), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := replicaRetired(dir, 16, 2); err == nil {
		t.Fatal("损坏的退役记录未拒绝")
	}
	if err := persistReplicaRetired(dir, 16, 2); err == nil {
		t.Fatal("静默覆盖了损坏退役记录")
	}
}

func tombstoneUnstartedReplica(t *testing.T, nh *dragonboat.NodeHost, shard, abandoned uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	before, err := readTombstoneMembership(ctx, nh, shard)
	if err != nil {
		t.Fatal(err)
	}
	if before.Nodes[abandoned] != "" || before.NonVotings[abandoned] != "" {
		t.Fatal("fixture identity already added")
	}
	if err := nh.SyncRequestDeleteReplica(ctx, shard, abandoned, before.ConfigChangeID); err != nil {
		t.Fatal("cannot tombstone unused identity", err)
	}
	after, err := readTombstoneMembership(ctx, nh, shard)
	if err != nil {
		t.Fatal(err)
	}
	if _, removed := after.Removed[abandoned]; !removed || !maps.Equal(after.Nodes, before.Nodes) || !maps.Equal(after.NonVotings, before.NonVotings) {
		t.Fatal("unused identity not permanently removed or active membership changed", after)
	}
}

func assertReplicaTombstone(t *testing.T, nh *dragonboat.NodeHost, shard, abandoned uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// 使用最新配置号，确保拒绝来自永久墓碑，而非过期的配置版本。
	for _, add := range []func(context.Context, uint64, uint64, string, uint64) error{
		nh.SyncRequestAddNonVoting, nh.SyncRequestAddReplica,
	} {
		before, err := readTombstoneMembership(ctx, nh, shard)
		if err != nil {
			t.Fatal(err)
		}
		if _, removed := before.Removed[abandoned]; !removed {
			t.Fatal("abandoned identity lost tombstone", before)
		}
		if err := add(ctx, shard, abandoned, freeAddr(t), before.ConfigChangeID); !errors.Is(err, dragonboat.ErrRejected) {
			t.Fatal("late add resurrected identity", err)
		}
		after, err := readTombstoneMembership(ctx, nh, shard)
		if err != nil {
			t.Fatal(err)
		}
		if _, removed := after.Removed[abandoned]; !removed || !maps.Equal(after.Nodes, before.Nodes) || !maps.Equal(after.NonVotings, before.NonVotings) {
			t.Fatal("late add changed membership", after)
		}
	}
}

// 刚选出的 leader 可能还未提交本任期条目，仅重试只读观察。
func readTombstoneMembership(ctx context.Context, nh *dragonboat.NodeHost, shard uint64) (*dragonboat.Membership, error) {
	var membership *dragonboat.Membership
	err := retryReadBarrier(ctx, func() error {
		var err error
		membership, err = nh.SyncGetShardMembership(ctx, shard)
		return err
	})
	return membership, err
}

func TestReplicaMigrationTombstonesEveryAbandonedIdentity(t *testing.T) {
	for _, state := range []string{"unstarted", "learner", "voter", "removed"} {
		t.Run(state, func(t *testing.T) {
			p, f := migrationFixture()
			p.To = maps.Clone(p.From)
			p.Abandoned = map[uint64]string{9: "abandoned"}
			switch state {
			case "learner":
				f.m.NonVotings[9] = "abandoned"
			case "voter":
				f.m.Nodes[9] = "abandoned"
			case "removed":
				f.m.Removed[9] = struct{}{}
			}
			raw, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			var restored replicaMigration
			if err := json.Unmarshal(raw, &restored); err != nil {
				t.Fatal(err)
			}
			permit := func(context.Context, replicaMigration) error { return nil }
			if state != "removed" {
				if got, err := stepReplicaMigration(context.Background(), restored, f, nil); !errors.Is(err, errMigrationHandoff) || got.Replica != 9 || len(f.calls) != 0 {
					t.Fatal("未获交接授权便删除废弃身份", got, err, f.calls)
				}
				f.lostReply = true
				got, err := stepReplicaMigration(context.Background(), restored, f, permit)
				if !errors.Is(err, context.DeadlineExceeded) || got.Step != migrationRemove || got.Replica != 9 {
					t.Fatal(got, err)
				}
				if _, removed := f.m.Removed[9]; !removed || f.m.Nodes[9] != "" || f.m.NonVotings[9] != "" {
					t.Fatal("废弃身份未退休", f.m)
				}
			}
			got, err := stepReplicaMigration(context.Background(), restored, f, permit)
			if err != nil || got.Step != migrationComplete || got.NonVoting != 0 || !maps.Equal(f.m.Nodes, p.To) {
				t.Fatal(got, err, f.m)
			}
			wantCalls := 1
			if state == "removed" {
				wantCalls = 0
			}
			if len(f.calls) != wantCalls {
				t.Fatal("重放了已经提交的废弃删除", f.calls)
			}
		})
	}
}

func TestReplicaMigrationAbandonedRemovalRequiresFreshEvidence(t *testing.T) {
	p, f := migrationFixture()
	p.To = maps.Clone(p.From)
	p.Abandoned = map[uint64]string{9: "x", 10: "y"}
	permit := func(context.Context, replicaMigration) error { return nil }
	f.barrierErr = errors.New("目标不再可用")
	if _, err := stepReplicaMigration(context.Background(), p, f, permit); !errors.Is(err, f.barrierErr) || len(f.calls) != 0 {
		t.Fatal(err, f.calls)
	}
	f.barrierErr = nil
	f.beforeBarrier = func() { f.m.ConfigChangeID++ }
	if _, err := stepReplicaMigration(context.Background(), p, f, permit); !errors.Is(err, dragonboat.ErrRejected) || len(f.calls) != 0 {
		t.Fatal("配置变化后仍写入删除", err, f.calls)
	}
	f.beforeBarrier = nil
	if got, err := stepReplicaMigration(context.Background(), p, f, permit); err != nil || got.Replica != 9 {
		t.Fatal(got, err)
	}
	deny := errors.New("交接授权已变化")
	if got, err := stepReplicaMigration(context.Background(), p, f, func(context.Context, replicaMigration) error { return deny }); !errors.Is(err, deny) || got.Replica != 10 || len(f.calls) != 1 {
		t.Fatal("第二次删除复用了旧授权", got, err, f.calls)
	}
	if _, removed := f.m.Removed[10]; removed {
		t.Fatal("拒绝后仍删除身份")
	}
}

func TestReplicaMigrationRejectsInvalidAbandonedIdentities(t *testing.T) {
	for name, mutate := range map[string]func(*replicaMigration, *migrationFake){
		"原布局身份":   func(p *replicaMigration, _ *migrationFake) { p.Abandoned[1] = "a" },
		"目标身份":    func(p *replicaMigration, _ *migrationFake) { p.Abandoned[4] = "d" },
		"零身份":     func(p *replicaMigration, _ *migrationFake) { p.Abandoned[0] = "zero" },
		"空地址":     func(p *replicaMigration, _ *migrationFake) { p.Abandoned[9] = "" },
		"地址冲突":    func(p *replicaMigration, _ *migrationFake) { p.Abandoned[9] = "a" },
		"非投票地址不符": func(_ *replicaMigration, f *migrationFake) { f.m.NonVotings[9] = "wrong" },
		"投票地址不符":  func(_ *replicaMigration, f *migrationFake) { f.m.Nodes[9] = "wrong" },
		"重复成员类别":  func(_ *replicaMigration, f *migrationFake) { f.m.Nodes[9], f.m.NonVotings[9] = "x", "x" },
		"墓碑仍是成员":  func(_ *replicaMigration, f *migrationFake) { f.m.Nodes[9] = "x"; f.m.Removed[9] = struct{}{} },
	} {
		t.Run(name, func(t *testing.T) {
			p, f := migrationFixture()
			p.Abandoned = map[uint64]string{9: "x"}
			mutate(&p, f)
			if _, err := stepReplicaMigration(context.Background(), p, f, nil); err == nil || len(f.calls) != 0 {
				t.Fatal("无效废弃集合仍改变成员", err, f.calls)
			}
		})
	}
}
