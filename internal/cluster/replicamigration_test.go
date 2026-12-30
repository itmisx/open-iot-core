package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"testing"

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
