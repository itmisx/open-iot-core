package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"testing"

	"github.com/lni/dragonboat/v4"
)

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
