package meta

import (
	"context"
	"testing"
)

// TestSingleReplicaCommitsBeforeApply 验证单机元数据写入先取号再改视图。
//
// 去掉 Append，或者在校验失败时也取号，号就和视图 revision 对不上。
//
// 用例名里的「SingleReplica」是那个类型的名字，而它实际上只是一个 revision
// 分配器（没有日志、不落盘、不收命令，见 ARCH-078）。名字留着是因为 ARCH-057、
// ARCH-077 与两份基线都按它引用这条判据。
func TestSingleReplicaCommitsBeforeApply(t *testing.T) {
	s := NewLocalStore(LocalOptions{})
	g := s.Group()
	// Voters() 与 Term() 随 ARCH-078 删掉了：两个常量方法，除这一行之外
	// 没有调用方，而它们是「一副本 Raft 组」这个名字里最容易让人误读的部分。
	if g == nil {
		t.Fatal("LocalStore 没有 revision 分配器")
	}
	if g.CommitIndex() != 0 {
		t.Fatalf("起始号 = %d，应为 0", g.CommitIndex())
	}
	ctx := context.Background()
	if _, err := s.Apply(ctx, Command{Kind: CmdSetCert}); err == nil {
		t.Fatal("缺载荷的命令不应提交")
	}
	if g.CommitIndex() != 0 {
		t.Fatalf("非法命令写进了日志，commit = %d", g.CommitIndex())
	}
	rev, err := s.Apply(ctx, Command{ID: "a", Kind: CmdNop})
	if err != nil {
		t.Fatal(err)
	}
	if rev != 1 || g.CommitIndex() != 1 || s.View().Revision() != 1 {
		t.Fatalf("rev=%d commit=%d view=%d", rev, g.CommitIndex(), s.View().Revision())
	}
	again, err := s.Apply(ctx, Command{ID: "a", Kind: CmdNop})
	if err != nil || again != rev || g.CommitIndex() != 1 {
		t.Fatalf("重复命令又写了一条日志: rev=%d commit=%d err=%v", again, g.CommitIndex(), err)
	}
	rev2, err := s.Apply(ctx, Command{Kind: CmdNop})
	if err != nil || rev2 != 2 || g.CommitIndex() != 2 {
		t.Fatalf("第二条 = %d commit %d err %v", rev2, g.CommitIndex(), err)
	}
}
