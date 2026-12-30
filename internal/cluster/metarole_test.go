package cluster

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMetadataInitialRoleGuard(t *testing.T) {
	for _, nonVoting := range []bool{false, true} {
		dir := t.TempDir()
		if err := ensureMetadataRole(dir, nonVoting, false); err != nil {
			t.Fatal(err)
		}
		if err := ensureMetadataRole(dir, nonVoting, true); err != nil {
			t.Fatal(err)
		}
		if err := ensureMetadataRole(dir, !nonVoting, true); err == nil {
			t.Fatal("允许重启切换初始角色")
		}
	}
	dir := t.TempDir()
	if err := ensureMetadataRole(dir, true, true); err == nil {
		t.Fatal("允许旧日志静默变成非投票角色")
	}
	if err := ensureMetadataRole(dir, false, true); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "metadata-initial-role-v1"), []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ensureMetadataRole(dir, false, true); err == nil {
		t.Fatal("允许损坏角色记录")
	}
}
