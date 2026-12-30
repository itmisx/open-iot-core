package cluster

import (
	"os"
	"path/filepath"
	"testing"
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
