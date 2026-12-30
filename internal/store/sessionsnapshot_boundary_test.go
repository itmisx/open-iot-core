package store

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestSessionSnapshotRejectsForeignKeysAtomically(t *testing.T) {
	for name, key := range map[string][]byte{
		"foreign-session":  sessionKey("other"),
		"foreign-queue":    queuedKey("other", 1),
		"metadata-fence":   Key(PrefixSystem, "cluster-shard-layout-v1"),
		"shadow-fence":     shadowFenceKey(2, "a"),
		"session-index":    SessionAppliedKey(17),
		"replica-identity": Key(PrefixSystem, "session-replica-16"),
		"empty-client":     sessionKey(""),
		"short-queue":      append(queuedPrefix("owned"), 1),
		"queue-prefix":     queuedPrefix("owned"),
		"bad-client":       sessionKey("owned\x00hidden"),
		"empty-key":        {},
	} {
		t.Run(name, func(t *testing.T) {
			kv := NewMemKV()
			defer kv.Close()
			s := NewSessionStore(kv)
			preserved := [][]byte{sessionKey("owned"), queuedKey("owned", 1), sessionKey("other"), SessionAppliedKey(16), Key(PrefixSystem, "cluster-shard-layout-v1")}
			for _, k := range preserved {
				if err := kv.Set(k, []byte("original"), true); err != nil {
					t.Fatal(err)
				}
			}
			var snap bytes.Buffer
			var head [8]byte
			binary.BigEndian.PutUint64(head[:], 99)
			snap.Write(head[:])
			// 先放一条合法记录，再放越界记录，错误必须撤销整份恢复。
			if err := writeKV(&snap, sessionKey("owned"), []byte("replacement")); err != nil {
				t.Fatal(err)
			}
			if err := writeKV(&snap, key, []byte("foreign")); err != nil {
				t.Fatal(err)
			}
			if err := s.RestoreSessionShard(16, func(id string) bool { return id == "owned" }, &snap); err == nil {
				t.Fatal("越界快照被接受")
			}
			for _, k := range preserved {
				raw, err := kv.Get(k)
				if err != nil || string(raw) != "original" {
					t.Fatal("失败恢复改变了已有数据", string(k), string(raw), err)
				}
			}
		})
	}
}

func TestSessionSnapshotRejectsDuplicateKeysAndMissingOwnership(t *testing.T) {
	kv := NewMemKV()
	defer kv.Close()
	s := NewSessionStore(kv)
	var snap bytes.Buffer
	snap.Write(make([]byte, 8))
	for i := 0; i < 2; i++ {
		if err := writeKV(&snap, queuedKey("owned", 1), []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RestoreSessionShard(16, func(id string) bool { return id == "owned" }, bytes.NewReader(snap.Bytes())); err == nil {
		t.Fatal("重复快照键被接受")
	}
	if err := s.RestoreSessionShard(16, nil, bytes.NewReader(snap.Bytes())); err == nil {
		t.Fatal("缺少归属函数")
	}
}
