package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

type identityFailKV struct{ KV }
type identityFailTx struct{ Tx }

func (t identityFailTx) Set(k, v []byte) error {
	if bytes.Contains(k, []byte("-replica-")) {
		return errors.New("marker failure")
	}
	return t.Tx.Set(k, v)
}
func (k identityFailKV) InTx(write bool, fn func(Tx) error) error {
	return k.KV.InTx(write, func(tx Tx) error { return fn(identityFailTx{tx}) })
}

func TestReplicaIdentityAtomicResetAndRestart(t *testing.T) {
	for _, kind := range []string{"session", "shadow"} {
		t.Run(kind, func(t *testing.T) {
			kv := NewMemKV()
			prefix := PrefixSession
			applied := SessionAppliedKey(16)
			owned := Key(prefix, "owned")
			other := Key(prefix, "other")
			if kind == "shadow" {
				prefix = PrefixShadow
				applied = ShadowAppliedKey(16)
				owned = Key(prefix, "owned", "")
				other = Key(prefix, "other", "")
			}
			prepare := func(k KV, id uint64, fresh bool) error {
				owns := func(v string) bool { return v == "owned" }
				if kind == "shadow" {
					return NewShadowStore(k).PrepareShadowReplica(16, id, fresh, owns)
				}
				return (&SessionStore{kv: k}).PrepareSessionReplica(16, id, fresh, owns)
			}
			for _, key := range [][]byte{owned, other} {
				if err := kv.Set(key, []byte("data"), true); err != nil {
					t.Fatal(err)
				}
			}
			var index [8]byte
			binary.BigEndian.PutUint64(index[:], 77)
			if err := kv.Set(applied, index[:], true); err != nil {
				t.Fatal(err)
			}
			if err := prepare(kv, 1, false); err != nil {
				t.Fatal(err)
			}
			if raw, _ := kv.Get(applied); !bytes.Equal(raw, index[:]) {
				t.Fatal("升级绑定清空原进度")
			}
			if err := prepare(identityFailKV{kv}, 2, true); err == nil {
				t.Fatal("未传播事务失败")
			}
			if _, err := kv.Get(owned); err != nil {
				t.Fatal("失败事务已删除数据")
			}
			if raw, _ := kv.Get(applied); !bytes.Equal(raw, index[:]) {
				t.Fatal("失败事务改变进度")
			}
			if err := prepare(kv, 2, true); err != nil {
				t.Fatal(err)
			}
			if _, err := kv.Get(owned); !errors.Is(err, ErrNotFound) {
				t.Fatal("旧数据残留", err)
			}
			if _, err := kv.Get(other); err != nil {
				t.Fatal("删除了其他分片", err)
			}
			if raw, _ := kv.Get(applied); len(raw) != 8 || binary.BigEndian.Uint64(raw) != 0 {
				t.Fatal("没有重置进度")
			}
			if err := kv.Set(owned, []byte("caught-up"), true); err != nil {
				t.Fatal(err)
			}
			if err := prepare(kv, 2, true); err != nil {
				t.Fatal(err)
			}
			if raw, _ := kv.Get(owned); string(raw) != "caught-up" {
				t.Fatal("同身份重启清空追赶结果")
			}
			if err := prepare(kv, 1, true); err == nil {
				t.Fatal("接受旧身份")
			}
			if err := prepare(kv, 3, false); err == nil {
				t.Fatal("静默更换既有身份")
			}
		})
	}
}
