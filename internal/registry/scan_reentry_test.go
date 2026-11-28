package registry

import (
	"context"
	"testing"

	"github.com/itmisx/open-iot-core/internal/store"
)

// 让嵌套读取确定性失败，避免回归测试依赖恰好在扫描期间触发 mmap 扩容。
type noNestedPolicyRead struct {
	store.KV
	scanning bool
	t        *testing.T
}

func (k *noNestedPolicyRead) Get(key []byte) ([]byte, error) {
	if k.scanning {
		k.t.Fatal("策略扫描回调内再次读取 KV，会在 bbolt 扩容时死锁")
	}
	return k.KV.Get(key)
}
func (k *noNestedPolicyRead) Scan(prefix []byte, fn func([]byte, []byte) bool) error {
	k.scanning = true
	defer func() { k.scanning = false }()
	return k.KV.Scan(prefix, fn)
}
func TestSyncAttrSlotsDoesNotNestPolicyReads(t *testing.T) {
	g := newRig(t)
	if err := g.r.PutPolicy(context.Background(), "p", []byte(simplePolicy)); err != nil {
		t.Fatal(err)
	}
	g.r.kv = &noNestedPolicyRead{KV: g.kv, t: t}
	if err := g.r.SyncAttrSlots(context.Background()); err != nil {
		t.Fatal(err)
	}
}
