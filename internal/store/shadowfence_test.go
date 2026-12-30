package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/itmisx/open-iot-core/internal/shadow"
)

func TestShadowShardFenceOrdersBatchAndSurvivesSnapshot(t *testing.T) {
	kv := NewMemKV()
	defer kv.Close()
	s := NewShadowStore(kv)
	owns := func(thing string) bool { return thing == "lamp" }
	raw := encodedShadowCmd(t, shadow.Command{Kind: shadow.CmdUpdate, Thing: "lamp", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"value": 1}}})
	entries := []ShadowEntry{
		{Index: 1, Source: "a", Data: raw},
		{Index: 2, Fence: &ShadowSourceFence{Source: "a", Generation: 7}},
		{Index: 2, Source: "a", Data: raw},
		{Index: 3, Source: "b", Data: raw},
		{Index: 4, Fence: &ShadowSourceFence{Source: "a", Generation: 2}},
	}
	if err := s.ApplyShadowBatch(2, entries, owns); err != nil {
		t.Fatal(err)
	}
	var domain *shadow.Error
	if !errors.As(entries[2].Err, &domain) || domain.Code != 503 || entries[2].Result != nil {
		t.Fatal(entries[2])
	}
	doc, found := s.Get("lamp", "")
	if !found || doc.Version != 2 || s.ShadowAppliedIndex(2) != 4 {
		t.Fatal(doc)
	}
	fence, err := kv.Get(shadowFenceKey(2, "a"))
	if err != nil || binary.BigEndian.Uint64(fence) != 7 {
		t.Fatal(fence, err)
	}
	var snap bytes.Buffer
	if err := s.SnapshotShadowShard(2, owns, &snap); err != nil {
		t.Fatal(err)
	}
	dstKV := NewMemKV()
	defer dstKV.Close()
	dst := NewShadowStore(dstKV)
	if err := dst.RestoreShadowShard(2, owns, bytes.NewReader(snap.Bytes())); err != nil {
		t.Fatal(err)
	}
	delayed := []ShadowEntry{{Index: 5, Source: "a", Data: raw}}
	if err := dst.ApplyShadowBatch(2, delayed, owns); err != nil {
		t.Fatal(err)
	}
	if !errors.As(delayed[0].Err, &domain) || domain.Code != 503 {
		t.Fatal("快照丢失围栏", delayed)
	}
	doc, _ = dst.Get("lamp", "")
	if doc.Version != 2 || dst.ShadowAppliedIndex(2) != 5 {
		t.Fatal(doc)
	}
	if err := dst.RestoreShadowShard(20, owns, bytes.NewReader(snap.Bytes())); err == nil {
		t.Fatal("其他分片接受围栏")
	}
}

func TestShadowShardFenceReplicaResetIsScoped(t *testing.T) {
	kv := NewMemKV()
	defer kv.Close()
	s := NewShadowStore(kv)
	owns := func(string) bool { return true }
	if err := s.PrepareShadowReplica(2, 1, false, owns); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []uint64{2, 20} {
		if err := s.ApplyShadowBatch(shard, []ShadowEntry{{Index: 1, Fence: &ShadowSourceFence{Source: "a", Generation: 1}}}, owns); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.PrepareShadowReplica(2, 1, true, owns); err != nil {
		t.Fatal(err)
	}
	if _, err := kv.Get(shadowFenceKey(2, "a")); err != nil {
		t.Fatal("同身份重试清掉围栏", err)
	}
	if err := s.PrepareShadowReplica(2, 2, true, owns); err != nil {
		t.Fatal(err)
	}
	if _, err := kv.Get(shadowFenceKey(2, "a")); !errors.Is(err, ErrNotFound) {
		t.Fatal("新身份未清旧物化状态", err)
	}
	if _, err := kv.Get(shadowFenceKey(20, "a")); err != nil {
		t.Fatal("误清其他分片围栏", err)
	}
}

func TestShadowShardFenceRejectsInvalidAndRollsBack(t *testing.T) {
	for _, entry := range []ShadowEntry{
		{Fence: &ShadowSourceFence{Source: "a"}},
		{Fence: &ShadowSourceFence{Generation: 1}},
		{Fence: &ShadowSourceFence{Source: "a", Generation: 1}, Data: []byte(`{}`)},
		{Fence: &ShadowSourceFence{Source: "a", Generation: 1}, Source: "b"},
	} {
		kv := NewMemKV()
		s := NewShadowStore(kv)
		if err := s.ApplyShadowBatch(2, []ShadowEntry{entry}, func(string) bool { return true }); err == nil {
			t.Fatal(entry)
		}
		kv.Close()
	}
	kv := NewMemKV()
	defer kv.Close()
	s := NewShadowStore(kv)
	if err := kv.Set(shadowFenceKey(2, "broken"), []byte("bad"), true); err != nil {
		t.Fatal(err)
	}
	entries := []ShadowEntry{{Index: 1, Fence: &ShadowSourceFence{Source: "a", Generation: 1}}, {Index: 2, Fence: &ShadowSourceFence{Source: "broken", Generation: 2}}}
	if err := s.ApplyShadowBatch(2, entries, func(string) bool { return true }); err == nil {
		t.Fatal("损坏围栏未拒绝")
	}
	if _, err := kv.Get(shadowFenceKey(2, "a")); !errors.Is(err, ErrNotFound) {
		t.Fatal("失败事务部分提交", err)
	}
	if s.ShadowAppliedIndex(2) != 0 {
		t.Fatal("失败仍推进 applied index")
	}
}

func TestShadowShardFenceRejectsUnmarkedWritesAfterActivation(t *testing.T) {
	kv := NewMemKV()
	defer kv.Close()
	s := NewShadowStore(kv)
	raw := encodedShadowCmd(t, shadow.Command{Kind: shadow.CmdUpdate, Thing: "lamp", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"value": 1}}})
	entries := []ShadowEntry{
		{Index: 1, Data: raw},
		{Index: 2, Fence: &ShadowSourceFence{Source: "a", Generation: 1}},
		{Index: 3, Data: raw},
	}
	if err := s.ApplyShadowBatch(2, entries, func(string) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if entries[0].Err != nil || entries[0].Result == nil {
		t.Fatal("围栏前的历史日志无法重放", entries[0])
	}
	var domain *shadow.Error
	if !errors.As(entries[2].Err, &domain) || domain.Code != 503 {
		t.Fatal("缺来源写入绕过已安装围栏", entries[2])
	}
	doc, found := s.Get("lamp", "")
	if !found || doc.Version != 1 || s.ShadowAppliedIndex(2) != 3 {
		t.Fatal(doc)
	}
	var snap bytes.Buffer
	if err := s.SnapshotShadowShard(2, func(string) bool { return true }, &snap); err != nil {
		t.Fatal(err)
	}
	dstKV := NewMemKV()
	defer dstKV.Close()
	dst := NewShadowStore(dstKV)
	if err := dst.RestoreShadowShard(2, func(string) bool { return true }, &snap); err != nil {
		t.Fatal(err)
	}
	late := []ShadowEntry{{Index: 4, Data: raw}}
	if err := dst.ApplyShadowBatch(2, late, func(string) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if !errors.As(late[0].Err, &domain) || domain.Code != 503 {
		t.Fatal("恢复后允许无来源绕过", late)
	}
}

func TestShadowShardSnapshotRejectsDuplicateFenceAtomically(t *testing.T) {
	kv := NewMemKV()
	defer kv.Close()
	s := NewShadowStore(kv)
	owns := func(string) bool { return true }
	if err := s.ApplyShadowBatch(2, []ShadowEntry{{Index: 7, Fence: &ShadowSourceFence{Source: "a", Generation: 9}}}, owns); err != nil {
		t.Fatal(err)
	}
	var snap bytes.Buffer
	var head [8]byte
	binary.BigEndian.PutUint64(head[:], 10)
	snap.Write(head[:])
	var recordHeader [8]byte
	for _, generation := range []uint64{10, 1} {
		var value [8]byte
		binary.BigEndian.PutUint64(value[:], generation)
		if err := writeKVHeader(&snap, shadowFenceKey(2, "a"), value[:], &recordHeader); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RestoreShadowShard(2, owns, &snap); err == nil {
		t.Fatal("重复围栏允许后条回退代数")
	}
	raw, err := kv.Get(shadowFenceKey(2, "a"))
	if err != nil || binary.BigEndian.Uint64(raw) != 9 || s.ShadowAppliedIndex(2) != 7 {
		t.Fatal("坏快照改变已有状态", raw, err)
	}
}
