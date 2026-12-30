package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

type sourceSessionProposer struct {
	SessionProposer
	source string
}

func (p sourceSessionProposer) ServiceNodeID() string { return p.source }

func TestSessionSourceFenceRejectsOriginAndKeepsExpiryCount(t *testing.T) {
	kv := NewMemKV()
	defer kv.Close()
	s := NewSessionStore(kv)
	prop := newLoopProposer(1, s)
	a := NewReplicatedSessionStore(s, sourceSessionProposer{prop, "a"})
	b := NewReplicatedSessionStore(s, sourceSessionProposer{prop, "b"})
	ctx := context.Background()
	initial := replState("before", 1)
	initial.DisconnectUnixMs = 1
	if err := a.Save(ctx, initial); err != nil {
		t.Fatal(err)
	}
	raw, err := EncodeSessionSourceFence("a", 3)
	if err != nil {
		t.Fatal(err)
	}
	shard := prop.ShardOf("before")
	if _, err := prop.ProposeShard(shard, raw); err != nil {
		t.Fatal(err)
	}
	if err := a.Save(ctx, replState("late", 1)); !errors.Is(err, cluster.ErrStaleEpoch) {
		t.Fatal("旧来源写入未拒绝", err)
	}
	if _, err := a.Expire(ctx, 1<<60); err != nil {
		t.Fatal(err)
	}
	if count, err := a.Expire(ctx, 1<<60); err != nil || count != 0 {
		t.Fatal("拒绝码被误报成删除数量", count, err)
	}
	if _, err := kv.Get(sessionKey("before")); err != nil {
		t.Fatal("被拒的过期清理删除了会话", err)
	}
	if count, err := b.Expire(ctx, 1<<60); err != nil || count != 1 {
		t.Fatal("存活来源不能清理真正过期的会话", count, err)
	}
	if err := b.Save(ctx, replState("other", 1)); err != nil {
		t.Fatal("误拒绝其他来源", err)
	}
	legacy := NewReplicatedSessionStore(s, prop)
	if err := legacy.Save(ctx, replState("legacy", 1)); !errors.Is(err, cluster.ErrStaleEpoch) {
		t.Fatal("无来源绕过围栏", err)
	}
	if generation, err := s.SessionSourceFenceGeneration(shard, "a"); err != nil || generation != 3 {
		t.Fatal(generation, err)
	}
}

func TestSessionSourceFenceExtendedBatchAndSnapshot(t *testing.T) {
	kv := NewMemKV()
	defer kv.Close()
	s := NewSessionStore(kv)
	owns := func(string) bool { return true }
	fence, err := EncodeSessionSourceFence("a", 7)
	if err != nil {
		t.Fatal(err)
	}
	parts := make([][]byte, 70)
	for i := range parts {
		source := "b"
		if i%2 == 0 {
			source = "a"
		}
		parts[i] = mustEncodeSessionCmd(t, &sessionCmd{Op: sessionOpSave, ClientID: fmt.Sprint(i), State: replState(fmt.Sprint(i), 1), Source: source})
	}
	batch := encodeSessionRawBatchUnchecked(parts)
	entries := []SessionEntry{{Index: 1, Data: fence}, {Index: 2, Data: batch}}
	if err := s.ApplySessionBatch(16, entries, owns); err != nil {
		t.Fatal(err)
	}
	for i := range parts {
		denied := entries[1].ResultBits[i/8]&(1<<uint(i%8)) != 0
		if denied != (i%2 == 0) {
			t.Fatal("拒绝位丢失", i, entries[1].ResultBits)
		}
		_, err := kv.Get(sessionKey(fmt.Sprint(i)))
		if denied && !errors.Is(err, ErrNotFound) {
			t.Fatal("被拒子命令仍写入数据", i, err)
		}
		if !denied && err != nil {
			t.Fatal("允许子命令未写入", i, err)
		}

	}
	if s.SessionAppliedIndex(16) != 2 {
		t.Fatal("拒绝未推进索引")
	}
	var snap bytes.Buffer
	if err := s.SnapshotSessionShard(16, owns, &snap); err != nil {
		t.Fatal(err)
	}
	dstKV := NewMemKV()
	defer dstKV.Close()
	dst := NewSessionStore(dstKV)
	if err := dst.RestoreSessionShard(16, owns, bytes.NewReader(snap.Bytes())); err != nil {
		t.Fatal(err)
	}
	result, err := dst.ApplySessionCmd(16, 3, parts[0], owns)
	if err != nil || result != sessionResStale {
		t.Fatal("快照丢失围栏", result, err)
	}
	if err := dst.RestoreSessionShard(17, owns, bytes.NewReader(snap.Bytes())); err == nil {
		t.Fatal("接受其他分片围栏")
	}
	if err := dst.PrepareSessionReplica(16, 1, false, owns); err != nil {
		t.Fatal(err)
	}
	if err := dst.PrepareSessionReplica(16, 1, true, owns); err != nil {
		t.Fatal(err)
	}
	if generation, err := dst.SessionSourceFenceGeneration(16, "a"); err != nil || generation != 7 {
		t.Fatal(generation, err)
	}
	if err := dst.PrepareSessionReplica(16, 2, true, owns); err != nil {
		t.Fatal(err)
	}
	if generation, err := dst.SessionSourceFenceGeneration(16, "a"); err != nil || generation != 0 {
		t.Fatal("新副本未清理旧物化围栏", generation, err)
	}
}

func TestSessionSourceFenceValidationAndStandaloneMerge(t *testing.T) {
	fence, err := EncodeSessionSourceFence("a", 1)
	if err != nil {
		t.Fatal(err)
	}
	save := mustEncodeSessionCmd(t, &sessionCmd{Op: sessionOpSave, ClientID: "a", State: replState("a", 1), Source: "a"})
	merged, _, n, err := MergeSessionProposals([][]byte{fence, save})
	if err != nil || n != 1 || !bytes.Equal(merged, fence) {
		t.Fatal("围栏被混入业务批", n, err)
	}
	if _, _, _, err := MergeSessionProposals([][]byte{encodeSessionRawBatchUnchecked([][]byte{fence, save})}); err == nil {
		t.Fatal("嵌套围栏未在提案前拒绝")
	}
	for _, cmd := range []*sessionCmd{
		{Op: sessionOpSourceFence},
		{Op: sessionOpSourceFence, Fence: &SessionSourceFence{Source: "a"}},
		{Op: sessionOpSourceFence, Fence: &SessionSourceFence{Source: "a", Generation: 1}, ClientID: "a"},
		{Op: sessionOpSourceFence, Fence: &SessionSourceFence{Source: "a", Generation: 1}, Source: "a"},
		{Op: sessionOpSave, Fence: &SessionSourceFence{Source: "a", Generation: 1}},
	} {
		raw := mustEncodeSessionCmd(t, cmd)
		if cmd.Op == sessionOpSourceFence {
			if _, _, _, err := MergeSessionProposals([][]byte{raw}); err == nil {
				t.Fatal("非法围栏进入合批", string(raw))
			}
		}
		if _, err := decodeSessionCmd(raw); err == nil {
			t.Fatal("接受非法围栏", string(raw))
		}
	}
}
