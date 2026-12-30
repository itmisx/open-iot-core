package cluster

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

// 此用例只验证有序配置变更的取消原语，不宣称上层策略与ID分配已接通。
func TestMetadataPromotionCancellationConfigBarrier(t *testing.T) {
	for _, cancelFirst := range []bool{true, false} {
		name := "promotion-wins"
		if cancelFirst {
			name = "cancellation-wins"
		}
		t.Run(name, func(t *testing.T) {
			ca, key, pem := mintCA(t)
			aa, ba := freeAddr(t), freeAddr(t)
			ac, bc := &fakeCold{}, &fakeCold{}
			aOptions := TLSOptions{ID: "a", Addr: aa, Peers: map[NodeID]string{"a": aa}, Replicas: map[NodeID]uint64{"a": 1},
				TLS: mintNode(t, ca, key, pem, "a", 20), Dir: t.TempDir(), Bootstrap: true,
				Apply: ac.apply, AppliedIndex: ac.index, SnapshotTo: ac.snapshot, RestoreFrom: ac.restore}
			a, err := ListenTLS(aOptions)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = a.Close() })
			waitLeader(t, []*TLSGroup{a}, 15*time.Second)
			bOptions := TLSOptions{ID: "b", Addr: ba, Peers: map[NodeID]string{"a": aa, "b": ba}, Replicas: map[NodeID]uint64{"a": 1, "b": 2},
				TLS: mintNode(t, ca, key, pem, "b", 21), Dir: t.TempDir(), NonVoting: true,
				Apply: bc.apply, AppliedIndex: bc.index, SnapshotTo: bc.snapshot, RestoreFrom: bc.restore}
			b, err := ListenTLS(bOptions)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = b.Close() })
			if err := a.AddNonVotingMember("b", ba, 2); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(15 * time.Second)
			for {
				err := b.Barrier(time.Second)
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal(err)
				}
				time.Sleep(20 * time.Millisecond)
			}
			nh := a.g().(*dragonGroup).nh
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			before, err := nh.SyncGetShardMembership(ctx, metaShardID)
			if err != nil {
				t.Fatal(err)
			}
			version := before.ConfigChangeID
			const marker = uint64(999)
			promote := func() error { return nh.SyncRequestAddReplica(ctx, metaShardID, 2, ba, version) }
			invalidate := func() error { return nh.SyncRequestDeleteReplica(ctx, metaShardID, marker, version) }
			first, second := promote, invalidate
			if cancelFirst {
				first, second = invalidate, promote
			}
			if err := first(); err != nil {
				t.Fatal(err)
			}
			if err := second(); !errors.Is(err, dragonboat.ErrRejected) {
				t.Fatalf("过期配置请求未拒绝: %v", err)
			}
			after, err := nh.SyncGetShardMembership(ctx, metaShardID)
			if err != nil {
				t.Fatal(err)
			}
			if after.ConfigChangeID == version {
				t.Fatal("配置版本未推进")
			}
			// 丢弃协调者与目标的运行状态，仍用最初的NonVoting配置原盘恢复。
			// 恢复后的成员读取是结果依据，不能重新执行旧C请求来猜测成败。
			cancel()
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			reopenedA, err := ListenTLS(aOptions)
			if err != nil {
				t.Fatal(err)
			}
			a = reopenedA
			reopenedB, err := ListenTLS(bOptions)
			if err != nil {
				t.Fatal(err)
			}
			b = reopenedB
			waitLeader(t, []*TLSGroup{a, b}, 15*time.Second)
			nh = a.g().(*dragonGroup).nh
			ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			// 当选leader尚不保证本任期读屏障可用；仅对明确未就绪的
			// 只读请求在原10秒期限内重试，不重发晋升或取消写入。
			var restored *dragonboat.Membership
			err = retryReadBarrier(ctx, func() error {
				var readErr error
				restored, readErr = nh.SyncGetShardMembership(ctx, metaShardID)
				return readErr
			})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(after, restored) {
				t.Fatalf("原盘恢复改变配置结果: before=%+v after=%+v", after, restored)
			}
			if err := second(); !errors.Is(err, dragonboat.ErrRejected) {
				t.Fatalf("原盘恢复后迟到请求未拒绝: %v", err)
			}
			after = restored
			_, removed := after.Removed[marker]
			if cancelFirst {
				if !removed || !reflect.DeepEqual(before.Nodes, after.Nodes) || !reflect.DeepEqual(before.NonVotings, after.NonVotings) {
					t.Fatalf("取消屏障改变真实拓扑: before=%+v after=%+v", before, after)
				}
			} else {
				if removed || after.Nodes[2] != ba || len(after.NonVotings) != 0 {
					t.Fatalf("已晋升结果被取消请求篡改: %+v", after)
				}
			}
		})
	}
}
