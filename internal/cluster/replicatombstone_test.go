package cluster

// 这里只剩真实迁移/重规划用例共用的墓碑断言 helper。

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

func tombstoneUnstartedReplica(t *testing.T, nh *dragonboat.NodeHost, shard, abandoned uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	before, err := readTombstoneMembership(ctx, nh, shard)
	if err != nil {
		t.Fatal(err)
	}
	if before.Nodes[abandoned] != "" || before.NonVotings[abandoned] != "" {
		t.Fatal("fixture identity already added")
	}
	if err := nh.SyncRequestDeleteReplica(ctx, shard, abandoned, before.ConfigChangeID); err != nil {
		t.Fatal("cannot tombstone unused identity", err)
	}
	after, err := readTombstoneMembership(ctx, nh, shard)
	if err != nil {
		t.Fatal(err)
	}
	if _, removed := after.Removed[abandoned]; !removed || !maps.Equal(after.Nodes, before.Nodes) || !maps.Equal(after.NonVotings, before.NonVotings) {
		t.Fatal("unused identity not permanently removed or active membership changed", after)
	}
}

func assertReplicaTombstone(t *testing.T, nh *dragonboat.NodeHost, shard, abandoned uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// 使用最新配置号，确保拒绝来自永久墓碑，而非过期的配置版本。
	for _, add := range []func(context.Context, uint64, uint64, string, uint64) error{
		nh.SyncRequestAddNonVoting, nh.SyncRequestAddReplica,
	} {
		before, err := readTombstoneMembership(ctx, nh, shard)
		if err != nil {
			t.Fatal(err)
		}
		if _, removed := before.Removed[abandoned]; !removed {
			t.Fatal("abandoned identity lost tombstone", before)
		}
		if err := add(ctx, shard, abandoned, freeAddr(t), before.ConfigChangeID); !errors.Is(err, dragonboat.ErrRejected) {
			t.Fatal("late add resurrected identity", err)
		}
		after, err := readTombstoneMembership(ctx, nh, shard)
		if err != nil {
			t.Fatal(err)
		}
		if _, removed := after.Removed[abandoned]; !removed || !maps.Equal(after.Nodes, before.Nodes) || !maps.Equal(after.NonVotings, before.NonVotings) {
			t.Fatal("late add changed membership", after)
		}
	}
}

// 刚选出的 leader 可能还未提交本任期条目，仅重试只读观察。
func readTombstoneMembership(ctx context.Context, nh *dragonboat.NodeHost, shard uint64) (*dragonboat.Membership, error) {
	var membership *dragonboat.Membership
	err := retryReadBarrier(ctx, func() error {
		var err error
		membership, err = nh.SyncGetShardMembership(ctx, shard)
		return err
	})
	return membership, err
}
