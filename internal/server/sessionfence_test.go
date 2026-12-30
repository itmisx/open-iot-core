package server

import (
	"context"
	"errors"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/session"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestSessionSourceFenceRealLogAndRestart(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	ctx := context.Background()
	original := &session.State{ClientID: "session-fence", Epoch: 1, ExpiryInterval: 3600}
	if err := r.s.sessions.Save(ctx, original); err != nil {
		t.Fatal(err)
	}
	message := session.QueuedMsg{Topic: "preserved", QoS: 1, Payload: []byte("before-fence")}
	if err := r.s.sessions.AppendQueued(original.ClientID, message); err != nil {
		t.Fatal(err)
	}
	fence, err := store.EncodeSessionSourceFence("a", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.shards.ProposeShard(16, fence); err != nil {
		t.Fatal(err)
	}
	// The local leader must not replace an existing healthy owner after the
	// source fence applies, including after restoring the original disk.
	check := func() {
		t.Helper()
		healthy, err := r.s.owners.Claim(ctx, "ownership-fence", "b")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.s.owners.Claim(ctx, "ownership-fence", "a"); err == nil {
			t.Fatal("fenced origin acquired ownership")
		}
		node, epoch, found := r.s.owners.Lookup(ctx, "ownership-fence")
		if !found || node != "b" || epoch != healthy {
			t.Fatal("rejected claim changed owner", node, epoch, found)
		}
		changed := original.Clone()
		changed.ExpiryInterval = 42
		if err := r.s.sessions.Save(ctx, changed); !errors.Is(err, cluster.ErrStaleEpoch) {
			t.Fatal("旧来源保存未拒绝", err)
		}
		if err := r.s.sessions.AppendQueued(original.ClientID, message); !errors.Is(err, cluster.ErrStaleEpoch) {
			t.Fatal("旧来源入队未拒绝", err)
		}
		if _, err := r.s.sessions.TakeQueued(original.ClientID); !errors.Is(err, cluster.ErrStaleEpoch) {
			t.Fatal("旧来源取队未拒绝", err)
		}
		st, found, err := r.s.sessions.Load(ctx, original.ClientID)
		if err != nil || !found || st.ExpiryInterval != original.ExpiryInterval || len(st.Queued) != 1 || string(st.Queued[0].Payload) != "before-fence" {
			t.Fatal("被拒操作改变了已有队列", st, found, err)
		}
	}
	check()
	r.stop()
	r.start()
	check()
}
