package store

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/session"
)

// 离线会话换归属（CLU-312、TST-379）：epoch 不变、队列不动、不算撞号；
// 读取之后记录变过一次就必须拒绝，否则会把设备刚续上的会话改回离线。
func TestSessionOwnerTransferComparesCheckpoint(t *testing.T) {
	ctx := context.Background()
	for name, disconnected := range map[string]int64{"已离线": 100, "节点断电时仍写着在线": 0} {
		t.Run(name, func(t *testing.T) {
			r, stores := newReplSession(t, 2)
			st := replState("dev", 7)
			st.Owner, st.DisconnectUnixMs = "d", disconnected
			st.Subscriptions = []session.Subscription{{Filter: "x/#", QoS: 1}}
			if err := r.Save(ctx, st); err != nil {
				t.Fatal(err)
			}
			if err := r.AppendQueued("dev", session.QueuedMsg{Topic: "x/1", QoS: 1}); err != nil {
				t.Fatal(err)
			}
			seen, _, err := r.Load(ctx, "dev")
			if err != nil {
				t.Fatal(err)
			}
			// 读取之后又来了一条离线消息：不影响换归属，也不得被它抹掉。
			if err := r.AppendQueued("dev", session.QueuedMsg{Topic: "x/2", QoS: 1}); err != nil {
				t.Fatal(err)
			}
			next := *seen
			next.Owner, next.Queued, next.DisconnectUnixMs = "a", nil, 200
			if err := r.SaveResumed(ctx, &next, seen, cluster.ZeroEpoch); err != nil {
				t.Fatal(err)
			}
			for i, s := range stores {
				got, ok, err := s.Load(ctx, "dev")
				if err != nil || !ok || got.Owner != "a" || got.Epoch != 7 || got.DisconnectUnixMs != 200 ||
					len(got.Queued) != 2 || len(got.Subscriptions) != 1 {
					t.Fatalf("副本 %d: %+v %v", i, got, err)
				}
				if n := s.EpochTies(); n != 0 {
					t.Fatalf("移交被计成 %d 次 epoch 撞号", n)
				}
			}
			// 拿同一份旧快照再改一次：记录已经变了。
			next.Owner = "b"
			if err := r.SaveResumed(ctx, &next, seen, cluster.ZeroEpoch); !errors.Is(err, session.ErrCheckpointChanged) {
				t.Fatalf("过时的快照改动了归属: %v", err)
			}
		})
	}
}

func TestOwnedBySelectsPersistentSessions(t *testing.T) {
	s := NewSessionStore(NewMemKV())
	for id, owner := range map[string]cluster.NodeID{"one": "d", "two": "a", "clean": "d"} {
		st := replState(id, 1)
		st.Owner = owner
		if id == "clean" {
			st.ExpiryInterval = 0
		}
		if err := s.Save(context.Background(), st); err != nil {
			t.Fatal(err)
		}
	}
	ids, err := s.OwnedBy(func(_ string, owner cluster.NodeID) bool { return owner == "d" })
	if err != nil || !slices.Equal(ids, []string{"one"}) {
		t.Fatal(ids, err)
	}
}
