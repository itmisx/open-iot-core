package store

import (
	"context"
	"errors"
	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/session"
	"reflect"
	"testing"
)

func TestClaimQueueSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	kv, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	s := NewSessionStore(kv)
	state := &session.State{ClientID: "claim", Epoch: 1, ExpiryInterval: 3600,
		PendingQueued: []session.QueuedMsg{{Topic: "t", Payload: []byte("online"), QoS: 1}}}
	if err := s.Save(context.Background(), state); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendQueued("claim", session.QueuedMsg{Topic: "t", Payload: []byte("offline"), QoS: 1}); err != nil {
		t.Fatal(err)
	}
	got, err := s.ClaimQueued(state)
	if err != nil || len(got) != 2 {
		t.Fatalf("claim=%+v %v", got, err)
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
	kv, err = Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	restored, ok, err := NewSessionStore(kv).Load(context.Background(), "claim")
	if err != nil || !ok || len(restored.Queued) != 0 || len(restored.PendingQueued) != 2 {
		t.Fatalf("reopen=%+v %v", restored, err)
	}
	if string(restored.PendingQueued[0].Payload) != "online" || string(restored.PendingQueued[1].Payload) != "offline" {
		t.Fatal("claim reordered messages")
	}
}

func TestReplicatedClaimQueueIsFencedAndReplicated(t *testing.T) {
	repl, stores := newReplSession(t, 2)
	st := &session.State{ClientID: "claim-repl", Epoch: 2, ExpiryInterval: 3600}
	if err := repl.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	if err := repl.AppendQueued(st.ClientID, session.QueuedMsg{Topic: "t", Payload: []byte("durable"), QoS: 1}); err != nil {
		t.Fatal(err)
	}
	stale := st.Clone()
	stale.Epoch = 1
	if _, err := repl.ClaimQueued(stale); !errors.Is(err, cluster.ErrStaleEpoch) {
		t.Fatalf("stale claim=%v", err)
	}
	for _, s := range stores {
		got, _, _ := s.Load(context.Background(), st.ClientID)
		if len(got.Queued) != 1 {
			t.Fatal("stale claim deleted queue")
		}
	}
	if _, err := repl.ClaimQueued(st); err != nil {
		t.Fatal(err)
	}
	for _, s := range stores {
		got, _, _ := s.Load(context.Background(), st.ClientID)
		if len(got.Queued) != 0 || len(got.PendingQueued) != 1 {
			t.Fatalf("replica=%+v", got)
		}
	}
}

type failingClaimKV struct{ KV }

func (f failingClaimKV) Batch([]Op, bool) error { return errors.New("disk full") }
func TestFailedClaimLeavesOfflineQueue(t *testing.T) {
	base := NewSessionStore(NewMemKV())
	st := &session.State{ClientID: "fail-claim", Epoch: 1}
	if err := base.Save(context.Background(), st); err != nil {
		t.Fatal(err)
	}
	if err := base.AppendQueued(st.ClientID, session.QueuedMsg{Topic: "t", QoS: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSessionStore(failingClaimKV{base.kv}).ClaimQueued(st); err == nil {
		t.Fatal("claim unexpectedly succeeded")
	}
	got, _, _ := base.Load(context.Background(), st.ClientID)
	if len(got.Queued) != 1 || len(got.PendingQueued) != 0 {
		t.Fatalf("failed claim mutated durable state: %+v", got)
	}
}

func TestDisconnectPreservesAuthoritativeCheckpoint(t *testing.T) {
	for _, backend := range []string{"memory", "bolt", "replicated"} {
		t.Run(backend, func(t *testing.T) {
			var s session.Store
			var replicas []*SessionStore
			switch backend {
			case "memory":
				s = session.NewMemStore()
			case "bolt":
				kv, err := Open(Options{Dir: t.TempDir()})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { kv.Close() })
				s = NewSessionStore(kv)
			case "replicated":
				s, replicas = newReplSession(t, 2)
			}
			ctx := context.Background()
			st := &session.State{ClientID: "disconnect-claim", Epoch: 2, ExpiryInterval: 1,
				Inflight:       []session.InflightMsg{{PacketID: 1, Payload: []byte("inflight")}},
				InboundUnacked: []uint16{2}, InboundPending: []session.InboundPublish{{PacketID: 2,
					Message: session.QueuedMsg{Payload: []byte("inbound")}}}}
			if err := s.Save(ctx, st); err != nil {
				t.Fatal(err)
			}
			if err := s.AppendQueued(st.ClientID, session.QueuedMsg{Payload: []byte("claimed")}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.ClaimQueued(st); err != nil {
				t.Fatal(err)
			}
			if err := s.AppendQueued(st.ClientID, session.QueuedMsg{Payload: []byte("offline")}); err != nil {
				t.Fatal(err)
			}
			if err := s.MarkDisconnected(st.ClientID, 1, 1000); !errors.Is(err, cluster.ErrStaleEpoch) {
				t.Fatalf("stale disconnect: %v", err)
			}
			if err := s.MarkDisconnected(st.ClientID, 3, 1000); !errors.Is(err, cluster.ErrStaleEpoch) {
				t.Fatalf("future epoch disconnect: %v", err)
			}
			before, _, err := s.Load(ctx, st.ClientID)
			if err != nil || before.DisconnectUnixMs != 0 {
				t.Fatalf("fencing changed state: %+v %v", before, err)
			}
			if err := s.MarkDisconnected(st.ClientID, 2, 1000); err != nil {
				t.Fatal(err)
			}
			check := func(reader session.Store) {
				t.Helper()
				got, ok, err := reader.Load(ctx, st.ClientID)
				if err != nil || !ok {
					t.Fatalf("load: %v %v", ok, err)
				}
				want := before.Clone()
				want.DisconnectUnixMs = 1000
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("disconnect changed checkpoint: got %+v want %+v", got, want)
				}
				if got.Expired(1999) || !got.Expired(2000) {
					t.Fatal("expiry clock not started")
				}
			}
			check(s)
			for _, replica := range replicas {
				check(replica)
			}
			if n, err := s.Expire(ctx, 2000); err != nil || n != 1 {
				t.Fatalf("expire: %d %v", n, err)
			}
			if err := s.MarkDisconnected(st.ClientID, 2, 3000); err != nil {
				t.Fatal(err)
			}
			if _, ok, err := s.Load(ctx, st.ClientID); err != nil || ok {
				t.Fatalf("disconnect resurrected expired session: %v %v", ok, err)
			}
		})
	}
}
