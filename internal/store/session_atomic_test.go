package store

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/session"
)

func atomicSessionStores(t *testing.T, name string) (session.Store, []session.Store) {
	t.Helper()
	switch name {
	case "memory":
		s := session.NewMemStore()
		return s, []session.Store{s}
	case "bolt":
		kv, err := Open(Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { kv.Close() })
		s := NewSessionStore(kv)
		return s, []session.Store{s}
	default:
		s, replicas := newReplSession(t, 2)
		var readers []session.Store
		for _, r := range replicas {
			readers = append(readers, r)
		}
		return s, readers
	}
}

func TestResumeCompareAndSave(t *testing.T) {
	for _, backend := range []string{"memory", "bolt", "replicated"} {
		t.Run(backend, func(t *testing.T) {
			s, readers := atomicSessionStores(t, backend)
			ctx := context.Background()
			st := &session.State{ClientID: "resume-cas", Epoch: 1, ExpiryInterval: 3600}
			if err := s.SaveResumed(ctx, st, nil, 0); err != nil {
				t.Fatal(err)
			}
			expected, _, err := s.Load(ctx, st.ClientID)
			if err != nil {
				t.Fatal(err)
			}
			newer := expected.Clone()
			newer.Queued = nil
			newer.PendingQueued = []session.QueuedMsg{{Topic: "t", Payload: []byte("accepted"), QoS: 1}}
			if err := s.Save(ctx, newer); err != nil {
				t.Fatal(err)
			}
			stale := expected.Clone()
			stale.Epoch = 2
			stale.Queued = nil
			if err := s.SaveResumed(ctx, stale, expected, 0); !errors.Is(err, session.ErrCheckpointChanged) {
				t.Fatalf("obsolete snapshot: %v", err)
			}
			if err := s.SaveResumed(ctx, stale, nil, 0); !errors.Is(err, session.ErrCheckpointChanged) {
				t.Fatalf("missing snapshot overwrote existing state: %v", err)
			}
			for _, reader := range readers {
				got, _, err := reader.Load(ctx, st.ClientID)
				if err != nil || got.Epoch != 1 || len(got.PendingQueued) != 1 {
					t.Fatalf("rejected resume changed state: %+v %v", got, err)
				}
			}
			expected, _, err = s.Load(ctx, st.ClientID)
			if err != nil {
				t.Fatal(err)
			}
			// Concurrent offline appends are independent of the checkpoint and must
			// survive a successful resume without invalidating it.
			if err := s.AppendQueuedBounded(st.ClientID, session.QueuedMsg{Topic: "t", Payload: []byte("offline"), QoS: 1}, 3, st.Epoch); err != nil {
				t.Fatal(err)
			}
			resumed := expected.Clone()
			resumed.Epoch = 2
			resumed.Queued = nil
			if err := s.SaveResumed(ctx, resumed, expected, 0); err != nil {
				t.Fatal(err)
			}
			if err := s.Save(ctx, newer); !errors.Is(err, cluster.ErrStaleEpoch) {
				t.Fatalf("old owner not fenced: %v", err)
			}
			// A zombie local runtime must not override a newer remote epoch.
			zombie := newer.Clone()
			zombie.Epoch = 3
			if err := s.SaveResumed(ctx, zombie, expected, 1); !errors.Is(err, session.ErrCheckpointChanged) {
				t.Fatalf("zombie local runtime accepted: %v", err)
			}

			for _, reader := range readers {
				got, _, err := reader.Load(ctx, st.ClientID)
				if err != nil || got.Epoch != 2 || len(got.PendingQueued) != 1 || len(got.Queued) != 1 {
					t.Fatalf("resume lost state: %+v %v", got, err)
				}
			}
		})
	}
}

func TestBoundedEnqueueConcurrentStores(t *testing.T) {
	for _, backend := range []string{"memory", "bolt", "replicated"} {
		t.Run(backend, func(t *testing.T) {
			s, readers := atomicSessionStores(t, backend)
			st := &session.State{ClientID: "bounded-atomic", Epoch: 1, ExpiryInterval: 3600,
				PendingQueued: []session.QueuedMsg{{Topic: "t", QoS: 1}}}
			if err := s.Save(context.Background(), st); err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			var accepted atomic.Int32
			errs := make(chan error, 32)
			for i := 0; i < 32; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					err := s.AppendQueuedBounded(st.ClientID, session.QueuedMsg{Topic: "t", QoS: 1, Payload: []byte("m")}, 3, st.Epoch)
					if err == nil {
						accepted.Add(1)
					} else if !errors.Is(err, session.ErrQueuedFull) {
						errs <- err
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Error(err)
			}
			if accepted.Load() != 2 {
				t.Fatalf("accepted=%d want=2", accepted.Load())
			}
			for _, reader := range readers {
				got, _, err := reader.Load(context.Background(), st.ClientID)
				if err != nil || len(got.PendingQueued) != 1 || len(got.Queued) != 2 {
					t.Fatalf("queue divergence: %+v %v", got, err)
				}
			}
			if err := s.AppendQueuedBounded("missing", session.QueuedMsg{}, 3, 1); err == nil {
				t.Fatal("missing session acknowledged a delivery")
			}
		})
	}
}

func TestBoundedEnqueueByteLimit(t *testing.T) {
	for _, backend := range []string{"memory", "bolt", "replicated"} {
		t.Run(backend, func(t *testing.T) {
			s, _ := atomicSessionStores(t, backend)
			// 在线积压与离线消息合并计字节：没有这一条，离线队列能积到
			// 重连时搬不进内存、于是设备永远连不上的程度。
			//
			// 判据刻意不卡边界：两种实现量的分别是存储占用与结构化估算，
			// 同量级但不相等（见 session.CheckQueuedAdmission）。这里用
			// 「在线占一半、再追加超过一半」，任何一种度量下都必须拒绝。
			half := session.MaxQueuedBytes / 2
			st := &session.State{ClientID: "byte-budget", Epoch: 1,
				PendingQueued: []session.QueuedMsg{{Payload: make([]byte, half)}}}
			if err := s.Save(context.Background(), st); err != nil {
				t.Fatal(err)
			}
			if err := s.AppendQueuedBounded(st.ClientID,
				session.QueuedMsg{Payload: make([]byte, half)}, 100, st.Epoch); !errors.Is(err, session.ErrQueuedFull) {
				t.Fatalf("合并字节上限没有生效: %v", err)
			}
			// 小消息仍然进得去：上限拦的是总量，不是每一条。
			if err := s.AppendQueuedBounded(st.ClientID,
				session.QueuedMsg{Payload: []byte{1}}, 100, st.Epoch); err != nil {
				t.Fatalf("小消息被误拒: %v", err)
			}
		})
	}
}

func TestAtomicRejectionsInMixedBatch(t *testing.T) {
	s := NewSessionStore(NewMemKV())
	ctx := context.Background()
	if err := s.Save(ctx, &session.State{ClientID: "full", Epoch: 1, PendingQueued: []session.QueuedMsg{{}}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(ctx, &session.State{ClientID: "changed", Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	empty, _ := session.CheckpointToken(nil)
	cmds := []*sessionCmd{
		{Op: sessionOpEnqueueBounded, ClientID: "full", Epoch: 1, Msg: &session.QueuedMsg{}, QueueLimit: 1},
		{Op: sessionOpResume, ClientID: "changed", State: &session.State{ClientID: "changed", Epoch: 2}, Checkpoint: &empty},
		{Op: sessionOpSave, ClientID: "success", State: &session.State{ClientID: "success", Epoch: 1}},
	}
	batch := &sessionCmd{Op: sessionOpBatch}
	for _, cmd := range cmds {
		raw, err := encodeSessionCmd(cmd)
		if err != nil {
			t.Fatal(err)
		}
		batch.Batch = append(batch.Batch, raw)
	}
	raw, err := encodeSessionCmd(batch)
	if err != nil {
		t.Fatal(err)
	}
	entries := []SessionEntry{{Index: 1, Data: raw}}
	if err := s.ApplySessionBatch(16, entries, func(string) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if entries[0].Result != 3 {
		t.Fatalf("rejection bitmap=%b want=011", entries[0].Result)
	}
	if _, ok, err := s.Load(ctx, "success"); err != nil || !ok {
		t.Fatalf("valid sibling did not commit: %v %v", ok, err)
	}
}

func TestOnlineOfflineAdmissionSharesAtomicLimit(t *testing.T) {
	for _, backend := range []string{"memory", "bolt", "replicated"} {
		t.Run(backend, func(t *testing.T) {
			s, readers := atomicSessionStores(t, backend)
			ctx := context.Background()
			st := &session.State{ClientID: "shared-admission", Epoch: 1, ExpiryInterval: 3600}
			if err := s.Save(ctx, st); err != nil {
				t.Fatal(err)
			}
			online := st.Clone()
			online.Queued = nil
			online.PendingQueued = []session.QueuedMsg{{Topic: "t", QoS: 1, Payload: []byte("online")}}
			start := make(chan struct{})
			results := make(chan error, 2)
			go func() { <-start; results <- s.SaveQueuedBounded(ctx, online, 1) }()
			go func() {
				<-start
				results <- s.AppendQueuedBounded(st.ClientID, session.QueuedMsg{Topic: "t", QoS: 1, Payload: []byte("offline")}, 1, st.Epoch)
			}()
			close(start)
			accepted := 0
			for i := 0; i < 2; i++ {
				err := <-results
				if err == nil {
					accepted++
				} else if !errors.Is(err, session.ErrQueuedFull) {
					t.Fatal(err)
				}
			}
			if accepted != 1 {
				t.Fatalf("accepted=%d want=1", accepted)
			}
			for _, reader := range readers {
				got, _, err := reader.Load(ctx, st.ClientID)
				if err != nil || len(got.PendingQueued)+len(got.Queued) != 1 {
					t.Fatalf("combined limit: %+v %v", got, err)
				}
			}
			// Fence a delayed append across takeover even when there is spare capacity.
			current, _, _ := s.Load(ctx, st.ClientID)
			current.Epoch = 2
			current.Queued = nil
			if err := s.Save(ctx, current); err != nil {
				t.Fatal(err)
			}
			if err := s.AppendQueuedBounded(st.ClientID, session.QueuedMsg{}, 10, 1); err == nil {
				t.Fatal("old-epoch append accepted")
			}
		})
	}
}
