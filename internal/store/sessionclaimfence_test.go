package store

import (
	"errors"
	"testing"
	"time"
)

func TestSessionClaimFenceSerializesGrantAndApply(t *testing.T) {
	kv := NewMemKV()
	defer kv.Close()
	s := NewSessionStore(kv)
	entered, release := make(chan struct{}), make(chan struct{})
	granted := make(chan error, 1)
	go func() {
		granted <- s.WithSessionSource(16, "a", func() error { close(entered); <-release; return nil })
	}()
	<-entered
	raw, err := EncodeSessionSourceFence("a", 1)
	if err != nil {
		t.Fatal(err)
	}
	applied := make(chan error, 1)
	go func() { _, err := s.ApplySessionCmd(16, 1, raw, func(string) bool { return true }); applied <- err }()
	select {
	case err := <-applied:
		close(release)
		t.Fatalf("fence overtook active grant: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	if err := <-granted; err != nil {
		t.Fatal(err)
	}
	if err := <-applied; err != nil {
		t.Fatal(err)
	}
	called := false
	if err := s.WithSessionSource(16, "a", func() error { called = true; return nil }); !errors.Is(err, errSessionSourceFenced) || called {
		t.Fatal("fenced grant ran", called, err)
	}
	if err := s.WithSessionSource(16, "b", func() error { called = true; return nil }); err != nil || !called {
		t.Fatal("healthy grant refused", err)
	}
	if err := s.WithSessionSource(16, "", func() error { t.Fatal("empty origin granted"); return nil }); err == nil {
		t.Fatal("missing origin accepted")
	}
}

type pausedSessionWriteKV struct {
	KV
	entered chan struct{}
	release chan struct{}
}

func (k *pausedSessionWriteKV) InTx(sync bool, fn func(Tx) error) error {
	close(k.entered)
	<-k.release
	return k.KV.InTx(sync, fn)
}

func TestSessionClaimDoesNotWaitForOrdinaryWrite(t *testing.T) {
	kv := &pausedSessionWriteKV{KV: NewMemKV(), entered: make(chan struct{}), release: make(chan struct{})}
	defer kv.Close()
	s := NewSessionStore(kv)
	raw, err := encodeSessionCmd(&sessionCmd{Op: sessionOpDelete, ClientID: "pending", Source: "a"})
	if err != nil {
		t.Fatal(err)
	}
	written := make(chan error, 1)
	go func() { _, err := s.ApplySessionCmd(16, 1, raw, func(string) bool { return true }); written <- err }()
	<-kv.entered
	granted := make(chan error, 1)
	go func() { granted <- s.WithSessionSource(16, "a", func() error { return nil }) }()
	select {
	case err := <-granted:
		if err != nil {
			close(kv.release)
			<-written
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		close(kv.release)
		<-written
		<-granted
		t.Fatal("ordinary pending write blocked Claim")
	}
	close(kv.release)
	if err := <-written; err != nil {
		t.Fatal(err)
	}
}
