package cluster

import (
	"context"
	"encoding/gob"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestGracefulDrainPreservesAcceptedResponse(t *testing.T) {
	groups, _ := newTLSPair(t)
	a, b := groups["a"], groups["b"]
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	b.SetShadowHandlers(func(raw []byte) ([]byte, error) {
		close(entered)
		<-release
		return raw, nil
	}, nil)
	result := make(chan error, 1)
	go func() {
		raw, err := a.ForwardShadowWrite("b", []byte("committed"))
		if err == nil && string(raw) != "committed" {
			err = errors.New("response changed")
		}
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("request not accepted")
	}
	drained := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	go func() { drained <- b.DrainGracefully(ctx) }()
	select {
	case err := <-drained:
		t.Fatalf("drain returned before accepted response: %v", err)
	case err := <-result:
		t.Fatalf("accepted response interrupted: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	unblock()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if err := <-drained; err != nil {
		t.Fatal(err)
	}
	if _, err := a.ForwardShadowWrite("b", []byte("next")); !errors.Is(err, ErrDraining) {
		t.Fatalf("new write: %v", err)
	}
}

func TestGracefulDrainTimeoutKeepsRequestAccounted(t *testing.T) {
	g := &TLSGroup{}
	if !g.beginOwnRequest() {
		t.Fatal("request rejected before drain")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.DrainGracefully(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if g.beginOwnRequest() {
		t.Fatal("drain admitted another request")
	}
	g.finishOwnRequest()
	if err := g.DrainGracefully(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// 关闭时还在握手的连接，不得在关闭之后活下来（CLU-317）。
//
// 它活下来的样子很隐蔽：已关闭的实例对每个请求都明确回 ErrDraining，对端把
// 这当成一次正常应答、把连接放回池里，于是同一地址上重启好的新实例永远收不到
// 这个对端的通告，而两侧的空闲超时都因为一直有请求而不触发。
func TestCloseRejectsConnectionStillInIntake(t *testing.T) {
	groups, _ := newTLSPair(t)
	a, b := groups["a"], groups["b"]
	conn, err := a.dialPeerContext(context.Background(), a.addrOf("b"), "b")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// 让服务端接起这条连接、停在等分流标记那一步：还没登记，清扫扫不到它。
	time.Sleep(100 * time.Millisecond)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	_, _ = conn.Write([]byte{markOwn}) // 写失败同样说明连接已经断了。
	pc := &peerConn{c: conn, enc: gob.NewEncoder(conn), dec: gob.NewDecoder(conn)}
	resp, err := pc.exchange(&wireMsg{Kind: wireMesh, From: "a", Mesh: &MeshPayload{InterestSnapshot: true}}, 2*time.Second)
	if err == nil {
		t.Fatalf("已关闭的实例仍在应答: %+v", resp)
	}
	var timeout interface{ Timeout() bool }
	if errors.As(err, &timeout) && timeout.Timeout() {
		t.Fatalf("连接没有被关闭，只是不回话: %v", err)
	}
}
