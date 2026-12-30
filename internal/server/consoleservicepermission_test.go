package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/broker"
)

func TestConsoleQueuedMessageDeniedAfterPermissionExpires(t *testing.T) {
	r := newAdminRig(t, nil)
	r.start()
	tap, err := r.s.brk.OpenTap()
	if err != nil {
		t.Fatal(err)
	}
	defer tap.Close()
	if err = tap.Subscribe("permit/#", 1); err != nil {
		t.Fatal(err)
	}
	if err = r.s.brk.PublishConsole(context.Background(), broker.ConsolePublish{Topic: "permit/queued", Payload: []byte("private")}); err != nil {
		t.Fatal(err)
	}
	lease, err := newServiceLease(time.Second, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	attempt := lease.begin()
	if !lease.confirm(attempt) {
		t.Fatal("许可确认失败")
	}
	lease.revoke()
	a := &adminServer{s: &Server{servicePermit: lease, brk: r.s.brk}}
	writer, reader := net.Pipe()
	defer writer.Close()
	defer reader.Close()
	ws := &consoleWS{conn: writer, rw: bufio.NewReadWriter(bufio.NewReader(writer), bufio.NewWriter(writer))}
	done := make(chan struct{})
	go func() { defer close(done); a.writeConsoleMessages(ws, tap) }()
	_ = reader.SetReadDeadline(time.Now().Add(time.Second))
	var b [1]byte
	n, err := reader.Read(b[:])
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("失效许可仍写出或未关闭: n=%d err=%v", n, err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("输出协程未退出")
	}
	select {
	case <-tap.Done():
	default:
		t.Fatal("订阅未清理")
	}
}
