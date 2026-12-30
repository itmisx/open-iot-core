package server

import (
	"context"
	"testing"
	"time"
)

// 有进展就紧接着推进，没有进展必须退回空闲间隔：只验前者的话，对端不可达时
// 变成每 50 毫秒一轮的空转控制流量也照样全绿（CLU-323）。
func TestControlPacerSpeedsUpOnProgressAndBacksOffWithout(t *testing.T) {
	var p controlPacer
	round := func(layout, routing, advance string) time.Duration {
		p.begin([]byte(layout))
		p.observe("session/true", routing)
		p.observe("session/false", advance)
		p.end(true)
		return p.delay
	}
	if d := round("v1", "wait", "add"); d != controlActiveInterval {
		t.Fatalf("新布局之后的间隔 = %s", d)
	}
	want := controlActiveInterval
	for i := 0; i < 10; i++ {
		want = min(want*2, controlIdleInterval)
		if d := round("v1", "wait", "add"); d != want {
			t.Fatalf("第 %d 轮无进展的间隔 = %s，期望 %s", i, d, want)
		}
	}
	if want != controlIdleInterval {
		t.Fatal("没有退回空闲间隔")
	}
	if d := round("v1", "wait", "promote"); d != controlActiveInterval {
		t.Fatalf("副本前进一步之后的间隔 = %s", d)
	}
	round("v1", "wait", "promote")
	if d := round("v2", "wait", "promote"); d != controlActiveInterval {
		t.Fatalf("布局变化之后的间隔 = %s", d)
	}
	p.end(false)
	if p.delay != controlIdleInterval {
		t.Fatalf("无事可做时的间隔 = %s", p.delay)
	}
}

func TestControlPacerWaitWakesOnLayoutChangeAndCancel(t *testing.T) {
	var p controlPacer
	p.begin([]byte("v1"))
	p.end(false)
	started := time.Now()
	if !p.wait(context.Background(), func() ([]byte, error) { return []byte("v1"), nil }) {
		t.Fatal("未取消却返回停止")
	}
	if elapsed := time.Since(started); elapsed < controlIdleInterval {
		t.Fatalf("布局没变却在 %s 后提前醒来", elapsed)
	}
	// 判据是「早于空闲间隔」，留足负载下的余量。
	p.delay = time.Hour
	woke := make(chan bool, 1)
	go func() { woke <- p.wait(context.Background(), func() ([]byte, error) { return []byte("v2"), nil }) }()
	select {
	case ok := <-woke:
		if !ok {
			t.Fatal("布局变化被当成取消")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("布局变化没有唤醒循环")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if p.wait(ctx, func() ([]byte, error) { return []byte("v1"), nil }) {
		t.Fatal("取消之后仍继续")
	}
}
