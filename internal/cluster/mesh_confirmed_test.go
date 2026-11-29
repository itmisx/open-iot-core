package cluster

import (
	"context"
	"testing"
	"time"
)

// TestForwardDoesNotWaitForRemoteAcceptance 钉住「QoS 1/2 的跨节点转发也走
// 按对端的异步队列」。
//
// 这条是一次回归判据而不是新特性：2026-11-29 曾有一版让 QoS≥1 同步等对端
// 接受，而按对端异步合批正是 CLU-139 把跨节点零丢弃上限从 6 万抬到 13 万
// 条/秒的那一步（CLAUDE.md §6.19）。同步等待还会让一个慢节点阻塞它后面
// 所有对端——Forward 的注释写着「慢节点不会阻塞健康节点」，而那一版把这
// 句话变成了假的。
//
// 判据是**时间**：send 一直卡着，Forward 仍须立刻返回。
func TestForwardDoesNotWaitForRemoteAcceptance(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	transport := newMeshTransport(nil, "a", func(NodeID, MeshPayload) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return nil
	})
	// 两个 defer 的顺序是有意的：Close 会 wg.Wait() 等对端 worker 退出，
	// 而 worker 卡在 <-release 上。release 必须先放开。
	defer transport.Close()
	defer close(release)

	done := make(chan error, 1)
	go func() {
		done <- transport.Forward(context.Background(), []NodeID{"b"},
			[]Frame{{QoS: 1, Topic: "reliable"}})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("QoS 1 入队失败: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("QoS 1 的 Forward 在等对端应答：按对端异步队列被改回同步了")
	}
	// 帧确实交给了对端的 worker，只是不等它。
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("帧没有被交给对端 worker")
	}
}
