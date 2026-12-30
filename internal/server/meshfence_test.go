package server

import (
	"errors"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
)

func TestMeshSourceFenceWaitsForAdmittedHandler(t *testing.T) {
	f := &meshSourceFence{}
	called := false
	if err := f.accept("a", func() { called = true }); !errors.Is(err, errMeshNotServing) || called {
		t.Fatal("startup accepted", err)
	}
	f.install(nil, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- f.accept("a", func() { close(entered); <-release }) }()
	<-entered
	installed := make(chan struct{})
	go func() {
		f.install(map[cluster.NodeID]uint64{"a": 1}, map[cluster.NodeID]bool{"b": true})
		close(installed)
	}()
	select {
	case <-installed:
		close(release)
		t.Fatal("installation overtook accepted handler")
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	<-installed
	f.install(nil, nil)
	for _, source := range []cluster.NodeID{"", "a", "b"} {
		if err := f.accept(source, func() { t.Error("denied handler executed") }); !errors.Is(err, errMeshSourceFenced) {
			t.Fatal(source, err)
		}
	}
	if err := f.accept("c", func() { called = true }); err != nil || !called {
		t.Fatal("healthy source refused", err)
	}
}

// 每次续约都会重装一遍同样的拒绝集（TST-381）。它不得等在途处理器：一批帧逐条
// 入离线队列能跑上几秒，而写锁一排队，后来的帧与通告全部停在它后面。
func TestMeshSourceFenceReinstallDoesNotWaitForHandlers(t *testing.T) {
	f := &meshSourceFence{}
	fenced, excluded := map[cluster.NodeID]uint64{"x": 1}, map[cluster.NodeID]bool{"y": true}
	f.install(fenced, excluded)
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- f.accept("a", func() { close(entered); <-release }) }()
	<-entered
	again := make(chan struct{})
	go func() { f.install(fenced, excluded); close(again) }()
	select {
	case <-again:
	case <-time.After(5 * time.Second):
		t.Error("没有新来源的重装仍在等在途处理器")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// 计划退役的节点在离开成员表之前仍可投递，离开之后永久拒绝（CLU-314、TST-381）；
// 被围栏的来源不等成员表，立即拒绝。
func TestMeshFenceWaitsForPlannedNodeToDepart(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) { clusterConfig(t, c, "a") })
	r.start()
	s := r.s
	s.meshFence = &meshSourceFence{}
	s.installMeshFence(shardLayoutsRecord{
		ExcludedNodes: map[cluster.NodeID]bool{"a": true, "gone": true},
		FencedNodes:   map[cluster.NodeID]uint64{"dead": 1},
	})
	for source, want := range map[cluster.NodeID]bool{"a": true, "gone": false, "dead": false} {
		if err := s.meshFence.accept(source, func() {}); (err == nil) != want {
			t.Errorf("来源 %s: %v", source, err)
		}
	}
}
