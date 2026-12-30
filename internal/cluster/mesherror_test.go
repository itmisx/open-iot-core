package cluster

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestMeshHandlerRefusalReturnedOverTLS(t *testing.T) {
	groups, _ := newTLSPair(t)
	groups["b"].SetMeshHandlerWithError(func(from NodeID, _ MeshPayload) error {
		if from != "a" {
			t.Errorf("wrong authenticated source: %s", from)
		}
		return errors.New("mesh source fenced")
	})
	if err := groups["a"].SendMesh("b", MeshPayload{Filters: []string{"late/#"}}); err == nil || !strings.Contains(err.Error(), "mesh source fenced") {
		t.Fatal("refusal lost", err)
	}
	groups["b"].SetMeshHandler(nil)
	if err := groups["a"].SendMesh("b", MeshPayload{Filters: []string{"late/#"}}); err == nil {
		t.Fatal("missing handler accepted")
	}
}

// 空的兴趣快照到了对端仍要看得出"带了，而且是空的"（CLU-316、TST-381）。
// 只断言内存里的结构没有用：丢掉这层区别的是 gob，不是调用方。
func TestEmptyInterestSnapshotSurvivesTheWire(t *testing.T) {
	groups, _ := newTLSPair(t)
	got := make(chan MeshPayload, 1)
	groups["b"].SetMeshHandler(func(_ NodeID, p MeshPayload) { got <- p })
	if err := groups["a"].SendMesh("b", MeshPayload{InterestSnapshot: true, Backlog: 3}); err != nil {
		t.Fatal(err)
	}
	select {
	case p := <-got:
		if !p.InterestSnapshot || p.Backlog != 3 {
			t.Fatalf("空快照与「没带」分不开: %+v", p)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("空快照被当成空消息丢掉了")
	}
}
