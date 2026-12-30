package server

import (
	"errors"
	"strings"
	"sync"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

var errMeshSourceFenced = errors.New("server: mesh source fenced")

// 与上面分开：这一种说明**接收方**还没开始服务，而不是发送方被拒。拒绝集与
// 服务许可在同一步里建立，所以它同时意味着该节点上不可能有设备在发布，通告
// 送不到它不算漏（见 runGossip）。
var errMeshNotServing = errors.New("server: mesh authority not loaded")

// Installation waits for admitted handlers to finish before acknowledging the
// new local fence view. It does not claim to retract already queued socket data.
// No disk or network access occurs on mesh ingress.
type meshSourceFence struct {
	mu     sync.RWMutex
	ready  bool
	denied map[cluster.NodeID]bool
}

func (f *meshSourceFence) install(fenced map[cluster.NodeID]uint64, excluded map[cluster.NodeID]bool) {
	// 没有新来源就不取写锁。每次续约都会走到这里，而接收处理器全程持读锁：
	// 一批要逐条入离线队列的帧能跑上几秒，等写锁期间后来的帧、通告与归属请求
	// 全部排在它后面，续约自己也跟着停住，拖过期限就把整个节点的设备断开。
	// 已在拒绝集里的来源不需要再等一次：装它的那次已经等过在途处理器了。
	if f.installed(fenced, excluded) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.denied == nil {
		f.denied = make(map[cluster.NodeID]bool)
	}
	// Identity bans are permanent, including if a later local snapshot is older.
	for node, generation := range fenced {
		if generation != 0 {
			f.denied[node] = true
		}
	}
	for node, denied := range excluded {
		if denied {
			f.denied[node] = true
		}
	}
	f.ready = true
}

func (f *meshSourceFence) installed(fenced map[cluster.NodeID]uint64, excluded map[cluster.NodeID]bool) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	for node, generation := range fenced {
		if generation != 0 && !f.denied[node] {
			return false
		}
	}
	for node, denied := range excluded {
		if denied && !f.denied[node] {
			return false
		}
	}
	return f.ready
}

func (f *meshSourceFence) accept(source cluster.NodeID, apply func()) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if !f.ready {
		return errMeshNotServing
	}
	if source == "" || f.denied[source] {
		return errMeshSourceFenced
	}
	apply()
	return nil
}

// installMeshFence 安装来源拒绝集。被围栏的来源立即拒绝；**计划退役**的来源
// 要等它离开成员表才拒绝（CLU-314）。
//
// 排除记录写下的那一刻，退役节点上的设备还连着：此时就拒收它的帧，那段时间
// 设备发出的 QoS 1 已经拿到 PUBACK 却到不了别的节点上的订阅者，随后断开时
// 发布的遗嘱也一样。它仍受多数派授权，与失联后被围栏的节点不是一回事。
func (s *Server) installMeshFence(record shardLayoutsRecord) {
	if s.meshFence.installed(record.FencedNodes, record.ExcludedNodes) {
		return
	}
	present := make(map[cluster.NodeID]bool)
	for _, m := range s.repl.Members() {
		if m.ID == "" || strings.HasPrefix(string(m.ID), "replica-") {
			// 有成员的身份还没解析出来，无从断言退役节点已经不在。
			present = nil
			break
		}
		present[m.ID] = true
	}
	departed := make(map[cluster.NodeID]bool)
	if len(present) != 0 {
		for node, excluded := range record.ExcludedNodes {
			departed[node] = excluded && !present[node]
		}
	}
	s.meshFence.install(record.FencedNodes, departed)
}
