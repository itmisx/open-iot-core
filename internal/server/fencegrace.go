package server

import (
	"errors"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

var errFenceGracePending = errors.New("server: 等待持久围栏前的服务许可过期")

type fenceObservation struct {
	generation uint64
	started    time.Time
}

// 仅在本轮完成共识屏障、验证持久围栏后调用，并由 retirementMu 串行保护。
// 不保存墙上时间：新进程必须重新等待完整 TTL，不能继承旧协调者的时钟。
// 围栏不可撤销，故同一进程重新当选可以保留该观察；其他节点的围栏不重置它。
type fenceGracePeriod map[cluster.NodeID]fenceObservation

func (p *fenceGracePeriod) elapsed(id cluster.NodeID, generation uint64, now time.Time) bool {
	if id == "" || generation == 0 || now.IsZero() {
		return false
	}
	if *p == nil {
		*p = make(fenceGracePeriod)
	}
	observed, ok := (*p)[id]
	if !ok || observed.generation != generation || now.Before(observed.started) {
		(*p)[id] = fenceObservation{generation: generation, started: now}
		return false
	}
	// 只证明旧授权的时间上界已过，不能证明检查通过后的在途操作排空。
	// 调用方仍须真实排空，或完成独立的数据退役及全接收端围栏确认。
	return now.Sub(observed.started) >= clusterServiceLeaseTTL
}
