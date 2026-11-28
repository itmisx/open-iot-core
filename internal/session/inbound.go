package session

import "github.com/itmisx/open-iot-core/internal/cluster"

// 入站 QoS 2 与出站在途使用独立的 Packet ID 空间。所有访问经运行时锁，
// 使接管快照不会与读协程处理 PUBLISH/PUBREL 发生切片竞态。
func (r *Runtime) HasInbound(id uint16) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, held := range r.state.InboundUnacked {
		if held == id {
			return true
		}
	}
	return false
}

// AddInbound 登记一条入站未确认的 QoS 2 报文标识。
//
// added 报告这一次是否真的新增。调用方要为每条记录占一份入站额度
// （QTA-020），而额度必须与记录一一对应：重复登记返回 added=false，
// 调用方据此不占第二份——否则 PUBREL 只归还一份，差额永远挂着。
func (r *Runtime) AddInbound(e cluster.Epoch, id uint16) (added bool, err error) {
	if err := r.state.CheckEpoch(e); err != nil {
		return false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, held := range r.state.InboundUnacked {
		if held == id {
			return false, nil
		}
	}
	r.state.InboundUnacked = append(r.state.InboundUnacked, id)
	return true, nil
}

func (r *Runtime) RemoveInbound(e cluster.Epoch, id uint16) bool {
	if r.state.CheckEpoch(e) != nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, held := range r.state.InboundUnacked {
		if held == id {
			r.state.InboundUnacked = append(r.state.InboundUnacked[:i], r.state.InboundUnacked[i+1:]...)
			return true
		}
	}
	return false
}

func (r *Runtime) InboundSnapshot() []uint16 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint16(nil), r.state.InboundUnacked...)
}

func (r *Runtime) ReplaceInbound(e cluster.Epoch, ids []uint16) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.InboundUnacked = ids
	return nil
}
