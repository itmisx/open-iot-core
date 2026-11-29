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

// AddPendingInbound 在同一个临界区里记下「这个标识已被接受」与「恢复投递
// 所需的那份负载」。
//
// 两件事必须一起成立：只记标识的话，快照会把一条**还没投出去**的消息当成
// 已完成，恢复之后它永久消失；只记负载的话去重表拦不住重发。
func (r *Runtime) AddPendingInbound(e cluster.Epoch, id uint16, m QueuedMsg) (bool, error) {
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
	r.state.InboundPending = append(r.state.InboundPending, InboundPublish{
		PacketID: id, Message: cloneQueued([]QueuedMsg{m})[0],
	})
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
			r.clearPendingInbound(id)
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

// AdoptInbound 从同一份一致的运行时快照里接过 QoS 2 的去重表与未完成的投递。
//
// 整份替换而不是合并：空的未完成集合**也要**覆盖过去，否则 CONNECT 时从
// 存储加载进来的那些旧记录会复活，重发时又投一遍。
// 与 AdoptQueued 一样，调用方须把两个运行时之间的交接串行化。
func (r *Runtime) AdoptInbound(e cluster.Epoch, prev *Runtime) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	if r == prev {
		return nil
	}
	prev.mu.Lock()
	defer prev.mu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.InboundUnacked = append([]uint16(nil), prev.state.InboundUnacked...)
	r.state.InboundPending = nil
	for _, p := range prev.state.InboundPending {
		p.Message = cloneQueued([]QueuedMsg{p.Message})[0]
		r.state.InboundPending = append(r.state.InboundPending, p)
	}
	return nil
}

func (r *Runtime) SetPendingInbound(e cluster.Epoch, id uint16, m QueuedMsg) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clearPendingInbound(id)
	r.state.InboundPending = append(r.state.InboundPending, InboundPublish{PacketID: id, Message: cloneQueued([]QueuedMsg{m})[0]})
	return nil
}
func (r *Runtime) PendingInbound(id uint16) (QueuedMsg, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.state.InboundPending {
		if p.PacketID == id {
			return cloneQueued([]QueuedMsg{p.Message})[0], true
		}
	}
	return QueuedMsg{}, false
}
func (r *Runtime) CompleteInbound(e cluster.Epoch, id uint16) {
	if r.state.CheckEpoch(e) != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clearPendingInbound(id)
}
func (r *Runtime) clearPendingInbound(id uint16) {
	for i, p := range r.state.InboundPending {
		if p.PacketID == id {
			copy(r.state.InboundPending[i:], r.state.InboundPending[i+1:])
			r.state.InboundPending[len(r.state.InboundPending)-1] = InboundPublish{}
			r.state.InboundPending = r.state.InboundPending[:len(r.state.InboundPending)-1]
			return
		}
	}
}
