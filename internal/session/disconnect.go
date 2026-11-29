package session

import "github.com/itmisx/open-iot-core/internal/cluster"

// ApplyDisconnect 在运行时的锁下改断开相关的字段，与检查点快照互斥。
// expiry 为 nil 表示沿用握手时协商的那个值。
func (r *Runtime) ApplyDisconnect(e cluster.Epoch, expiry *uint32, discardWill bool) error {
	if err := r.state.CheckEpoch(e); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if expiry != nil {
		r.state.ExpiryInterval = *expiry
	}
	if discardWill {
		r.state.HasWill = false
	}
	return nil
}

// TakeWill 把遗嘱记成「已了结」并返回一份独占的副本，连同**同一份快照里**
// 的会话过期间隔（延迟发送要用它，两者必须同时取，否则会读到半旧半新）。
//
// 遗嘱至多发一次，而 close 与 handleDisconnect 是两个入口——把这件事记在
// 状态里，两条路径就不可能叠加成两条遗嘱。发布必须在释放锁之后。
func (r *Runtime) TakeWill(e cluster.Epoch) (WillMsg, uint32, bool) {
	if r.state.CheckEpoch(e) != nil {
		return WillMsg{}, 0, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.state.HasWill {
		return WillMsg{}, 0, false
	}
	r.state.HasWill = false
	w := r.state.Will
	w.Payload = cloneBytes(w.Payload)
	w.Props = cloneBytes(w.Props)
	return w, r.state.ExpiryInterval, true
}
