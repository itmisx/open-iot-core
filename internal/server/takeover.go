package server

import (
	"context"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// 会话接管的跨节点通知（CLU-081）。
//
// 它是「最终一致的互斥」：窗口是一次 mesh 往返，而不是零。严格的零窗口
// 要求连接时等一次共识（epoch 由 leader 统一发放），而设备上下线是高频
// 事件——把它放进复制日志会让日志被连接流量撑爆，也会让连接路径上多一次
// RPC，而契约 05 刚好禁止这件事。

// broadcastTakeover 把一次接管排进待广播队列。
//
// 它在**连接路径**上被调用，所以只入队不阻塞：队列满就丢并记一条
// （契约 05 禁止连接路径等网络，而丢一条通知的后果是那一个 clientId
// 的互斥窗口变长，不是正确性问题——围栏本身是最终一致的）。
func (s *Server) broadcastTakeover(clientID string) {
	if s.takeovers == nil || clientID == "" {
		return
	}
	select {
	case s.takeovers <- clientID:
	default:
		s.log.Warn("接管通知队列已满，丢弃一条", "clientId", clientID)
	}
}

// runTakeovers 把排队的接管通知批量广播出去。
//
// 批量而不是一条一发：接管在设备大面积重连时是突发的，一条一个
// 往返会把 mesh 打满。
func (s *Server) runTakeovers(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case first, ok := <-s.takeovers:
			if !ok {
				return
			}
			batch := []string{first}
			// 把此刻队列里已有的一起带走，不等新的。
			for drained := false; !drained; {
				select {
				case next := <-s.takeovers:
					batch = append(batch, next)
				default:
					drained = true
				}
			}
			if s.repl == nil {
				continue
			}
			p := cluster.MeshPayload{Evict: batch}
			for _, peer := range s.repl.Peers() {
				if err := s.repl.SendMesh(peer, p); err != nil {
					s.log.Debug("接管通知发送失败", "对端", string(peer), "错误", err.Error())
				}
			}
		}
	}
}
