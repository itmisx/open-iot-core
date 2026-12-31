package broker

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/mqtt/topic"
	"github.com/itmisx/open-iot-core/internal/router"
	"github.com/itmisx/open-iot-core/internal/session"
)

/*
设备换节点重连期间的定向补转（CLU-327）。

发布节点按**发布那一刻**的兴趣表决定把消息发给谁。帧还在路上时设备换到别的
节点重连，旧接入节点会发现会话已不归自己：它不能入队（会话在别处在线），而
新接入节点从没收到过这一帧。两边都不认领，消息就没了，而发布者早已拿到 PUBACK。

所以由旧接入节点把它转交给会话记录里的新归属，只转一次。旧接入节点上的订阅
在设备搬走之后会一直留着，因此「会话不归我」是稳态，不能见到就转：
  - 新归属不在原帧的接收名单里：它没有这条消息，转；
  - 在名单里：它多半已经自己投过，只有帧早于设备的路由就位时才漏投。时刻由
    新归属核对（它才知道路由何时就位），旧节点只负责不让稳态流量也走这一趟。
*/

const (
	// relayClockSlackMs 是上面那个时刻比较的余量，盖住节点间的时钟偏差与恢复耗时。
	// 时钟在这里只用来去重、不用来排序（契约 08）：偏大多收一份重复，QoS 1 允许。
	relayClockSlackMs = 5000
	// maxRelaySeen 只是给内存一个上界。清空的代价是多转几条，由新归属去重。
	maxRelaySeen = 1 << 16

	// 入队被拒而本地看不出队列满，多半是本地副本还没应用那次改了 epoch 的写入。
	// 等它追平才知道会话去了哪里；上限很短，因为这里占着投递协程。
	staleSessionRetries = 10
	staleSessionWait    = 10 * time.Millisecond
	// maxEnqueueAttempts 是一条消息入队途中容许会话换代的次数。
	maxEnqueueAttempts = 3
)

// movedSession 是一次投递里发现的、已在别的节点上线的会话。
type movedSession struct {
	clientID string
	owner    cluster.NodeID
	epoch    cluster.Epoch
}

// relaySeen 记下本节点第一次看见某个会话搬走的时刻，见 relayMoved。
type relaySeen struct {
	mu sync.Mutex
	at map[string]relaySeenAt
}

type relaySeenAt struct {
	epoch cluster.Epoch
	ms    int64
}

func (s *relaySeen) first(m movedSession, now int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.at[m.clientID]; ok && cur.epoch == m.epoch {
		return cur.ms
	}
	if s.at == nil || len(s.at) >= maxRelaySeen {
		s.at = make(map[string]relaySeenAt)
	}
	s.at[m.clientID] = relaySeenAt{epoch: m.epoch, ms: now}
	return now
}

// frameReached 报告原帧是否已经发给过 node。发布节点自己也算：它在本地投过。
func frameReached(f *cluster.Frame, node cluster.NodeID) bool {
	return f.Origin == node || slices.Contains(f.SentTo, node)
}

// sentTo 给出要写进帧里的接收名单。只发给一个节点时留空：收到的那个就是全部，
// 而这是最常见的情形，不必让每条消息多带一段。
func sentTo(remote []cluster.NodeID) []cluster.NodeID {
	if len(remote) < 2 {
		return nil
	}
	return remote
}

// relayMoved 把一帧转交给已经搬走的会话，返回转出去的份数。
func (b *Broker) relayMoved(moved []movedSession, f cluster.Frame) int {
	// 没有发布时刻的帧来自旧版本节点，它也没带接收名单：无从判断对方有没有，
	// 照转会让每条消息都重复一份。
	if b.opt.Mesh == nil || f.PublishedUnixMs == 0 {
		return 0
	}
	n := 0
	for i, m := range moved {
		// 同一设备的几条重叠订阅只转一帧，由新归属按它的订阅展开。
		if slices.ContainsFunc(moved[:i], func(o movedSession) bool { return o.clientID == m.clientID }) {
			continue
		}
		if frameReached(&f, m.owner) &&
			f.PublishedUnixMs > b.relaySeen.first(m, b.opt.Now())+relayClockSlackMs {
			continue
		}
		f.Targets = []string{m.clientID}
		if err := b.opt.Mesh.Forward(context.Background(),
			[]cluster.NodeID{m.owner}, []cluster.Frame{f}); err != nil {
			b.opt.Bus.Emit(&events.Event{
				Kind: events.KindCluster,
				Cluster: events.ClusterFields{
					Member: m.owner, Role: "mesh",
					Detail: "向新接入节点补转失败: " + err.Error(),
				},
			})
			continue
		}
		n++
	}
	return n
}

// deliverRelayed 投递一帧补转来的消息。它不再往外转：一次补转之后设备又换了节点
// 的话这一条仍会丢，但不会有帧在节点之间来回弹。
func (b *Broker) deliverRelayed(f *cluster.Frame, msg *router.Message, tr *deliveryTrace) {
	for _, clientID := range f.Targets {
		// 路由就位之后发布、又发给过本节点的，正常那条路已经投过。
		if c := b.lookup(clientID); c != nil && frameReached(f, b.opt.Node) {
			if at := c.retryState().routesAtMs.Load(); at != 0 && f.PublishedUnixMs > at+relayClockSlackMs {
				continue
			}
		}
		// 订阅以会话记录为准，不看转发方的：设备可能是清空会话重连的，那时旧接入
		// 节点上的订阅已经是孤儿。
		st, ok, err := b.opt.Sessions.Load(context.Background(), clientID)
		if err != nil && !b.serviceAllowed() {
			tr.refuse()
		}
		if err != nil || !ok {
			continue
		}
		for _, sub := range st.Subscriptions {
			if sub.Share != "" || !topic.Match([]byte(sub.Filter), []byte(msg.Topic), b.opt.Limits) {
				continue
			}
			b.deliverOrTrack(router.SubRef{
				ClientID: clientID, ID: sub.ID, QoS: sub.QoS, NoLocal: sub.NoLocal,
				RetainAsPub: sub.RetainAsPub, RetainHandling: sub.RetainHandling,
			}, msg, tr)
		}
	}
}

// reloadAfterReject 在入队被拒之后判断是不是 epoch 变了。返回真表示会话已是新的
// 一代、值得重判；假表示队列确实满了。
func (b *Broker) reloadAfterReject(st *session.State, limit int, msg session.QueuedMsg) bool {
	for range staleSessionRetries {
		cur, ok, err := b.opt.Sessions.Load(context.Background(), st.ClientID)
		if err != nil || !ok {
			return false
		}
		if cur.Epoch != st.Epoch {
			return true
		}
		if session.CheckQueuedLimit(limit, cur.Queued, cur.PendingQueued, []session.QueuedMsg{msg}) != nil {
			return false
		}
		time.Sleep(staleSessionWait)
	}
	return false
}
