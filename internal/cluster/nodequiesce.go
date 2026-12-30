package cluster

import (
	"context"
	"errors"
	"fmt"
)

// ReadMembers 供退役等权威判定使用，禁止采用启动配置回退或未解析身份。
func (g *TLSGroup) ReadMembers(ctx context.Context) ([]Member, error) {
	grp, ok := g.g().(*dragonGroup)
	if !ok {
		return nil, ErrNotLeader
	}
	members, err := grp.readMembers(ctx, true)
	if err != nil {
		return nil, err
	}
	if len(members) == 0 {
		return nil, errors.New("cluster: empty authoritative membership")
	}
	seen := map[NodeID]bool{}
	for i := range members {
		id := members[i].ID
		if g.resolveMemberIdentity != nil {
			durable, err := g.resolveMemberIdentity(ctx, members[i].replicaID)
			if err != nil {
				return nil, err
			}
			if durable != "" {
				if id != "" && id != durable {
					return nil, errors.New("cluster: cached identity conflicts with committed identity")
				}
				id = durable
			}
		}
		if id == "" {
			// 若复制身份记录也未知，其他节点接纳的成员可能从未向本节点拨过号。
			// 地址来自权威 Raft 成员表，只通过复制 CA 的完整 TLS 握手发现身份。
			conn, err := g.dialPeerContext(ctx, members[i].Addr, "")
			if err != nil {
				return nil, fmt.Errorf("cluster: resolve member %s: %w", members[i].Addr, err)
			}
			peer, peerErr := handshakePeer(conn)
			_ = conn.Close()
			if peerErr != nil {
				return nil, peerErr
			}
			id = NodeID(peer)
		}
		if id == "" || seen[id] {
			return nil, errors.New("cluster: unresolved or duplicate membership identity")
		}
		if err := grp.rememberMemberIdentity(members[i].replicaID, id); err != nil {
			return nil, err
		}
		seen[id] = true
		members[i].ID = id
	}
	return members, nil
}

func (g *TLSGroup) SetNodeQuiesceHandler(fn func(context.Context) error) {
	g.nodeControlMu.Lock()
	g.nodeQuiesce = fn
	g.nodeControlMu.Unlock()
}

// QuiesceNode 只请求排空；接收方必须自行读取复制授权，不能信任远端身份声明。
func (g *TLSGroup) QuiesceNode(ctx context.Context, to NodeID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if to == g.id {
		g.nodeControlMu.RLock()
		fn := g.nodeQuiesce
		g.nodeControlMu.RUnlock()
		if fn == nil {
			return ErrNotMember
		}
		return fn(ctx)
	}
	addr := g.addrOf(to)
	if addr == "" {
		return ErrNotMember
	}
	pc, err := g.dialOwn(to, addr)
	if err != nil {
		return err
	}
	defer pc.close()
	stop := context.AfterFunc(ctx, pc.close)
	defer stop()
	response, err := pc.exchange(&wireMsg{Kind: wireNodeQuiesceKind, From: string(g.id)}, g.reqTO)
	if err != nil {
		return err
	}
	return errFromWire(response)
}
