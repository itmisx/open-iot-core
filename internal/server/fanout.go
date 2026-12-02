package server

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/itmisx/open-iot-core/internal/broker"
	"github.com/itmisx/open-iot-core/internal/cluster"
)

// Admin 面的扇出查询（CLU-086 至 CLU-089，契约 12）。
//
// 连接是**本地**状态：每个节点只知道连在自己身上的那些，而控制台要的是
// 整个集群的一页。于是这里按节点扇出、按节点游标合并。
//
// 单个节点失败标记为 partial 而不是整体失败：一个节点在重启期间让控制台
// 的连接页整页报错，比少列那个节点的连接更糟。

// runLocalQuery 在本节点执行一次扇出查询。
//
// 行以字节返回：传输层不认识任何具体查询的行类型（见 cluster 的
// wireResp.Rows），那样它才不必随每个新查询改一次。
func (s *Server) runLocalQuery(kind string, params map[string]string, cursor string, limit int) ([][]byte, string, error) {
	switch kind {
	case queryKindConns:
		conns, next := s.brk.ListConns(broker.ConnQuery{
			ClientIDPrefix: params["prefix"],
			Thing:          params["thing"],
			After:          cursor,
			Limit:          limit,
		})
		rows := make([][]byte, 0, len(conns))
		for _, c := range conns {
			raw, err := json.Marshal(c)
			if err != nil {
				return nil, "", err
			}
			rows = append(rows, raw)
		}
		return rows, next, nil
	default:
		return nil, "", fmt.Errorf("server: 不认识的查询 %q", kind)
	}
}

// queryKindConns 是"列出在线连接"这个查询的名字。
const queryKindConns = "conns"

// fanoutTargets 算出这一页该问哪些节点（ARCH-040）。
//
// 首页问所有节点；续页**只问游标里还有位置的那些**。差别不是优化：
// 一个上一页已经读完的节点在续页里没有游标，若仍然去问它，它会从自己
// 的头部重新列一遍——于是同一批连接在第二页又出现一次。这类重复在
// 聚合分页里很难被看出来，因为每个节点各自都是对的。
func fanoutTargets(all []cluster.NodeID, cursor map[cluster.NodeID]string, first bool) []cluster.NodeID {
	if first {
		return all
	}
	out := make([]cluster.NodeID, 0, len(all))
	for _, node := range all {
		if cur, ok := cursor[node]; ok && cur != "" {
			out = append(out, node)
		}
	}
	return out
}

// fanoutConns 跨节点列出在线连接。
//
// 三条约束来自 PRD：
//
//   - 游标编码每个节点各自的位置（ARCH-040）。单一 offset 下合并分页
//     无法正确推进：各节点行数不同，按全局偏移翻页会跳过某些节点的行、
//     重复另一些。
//   - 单节点失败是**部分失败**而不是整体失败（ARCH-041）：运维工具在
//     故障时必须仍然可用，那正是最需要它的时刻。
//   - 本节点也走同一条路径，只是不绕网络。
func (s *Server) fanoutConns(ctx context.Context, params map[string]string, after string, limit int) (
	conns []broker.ConnSnapshot, next string, partial []string, err error,
) {
	cursor, err := cluster.DecodeCursor(after)
	if err != nil {
		return nil, "", nil, err
	}
	all := append([]cluster.NodeID{cluster.NodeID(s.mf.NodeID)}, s.repl.Peers()...)
	targets := fanoutTargets(all, cursor, after == "")
	if len(targets) == 0 {
		return nil, "", nil, nil
	}
	results, err := s.mesh.Query(ctx, targets, cluster.AdminQuery{
		Kind: queryKindConns, Params: params, Cursor: cursor, Limit: limit,
	})
	if err != nil {
		return nil, "", nil, err
	}

	conns, nextPer, partial, err := mergeConnResults(results, cursor)
	if err != nil {
		return nil, "", nil, err
	}
	next, err = cluster.EncodeCursor(nextPer)
	if err != nil {
		return nil, "", nil, err
	}
	return conns, next, partial, nil
}

// mergeConnResults 把各节点的结果并成一页（ARCH-041）。
//
// 两条规则值得单独说：
//
//   - 失败的节点记进 partial 而不是让整次查询失败。运维工具在故障时
//     必须仍然可用，那正是最需要它的时刻。
//   - 失败的节点**保留它原来的游标**。清掉的话下一页会从它的头部重新
//     读，于是同一批连接出现两次——而每个节点各自都是对的，这种重复
//     在聚合分页里很难被看出来。
func mergeConnResults(results []cluster.AdminResult, cursor map[cluster.NodeID]string) (
	[]broker.ConnSnapshot, map[cluster.NodeID]string, []string, error,
) {
	var conns []broker.ConnSnapshot
	var partial []string
	nextPer := map[cluster.NodeID]string{}
	for _, res := range results {
		if res.Err != nil {
			partial = append(partial, string(res.Node))
			if cur, ok := cursor[res.Node]; ok && cur != "" {
				nextPer[res.Node] = cur
			}
			continue
		}
		for _, item := range res.Items {
			raw, ok := item.([]byte)
			if !ok {
				return nil, nil, nil, fmt.Errorf("server: %s 返回的行不是字节", res.Node)
			}
			var snap broker.ConnSnapshot
			if derr := json.Unmarshal(raw, &snap); derr != nil {
				return nil, nil, nil, fmt.Errorf("server: 解析 %s 的连接行失败: %w", res.Node, derr)
			}
			conns = append(conns, snap)
		}
		if res.NextCursor != "" {
			nextPer[res.Node] = res.NextCursor
		}
	}
	// 顺序确定：各节点并发返回，不排序的话同一份数据每次的页内顺序都不同，
	// 而分页的下一页是按 clientId 续读的。
	sort.Slice(conns, func(i, j int) bool { return conns[i].ClientID < conns[j].ClientID })
	sort.Strings(partial)
	return conns, nextPer, partial, nil
}

// ---------- 成员变更（CLU-090 至 CLU-095） ----------
