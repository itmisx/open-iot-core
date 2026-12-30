package cluster

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sort"
)

// rendezvousPlacement 只生成待提交目标，不能直接替换生效路由。分片和节点
// 的分数不依赖成员数量与遍历顺序；添加节点只会把它选入部分副本集，删除
// 节点只会补齐原来包含它的分片，避免轮转取模造成全量放置抖动。
func rendezvousPlacement(base, count uint64, rf int, members map[NodeID]string) (map[uint64]map[NodeID]string, error) {
	if base <= metaShardID || count == 0 || count > 64 || count > ^uint64(0)-base || len(members) == 0 {
		return nil, errors.New("cluster: 无效的 HRW 分片范围或成员集")
	}
	if rf == 0 {
		rf = len(members)
	}
	if rf < 1 || rf > len(members) {
		return nil, errors.New("cluster: HRW 副本因子超过成员数")
	}
	addresses := make(map[string]bool)
	for node, addr := range members {
		if node == "" || addr == "" || addresses[addr] {
			return nil, errors.New("cluster: HRW 节点或地址为空或重复")
		}
		addresses[addr] = true
	}
	type candidate struct {
		node  NodeID
		score [32]byte
	}
	out := make(map[uint64]map[NodeID]string, count)
	for shard := base; shard < base+count; shard++ {
		candidates := make([]candidate, 0, len(members))
		for node := range members {
			// 固定域与固定宽度分片号隔开节点字节，防止拼接歧义。
			key := append([]byte("openiot-placement-hrw-v1\x00"), make([]byte, 8)...)
			binary.BigEndian.PutUint64(key[len(key)-8:], shard)
			key = append(key, []byte(node)...)
			candidates = append(candidates, candidate{node, sha256.Sum256(key)})
		}
		sort.Slice(candidates, func(i, j int) bool {
			cmp := bytes.Compare(candidates[i].score[:], candidates[j].score[:])
			if cmp == 0 {
				return candidates[i].node < candidates[j].node
			}
			return cmp > 0
		})
		out[shard] = make(map[NodeID]string, rf)
		for _, c := range candidates[:rf] {
			out[shard][c.node] = members[c.node]
		}
	}
	return out, nil
}

func (s PlacementState) PlanMembers(rf int, members map[NodeID]string) (PlacementState, error) {
	desired, err := rendezvousPlacement(s.Base, s.Count, rf, members)
	if err != nil {
		return PlacementState{}, err
	}
	return s.plan(desired)
}
