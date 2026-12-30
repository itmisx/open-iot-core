package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
)

// ShardLayout 是复制元数据中的已生效布局。Generation 与编码版本分开：
// 后续迁移只能提交下一代布局，不能通过更改启动参数重算既有分片。
// 第一阶段仅接受初始布局；动态切换要与逐分片生命周期和路由交接一起开放。
type ShardLayout struct {
	Version    int               `json:"version"`
	Generation uint64            `json:"generation"`
	Base       uint64            `json:"base"`
	Count      uint64            `json:"count"`
	RF         int               `json:"rf"`
	Replicas   map[NodeID]uint64 `json:"replicas"`
	Peers      map[NodeID]string `json:"peers"`
}

func (l ShardLayout) Validate() error {
	if l.Version != 1 || l.Generation != 1 || l.Base <= metaShardID || l.Count == 0 || l.Count > 64 || l.Count > ^uint64(0)-l.Base {
		return errors.New("cluster: 不支持的分片布局版本、代数或区间")
	}
	if len(l.Replicas) != len(l.Peers) {
		return errors.New("cluster: 布局节点与地址集合不同")
	}
	addresses := make(map[string]bool)
	for node, id := range l.Replicas {
		addr := l.Peers[node]
		if node == "" || id == 0 || addr == "" || addresses[addr] {
			return errors.New("cluster: 布局节点、副本号或地址无效或重复")
		}
		addresses[addr] = true
	}
	_, err := newShardPlacement(l.Base, l.Replicas, l.Count, l.RF)
	return err
}

// InitialShardLayout 从既有布局守卫验证播种输入，调用方只在日志中没有布局
// 时使用。不能先写本地文件再争抢播种，否则失败节点会留下另一份真相。
func InitialShardLayout(dir, name string, base, count uint64, rf int, replicas map[NodeID]uint64, peers map[NodeID]string) (ShardLayout, error) {
	if base == 0 {
		base = shardSessionBase
	}
	if count == 0 {
		count = defaultSessionShards
	}
	l := ShardLayout{Version: 1, Generation: 1, Base: base, Count: count, RF: rf, Replicas: maps.Clone(replicas), Peers: maps.Clone(peers)}
	if err := l.Validate(); err != nil {
		return ShardLayout{}, err
	}
	if name == "" || filepath.Base(name) != name {
		return ShardLayout{}, errors.New("cluster: 无效的布局守卫文件名")
	}
	raw, err := os.ReadFile(filepath.Join(dir, name))
	if os.IsNotExist(err) {
		return l, nil
	}
	if err != nil {
		return ShardLayout{}, err
	}
	var old sessionLayoutRecord
	if err := json.Unmarshal(raw, &old); err != nil {
		return ShardLayout{}, err
	}
	want, _ := json.Marshal(makeSessionLayout(count, rf, replicas))
	got, _ := json.Marshal(old)
	if string(want) != string(got) {
		return ShardLayout{}, errors.New("cluster: 播种输入与既有分片布局不符，拒绝覆盖")
	}
	return l, nil
}

func (l ShardLayout) options(opt ShardOptions, self NodeID) (ShardOptions, bool, error) {
	if err := l.Validate(); err != nil {
		return opt, false, err
	}
	base, count := opt.Base, opt.Count
	if base == 0 {
		base = shardSessionBase
	}
	if count == 0 {
		count = defaultSessionShards
	}
	if base != l.Base || count != l.Count || opt.ReplicationFactor != l.RF {
		return opt, false, errors.New("cluster: 配置中的分片区间或副本因子与复制布局不符")
	}
	local := opt.Replicas[self]
	for node, id := range l.Replicas {
		if node != self && id == local {
			return opt, false, errors.New("cluster: 本节点副本号与复制布局中的其他节点冲突")
		}
	}
	if id, ok := l.Replicas[self]; ok && (id != local || opt.Peers[self] != l.Peers[self]) {
		return opt, false, fmt.Errorf("cluster: 本节点 %q 身份或地址与复制布局不符", self)
	}
	_, admitted := l.Replicas[self]
	opt.Replicas, opt.Peers = maps.Clone(l.Replicas), maps.Clone(l.Peers)
	return opt, admitted, nil
}
