package cluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sort"

	"github.com/lni/dragonboat/v4"
)

// replicaMigration 是一份不可变的迁移意图，不是进度检查点。调用方须先把
// 它提交到元数据日志，并保证一次只推进一个版本（CLU-202、CLU-207）。
// 每轮都重新读取 Raft 成员表；响应丢失或控制器重启不需要补偿性回滚。
//
// 这里只迁移存储副本，不修改业务路由、布局文件或清理本地数据。宿主还须
// 确认路由、本地退役与元数据收敛，不能把此处的 complete 当作扩缩容完成。
type replicaMigration struct {
	Generation uint64            `json:"generation"`
	Shard      uint64            `json:"shard"`
	From       map[uint64]string `json:"from"`
	To         map[uint64]string `json:"to"`
	// 废弃目标未必已加入 Raft；仍须留下墓碑以拒绝迟到的加入/提升。
	Abandoned map[uint64]string `json:"abandoned,omitempty"`
}

type replicaMigrationStep string

const (
	migrationAdd      replicaMigrationStep = "add-non-voting"
	migrationCatchUp  replicaMigrationStep = "catch-up"
	migrationPromote  replicaMigrationStep = "promote"
	migrationHandoff  replicaMigrationStep = "handoff"
	migrationRemove   replicaMigrationStep = "remove"
	migrationComplete replicaMigrationStep = "complete"
)

type replicaMigrationProgress struct {
	Step    replicaMigrationStep
	Replica uint64
	// 成员计数来自本轮线性一致读取，不根据刚发出的变更乐观加减。
	Voters    int
	NonVoting int
}

var errMigrationHandoff = errors.New("cluster: 分片路由交接尚未确认，保留旧副本")

// replicaMigrationRaft 把状态机与传输分开，以便故障用例能在「提交后丢响应」
// 这个精确位置中断。Barrier 必须在指定副本上完成线性一致读，不能用 leader
// 自己的 applied index 或「对端有心跳」替代。成员变更必须启用有序配置检查。
type replicaMigrationRaft interface {
	Membership(context.Context, uint64) (*dragonboat.Membership, error)
	AddNonVoting(context.Context, uint64, uint64, string, uint64) error
	Promote(context.Context, uint64, uint64, string, uint64) error
	Remove(context.Context, uint64, uint64, uint64) error
	Barrier(context.Context, uint64, uint64) error
}

// migrationHandoffCheck 在每次删副本之前重新验证：目标布局已经提交，所有可能
// 使用旧路由的服务节点都已切换。不能缓存上次成功；布局变化或节点重启可能
// 使旧证据失效。nil 一律拒绝删除。该回调不能改变迁移意图。
type migrationHandoffCheck func(context.Context, replicaMigration) error

func (p replicaMigration) validate() error {
	if p.Generation == 0 || p.Shard <= metaShardID || len(p.From) == 0 || len(p.To) == 0 {
		return errors.New("cluster: 迁移须含非零版本、数据分片和非空的新旧副本集")
	}
	for id := range p.Abandoned {
		if _, exists := p.From[id]; exists {
			return errors.New("cluster: 废弃目标不能同时是原布局副本")
		}
		if _, exists := p.To[id]; exists {
			return errors.New("cluster: 废弃目标不能同时是保留副本")
		}
	}
	addresses := make(map[string]uint64)
	for _, members := range []map[uint64]string{p.From, p.To, p.Abandoned} {
		for id, addr := range members {
			if id == 0 || addr == "" {
				return errors.New("cluster: 迁移副本号和地址不得为空")
			}
			if old, ok := addresses[addr]; ok && old != id {
				return fmt.Errorf("cluster: 同一分片的地址 %q 对应多个副本号", addr)
			}
			addresses[addr] = id
			if old, ok := p.From[id]; ok && old != addr {
				return fmt.Errorf("cluster: 副本 %d 的地址不可随迁移改变", id)
			}
		}
	}
	return nil
}

func (p replicaMigration) checkMembership(m *dragonboat.Membership) error {
	if m == nil || len(m.Nodes) == 0 || len(m.Witnesses) != 0 || m.ConfigChangeID == 0 {
		return errors.New("cluster: 迁移要求有效的非 witness 数据副本成员表")
	}
	for id := range p.To {
		if _, removed := m.Removed[id]; removed {
			return fmt.Errorf("cluster: 分片 %d 的副本 %d 已永久移除，须分配新副本号", p.Shard, id)
		}
	}
	for _, actual := range []map[uint64]string{m.Nodes, m.NonVotings} {
		for id, addr := range actual {
			expected, ok := p.From[id]
			if !ok {
				expected, ok = p.To[id]
			}
			if !ok {
				expected, ok = p.Abandoned[id]
			}
			if _, removed := m.Removed[id]; removed {
				return fmt.Errorf("cluster: 副本 %d 同时存在于成员表与墓碑", id)
			}
			if !ok || expected != addr {
				return fmt.Errorf("cluster: 分片 %d 副本 %d 不属于本次迁移或地址不符", p.Shard, id)
			}
		}
	}
	for id := range m.NonVotings {
		if _, target := p.To[id]; !target && p.Abandoned[id] == "" {
			return fmt.Errorf("cluster: 旧副本 %d 意外成为非投票成员", id)
		}
		if _, ok := m.Nodes[id]; ok {
			return fmt.Errorf("cluster: 副本 %d 同时属于投票与非投票成员", id)
		}
	}
	return nil
}

func sortedReplicaIDs(m map[uint64]string) []uint64 {
	ids := make([]uint64, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// stepReplicaMigration 每轮至多提交一次成员变更。超时后的下一轮仍从成员
// 表开始；既不盲目重放上次操作，也不删除已成功加入的副本来「回滚」。
// 所有增补完成后才允许收缩，防止中间布局降低原有数据的副本数。
func stepReplicaMigration(ctx context.Context, p replicaMigration, raft replicaMigrationRaft, handoff migrationHandoffCheck) (replicaMigrationProgress, error) {
	var progress replicaMigrationProgress
	if err := p.validate(); err != nil {
		return progress, err
	}
	if err := ctx.Err(); err != nil {
		return progress, err
	}
	m, err := raft.Membership(ctx, p.Shard)
	if err != nil {
		return progress, err
	}
	if err := p.checkMembership(m); err != nil {
		return progress, err
	}
	progress.Voters, progress.NonVoting = len(m.Nodes), len(m.NonVotings)
	for _, id := range sortedReplicaIDs(p.To) {
		if _, ok := m.Nodes[id]; ok {
			continue
		}
		progress.Replica = id
		if _, ok := m.NonVotings[id]; !ok {
			progress.Step = migrationAdd
			return progress, raft.AddNonVoting(ctx, p.Shard, id, p.To[id], m.ConfigChangeID)
		}
		progress.Step = migrationCatchUp
		if err := raft.Barrier(ctx, p.Shard, id); err != nil {
			return progress, err
		}
		// Barrier 期间成员表可能已变。提交时携带本轮读取的 config index，
		// 交给 Raft 拒绝过期变更，下一轮重新读取，不能传 0 绕过检查。
		progress.Step = migrationPromote
		return progress, raft.Promote(ctx, p.Shard, id, p.To[id], m.ConfigChangeID)
	}
	// 不仅清理实际投票成员：废弃 learner 和从未加入的已分配 ID 也必须
	// 经同样的交接授权写入 Removed，成员表中暂时缺席不能充当完成证据。
	retiring := maps.Clone(m.Nodes)
	for id, addr := range p.Abandoned {
		if _, removed := m.Removed[id]; !removed {
			retiring[id] = addr
		}
	}
	for _, id := range sortedReplicaIDs(retiring) {
		if _, keep := p.To[id]; keep {
			continue
		}
		progress.Step, progress.Replica = migrationHandoff, id
		if handoff == nil {
			return progress, errMigrationHandoff
		}
		// 先验证剩余全部副本，不能用「曾成功提升」证明它们现在仍可用。
		for _, target := range sortedReplicaIDs(p.To) {
			if err := raft.Barrier(ctx, p.Shard, target); err != nil {
				return progress, err
			}
		}
		if err := handoff(ctx, p); err != nil {
			return progress, err
		}
		if err := ctx.Err(); err != nil {
			return progress, err
		}
		progress.Step = migrationRemove
		return progress, raft.Remove(ctx, p.Shard, id, m.ConfigChangeID)
	}
	// 成员表相同仍不表示本地物化数据已经追平；完成前逐个读屏障。
	progress.Step = migrationCatchUp
	for _, id := range sortedReplicaIDs(p.To) {
		progress.Replica = id
		if err := raft.Barrier(ctx, p.Shard, id); err != nil {
			return progress, err
		}
	}
	// 完成没有成员变更请求替我们做版本检查。读屏障期间若配置已变，
	// 不能把先前读到的布局作为完成证据交给控制面。
	current, err := raft.Membership(ctx, p.Shard)
	if err != nil {
		return progress, err
	}
	if err := p.checkMembership(current); err != nil {
		return progress, err
	}
	if current.ConfigChangeID != m.ConfigChangeID {
		return progress, dragonboat.ErrRejected
	}
	progress.Step, progress.Replica = migrationComplete, 0
	return progress, nil
}

// dragonReplicaMigration 只绑定 Raft 原语，不偷偷更新 ShardGroup.placement。
// probe 由宿主在目标副本执行 SyncRead；未来跨节点接线也须保持这个语义。
// 其 NodeHost 上的分片必须以 OrderedConfigChange=true 启动。
type dragonReplicaMigration struct {
	nh    *dragonboat.NodeHost
	probe func(context.Context, uint64, uint64) error
}

func (d dragonReplicaMigration) Membership(ctx context.Context, shard uint64) (*dragonboat.Membership, error) {
	ctx, cancel := context.WithTimeout(ctx, placementTaskTimeout)
	defer cancel()
	return syncMembership(ctx, d.nh, shard)
}

func (d dragonReplicaMigration) AddNonVoting(ctx context.Context, shard, replica uint64, addr string, index uint64) error {
	ctx, cancel := context.WithTimeout(ctx, placementTaskTimeout)
	defer cancel()
	return d.nh.SyncRequestAddNonVoting(ctx, shard, replica, addr, index)
}

func (d dragonReplicaMigration) Promote(ctx context.Context, shard, replica uint64, addr string, index uint64) error {
	ctx, cancel := context.WithTimeout(ctx, placementTaskTimeout)
	defer cancel()
	return d.nh.SyncRequestAddReplica(ctx, shard, replica, addr, index)
}

func (d dragonReplicaMigration) Remove(ctx context.Context, shard, replica, index uint64) error {
	ctx, cancel := context.WithTimeout(ctx, placementTaskTimeout)
	defer cancel()
	return d.nh.SyncRequestDeleteReplica(ctx, shard, replica, index)
}

func (d dragonReplicaMigration) Barrier(ctx context.Context, shard, replica uint64) error {
	if d.probe == nil {
		return errors.New("cluster: 迁移缺少目标副本读屏障")
	}
	return d.probe(ctx, shard, replica)
}
