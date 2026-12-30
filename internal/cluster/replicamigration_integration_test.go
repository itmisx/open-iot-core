package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
	sm "github.com/lni/dragonboat/v4/statemachine"
)

// 此装置把状态与 applied index 一起写盘。重启时重新打开文件，不能沿用
// testFSM 的内存来冒充「崩溃后恢复」，快照也必须包含那份已提交前缀。
type migrationDiskState struct {
	Index  uint64
	Values []string
}

type migrationDiskFSM struct {
	mu    sync.Mutex
	path  string
	state migrationDiskState
}

func openMigrationFSM(t *testing.T, path string) *migrationDiskFSM {
	t.Helper()
	f := &migrationDiskFSM{path: path}
	if raw, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(raw, &f.state); err != nil {
			t.Fatal(err)
		}
	} else if !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return f
}

func (f *migrationDiskFSM) persist() error {
	raw, err := json.Marshal(f.state)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(f.path+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = file.Write(raw); err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(f.path+".tmp", f.path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(f.path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (f *migrationDiskFSM) machine() *metaMachine {
	return &metaMachine{
		appliedIndex: func() uint64 { f.mu.Lock(); defer f.mu.Unlock(); return f.state.Index },
		apply: func(index uint64, raw []byte) (uint64, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			if index <= f.state.Index {
				return 0, nil
			}
			f.state.Index = index
			f.state.Values = append(f.state.Values, string(raw))
			return 0, f.persist()
		},
		snapshotTo: func(w io.Writer) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			return json.NewEncoder(w).Encode(f.state)
		},
		restoreFrom: func(r io.Reader) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			if err := json.NewDecoder(r).Decode(&f.state); err != nil {
				return err
			}
			return f.persist()
		},
	}
}

func (f *migrationDiskFSM) values() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.state.Values...)
}

func TestReplicaMigrationRealRaftRestartAndLeaderFailure(t *testing.T) {
	ids := []NodeID{"a", "b", "c", "d"}
	groups, addrs := newTLSCluster(t, ids)
	replicas := replicasOf(addrs)
	const shard = uint64(90)
	nhs := make(map[uint64]*dragonboat.NodeHost)
	fsms := make(map[uint64]*migrationDiskFSM)
	paths := make(map[uint64]string)
	initial := map[uint64]string{}
	for _, id := range ids {
		replica := replicas[id]
		nhs[replica] = groups[id].g().(*dragonGroup).nh
		paths[replica] = filepath.Join(t.TempDir(), "state.json")
		if id != "d" {
			initial[replica] = addrs[id]
		}
	}
	start := func(replica uint64, nonVoting bool) {
		t.Helper()
		members := initial
		if nonVoting {
			members = nil
		}
		deadline := time.Now().Add(15 * time.Second)
		for {
			err := nhs[replica].StartOnDiskReplica(members, nonVoting,
				func(uint64, uint64) sm.IOnDiskStateMachine {
					// 工厂只在旧副本完全卸载后才会调用；此时再打开磁盘，
					// 避免读取仍在收尾的旧状态机。
					fsm := openMigrationFSM(t, paths[replica])
					fsms[replica] = fsm
					return fsm.machine()
				}, shardReplicaConfig(nhs[replica], shard, replica, nonVoting))
			if err == nil {
				return
			}
			if !errors.Is(err, dragonboat.ErrShardAlreadyExist) || time.Now().After(deadline) {
				t.Fatal(err)
			}
			// StopReplica 只发出停止请求；执行引擎完全卸载前不得重开。
			time.Sleep(20 * time.Millisecond)
		}
	}
	for replica := range initial {
		start(replica, false)
	}
	waitLeaderReplica := func(exclude uint64) uint64 {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			for replica := range nhs {
				if replica == exclude {
					continue
				}
				leader, _, ok, err := nhs[replica].GetLeaderID(shard)
				if err == nil && ok && leader != exclude && leader == replica {
					return leader
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("没有选出数据分片 leader")
		return 0
	}
	leaving := waitLeaderReplica(0)
	newReplica := replicas["d"]
	to := maps.Clone(initial)
	delete(to, leaving)
	to[newReplica] = addrs["d"]
	p := replicaMigration{Generation: 1, Shard: shard, From: initial, To: to,
		Abandoned: map[uint64]string{97: freeAddr(t), 98: freeAddr(t), 99: freeAddr(t)}}
	// 意图保存后每轮重新解码，控制器不保留操作进度。
	intent, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	coordinator := leaving
	probe := func(ctx context.Context, shard, replica uint64) error {
		_, err := nhs[replica].SyncRead(ctx, shard, barrierQuery{})
		return err
	}
	waitProbe := func(replica uint64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		for {
			// 刚启动时 ReadIndex 可能在尚未获知 leader 前被丢弃。这次
			// 只读请求超时不代表状态分叉；在总期限内重新发起读屏障。
			attempt, stop := context.WithTimeout(ctx, time.Second)
			err := probe(attempt, shard, replica)
			stop()
			if err == nil {
				return
			}
			if !errors.Is(err, dragonboat.ErrShardNotReady) && !errors.Is(err, dragonboat.ErrRejected) &&
				!errors.Is(err, dragonboat.ErrTimeout) && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	step := func(timeout time.Duration, handoff migrationHandoffCheck) (replicaMigrationProgress, error) {
		t.Helper()
		var restored replicaMigration
		if err := json.Unmarshal(intent, &restored); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		return stepReplicaMigration(ctx, restored, dragonReplicaMigration{nh: nhs[coordinator], probe: probe}, handoff)
	}
	var expected []string
	write := func(value string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := nhs[coordinator].SyncPropose(ctx, nhs[coordinator].GetNoOPSession(shard), []byte(value)); err != nil {
			t.Fatal(err)
		}
		expected = append(expected, value)
	}
	for i := 0; i < 8; i++ {
		write(fmt.Sprintf("before-%d", i))
	}
	// 同时保留已加入但未启动的废弃 learner、从未加入的身份，以及已有墓碑。
	addCtx, addCancel := context.WithTimeout(context.Background(), 10*time.Second)
	membership, err := readTombstoneMembership(addCtx, nhs[coordinator], shard)
	if err == nil {
		err = nhs[coordinator].SyncRequestAddNonVoting(addCtx, shard, 97, p.Abandoned[97], membership.ConfigChangeID)
	}
	addCancel()
	if err != nil {
		t.Fatal(err)
	}
	const abandonedReplica = uint64(99)
	tombstoneUnstartedReplica(t, nhs[coordinator], shard, abandonedReplica)
	assertReplicaTombstone(t, nhs[coordinator], shard, abandonedReplica)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	before, err := nhs[coordinator].SyncGetShardMembership(ctx, shard)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	got, err := step(10*time.Second, nil)
	if err != nil || got.Step != migrationAdd {
		t.Fatal(got, err)
	}
	// 用生产的分片配置验证版本守卫确实接进了 Raft，不只在 fake 里成立。
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	err = nhs[coordinator].SyncRequestAddReplica(ctx, shard, newReplica, addrs["d"], before.ConfigChangeID)
	cancel()
	if !errors.Is(err, dragonboat.ErrRejected) {
		t.Fatalf("过期的提升请求应被拒绝: %v", err)
	}
	// 尚未启动的目标不能参与多数派，也不能完成迁移。
	got, err = step(time.Second, nil)
	if err == nil || got.Step != migrationCatchUp {
		t.Fatal(got, err)
	}
	start(newReplica, true)
	write("during-copy")
	waitProbe(newReplica)
	got, err = step(15*time.Second, nil)
	if err != nil || got.Step != migrationPromote {
		t.Fatal(got, err)
	}
	got, err = step(10*time.Second, nil)
	if !errors.Is(err, errMigrationHandoff) || got.Step != migrationHandoff {
		t.Fatal(got, err)
	}
	// 提升成功后停掉新副本，重新从磁盘打开，重建控制器再继续。
	if err := nhs[newReplica].StopReplica(shard, newReplica); err != nil {
		t.Fatal(err)
	}
	start(newReplica, true)
	waitProbe(newReplica)
	assertReplicaTombstone(t, nhs[newReplica], shard, abandonedReplica)
	if !reflect.DeepEqual(fsms[newReplica].values(), expected) {
		t.Fatalf("重启后数据=%v want=%v", fsms[newReplica].values(), expected)
	}
	// 非礼貌停掉原 leader，使用其余副本选出的新 leader 继续退役。
	if err := nhs[leaving].StopReplica(shard, leaving); err != nil {
		t.Fatal(err)
	}
	coordinator = waitLeaderReplica(leaving)
	assertReplicaTombstone(t, nhs[coordinator], shard, abandonedReplica)
	write("after-leader-failure")
	permit := func(context.Context, replicaMigration) error { return nil }
	got, err = step(15*time.Second, permit)
	if err != nil || got.Step != migrationRemove || got.Replica != leaving {
		t.Fatal(got, err)
	}
	for _, abandoned := range []uint64{97, 98} {
		got, err = step(15*time.Second, permit)
		if err != nil || got.Step != migrationRemove || got.Replica != abandoned {
			t.Fatal("废弃目标未逐一写入墓碑", got, err)
		}
		assertReplicaTombstone(t, nhs[coordinator], shard, abandoned)
	}
	got, err = step(15*time.Second, permit)
	if err != nil || got.Step != migrationComplete {
		t.Fatal(got, err)
	}
	write("after-resize")
	ctx, cancel = context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for replica := range to {
		if err := probe(ctx, shard, replica); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(fsms[replica].values(), expected) {
			t.Fatalf("副本 %d 数据=%v want=%v", replica, fsms[replica].values(), expected)
		}
	}
	m, err := nhs[coordinator].SyncGetShardMembership(ctx, shard)
	if err != nil || !maps.Equal(m.Nodes, to) || len(m.NonVotings) != 0 {
		t.Fatalf("成员=%+v err=%v", m, err)
	}
	if _, ok := m.Removed[leaving]; !ok {
		t.Fatal("被移除副本没有留下禁止复用标记")
	}
	// 同一主机缩容后重新扩入：重新解码分配状态，必须换新副本身份，
	// 并从空物化目录追赶，而不能把旧副本的 applied index 带进新日志。
	state := PlacementState{Version: 1, Generation: 2, Base: shard, Count: 1,
		Current:   map[uint64]map[NodeID]PlacementReplica{shard: {}},
		HighWater: map[uint64]uint64{shard: 0}}
	desired := map[uint64]map[NodeID]string{shard: {}}
	for node, id := range replicas {
		if id > state.HighWater[shard] {
			state.HighWater[shard] = id
		}
		desired[shard][node] = addrs[node]
		if addr, ok := to[id]; ok {
			state.Current[shard][node] = PlacementReplica{id, addr}
		}
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatal(err)
	}
	state, err = state.plan(desired)
	if err != nil {
		t.Fatal(err)
	}
	plans, err := state.migrations()
	if err != nil || len(plans) != 1 {
		t.Fatal(plans, err)
	}
	intent, err = json.Marshal(plans[0])
	if err != nil {
		t.Fatal(err)
	}
	var rejoining uint64
	for id := range plans[0].To {
		if _, exists := to[id]; !exists {
			rejoining = id
		}
	}
	if rejoining == 0 || rejoining == leaving {
		t.Fatal("未给重新加入的副本分配新身份")
	}
	nhs[rejoining] = nhs[leaving]
	paths[rejoining] = filepath.Join(t.TempDir(), "rejoined.json")
	got, err = step(15*time.Second, permit)
	if err != nil || got.Step != migrationAdd {
		t.Fatal(got, err)
	}
	start(rejoining, true)
	waitProbe(rejoining)
	got, err = step(15*time.Second, permit)
	if err != nil || got.Step != migrationPromote {
		t.Fatal(got, err)
	}
	got, err = step(15*time.Second, permit)
	if err != nil || got.Step != migrationComplete {
		t.Fatal(got, err)
	}
	write("after-rejoin")
	waitProbe(rejoining)
	if !reflect.DeepEqual(fsms[rejoining].values(), expected) {
		t.Fatalf("重新加入的数据=%v want=%v", fsms[rejoining].values(), expected)
	}
}
