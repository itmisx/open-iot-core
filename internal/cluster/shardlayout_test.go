package cluster

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func layoutFixture() ShardLayout {
	return ShardLayout{Version: 1, Generation: 1, Base: 16, Count: 4, RF: 0,
		Replicas: map[NodeID]uint64{"a": 1, "b": 2, "c": 3}, Peers: map[NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1"}}
}

func TestShardLayoutUsesReplicatedPlacementForSparseJoinConfig(t *testing.T) {
	l := layoutFixture()
	opt := ShardOptions{Count: 4, Replicas: map[NodeID]uint64{"b": 2}, Peers: map[NodeID]string{"b": "b:1"}}
	got, admitted, err := l.options(opt, "b")
	if err != nil || !admitted || !reflect.DeepEqual(got.Replicas, l.Replicas) || !reflect.DeepEqual(got.Peers, l.Peers) {
		t.Fatal(got, admitted, err)
	}
	got.Replicas["a"] = 10
	if l.Replicas["a"] != 1 {
		t.Fatal("布局映射被调用者修改")
	}
	opt.Replicas, opt.Peers = map[NodeID]uint64{"d": 4}, map[NodeID]string{"d": "d:1"}
	_, admitted, err = l.options(opt, "d")
	if err != nil || admitted {
		t.Fatal(admitted, err)
	}
	if (&ShardGroup{awaitingPlacement: true}).Ready() {
		t.Fatal("未分配节点就绪")
	}
	opt.Replicas["d"] = 2
	if _, _, err = l.options(opt, "d"); err == nil {
		t.Fatal("副本号碰撞未拒绝")
	}
}

func TestInitialShardLayoutChecksExistingGuardWithoutWriting(t *testing.T) {
	l := layoutFixture()
	dir := t.TempDir()
	got, err := InitialShardLayout(dir, sessionLayoutName, l.Base, l.Count, l.RF, l.Replicas, l.Peers)
	if err != nil || !reflect.DeepEqual(got, l) {
		t.Fatal(got, err)
	}
	if _, err := os.Stat(filepath.Join(dir, sessionLayoutName)); !os.IsNotExist(err) {
		t.Fatal("播种前不应写布局文件")
	}
	raw, _ := json.Marshal(makeSessionLayout(l.Count, l.RF, l.Replicas))
	path := filepath.Join(dir, sessionLayoutName)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := InitialShardLayout(dir, sessionLayoutName, l.Base, l.Count, l.RF, l.Replicas, l.Peers); err != nil {
		t.Fatal(err)
	}
	if _, err := InitialShardLayout(dir, sessionLayoutName, l.Base, l.Count+1, l.RF, l.Replicas, l.Peers); err == nil {
		t.Fatal("接受了不一致的旧布局")
	}
	if err := os.WriteFile(path, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := InitialShardLayout(dir, sessionLayoutName, l.Base, l.Count, l.RF, l.Replicas, l.Peers); err == nil {
		t.Fatal("接受损坏布局")
	}
}

func TestShardLayoutRejectsInvalidIdentityAndShape(t *testing.T) {
	for name, alter := range map[string]func(*ShardLayout){
		"版本": func(l *ShardLayout) { l.Version = 2 }, "代数": func(l *ShardLayout) { l.Generation = 2 },
		"元数据区间": func(l *ShardLayout) { l.Base = 1 }, "零分片": func(l *ShardLayout) { l.Count = 0 },
		"溢出": func(l *ShardLayout) { l.Count = ^uint64(0) }, "副本因子": func(l *ShardLayout) { l.RF = 4 },
		"重复副本": func(l *ShardLayout) { l.Replicas["b"] = 1 }, "空ID": func(l *ShardLayout) { l.Replicas["b"] = 0 },
		"重复地址": func(l *ShardLayout) { l.Peers["b"] = "a:1" }, "缺地址": func(l *ShardLayout) { delete(l.Peers, "b") },
	} {
		t.Run(name, func(t *testing.T) {
			l := layoutFixture()
			alter(&l)
			if l.Validate() == nil {
				t.Fatal("未拒绝非法布局")
			}
		})
	}
	l := layoutFixture()
	for _, opt := range []ShardOptions{
		{Count: 5}, {Count: 4, ReplicationFactor: 3}, {Base: 2, Count: 4},
		{Count: 4, Replicas: map[NodeID]uint64{"b": 9}, Peers: map[NodeID]string{"b": "b:1"}},
		{Count: 4, Replicas: map[NodeID]uint64{"b": 2}, Peers: map[NodeID]string{"b": "wrong"}},
	} {
		if _, _, err := l.options(opt, "b"); err == nil {
			t.Fatal("未拒绝启动配置冲突")
		}
	}
}
