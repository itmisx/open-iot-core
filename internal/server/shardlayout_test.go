package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/node"
	"github.com/itmisx/open-iot-core/internal/store"
)

func layoutServer(t *testing.T, kv store.KV, shared metaStore) *Server {
	t.Helper()
	cfg := config.Default()
	cfg.Node.Mode = config.ModeBootstrap
	cfg.Cluster.Replication.SessionShards = 4
	cfg.Cluster.Replication.ShadowShards = 0
	if shared == nil {
		shared = meta.NewLocalStore(meta.LocalOptions{Cold: kv, InTransaction: func(fn func(meta.Transaction) error) error {
			return kv.InTx(true, func(tx store.Tx) error { return fn(tx) })
		}})
		t.Cleanup(func() { _ = shared.Close() })
	}
	return &Server{cfg: cfg, kv: kv, store: shared, replDir: t.TempDir(),
		replPeers: map[cluster.NodeID]string{"a": "a:1", "b": "b:1", "c": "c:1"},
		ready:     node.NewReadiness(compShards)}
}

func TestShardLayoutsSeedAtomicallyAndJoinReadsAuthority(t *testing.T) {
	kv := store.NewMemKV()
	a := layoutServer(t, kv, nil)
	b := layoutServer(t, kv, a.store)
	// 两个 bootstrap 请求携带不同初始配置，同时进入同一状态机。
	b.replPeers = map[cluster.NodeID]string{"x": "x:1", "y": "y:1", "z": "z:1"}
	replicas := []map[cluster.NodeID]uint64{{"a": 1, "b": 2, "c": 3}, {"x": 4, "y": 5, "z": 6}}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i, s := range []*Server{a, b} {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- s.loadShardLayouts(context.Background(), replicas[i]) }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(a.shardLayouts, b.shardLayouts) {
		t.Fatal("播种竞争产生了两份布局")
	}
	stored, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	join := layoutServer(t, kv, a.store)
	join.cfg.Node.Mode = config.ModeJoin
	join.replPeers = map[cluster.NodeID]string{"d": "d:1"}
	if err := join.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"d": 7}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(join.shardLayouts, a.shardLayouts) {
		t.Fatal("join 用自己的配置重算了布局")
	}
	after, _ := kv.Get(shardLayoutKey)
	if !bytes.Equal(stored, after) {
		t.Fatal("读取布局时覆盖了权威记录")
	}
}

func TestShardLayoutsJoinNeverSeedsAndCancellationWorks(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	s.cfg.Node.Mode = config.ModeJoin
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.loadShardLayouts(ctx, map[cluster.NodeID]uint64{"d": 4}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := kv.Get(shardLayoutKey); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("join 播种了自身配置", err)
	}
}

func TestShardLayoutsRejectCorruptAuthorityAndShadowMismatch(t *testing.T) {
	for _, raw := range []string{
		`{`, `{"version":2}`, `{"version":1,"groups":{}}`,
		`{"version":1,"groups":{"session":null}}`,
	} {
		s := layoutServer(t, store.NewMemKV(), nil)
		if err := s.kv.Set(shardLayoutKey, []byte(raw), true); err != nil {
			t.Fatal(err)
		}
		if err := s.loadShardLayouts(context.Background(), nil); err == nil {
			t.Fatal("损坏布局未拒绝", raw)
		}
	}
	s := layoutServer(t, store.NewMemKV(), nil)
	replicas := map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}
	if err := s.loadShardLayouts(context.Background(), replicas); err != nil {
		t.Fatal(err)
	}
	s.cfg.Cluster.Replication.ShadowShards = 2
	if err := s.loadShardLayouts(context.Background(), replicas); err == nil {
		t.Fatal("影子开关冲突未拒绝")
	}
}

func TestShardLayoutsDecodeRejectsWrongNamespace(t *testing.T) {
	s := layoutServer(t, store.NewMemKV(), nil)
	replicas := map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}
	for _, mutate := range []func(map[string]*cluster.ShardLayout){
		func(m map[string]*cluster.ShardLayout) { m["unknown"] = m["session"] },
		func(m map[string]*cluster.ShardLayout) { m["session"].Base = 2 },
		func(m map[string]*cluster.ShardLayout) {
			v := *m["session"]
			v.Base = 2
			v.Count = 15
			m["shadow"] = &v
		},
		func(m map[string]*cluster.ShardLayout) { m["session"].Generation = 2 },
	} {
		raw, err := s.initialShardLayouts(replicas)
		if err != nil {
			t.Fatal(err)
		}
		var record shardLayoutsRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			t.Fatal(err)
		}
		mutate(record.Groups)
		raw, err = json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := decodeShardLayouts(raw); err == nil {
			t.Fatal("接受了错误命名空间", string(raw))
		}
	}
}

func TestShardLayoutsSurviveRealRaftRestart(t *testing.T) {
	r := newTestRig(t, func(cfg *config.Config) { clusterConfig(t, cfg, "n1"); cfg.Cluster.Replication.ShadowShards = 2 })
	r.start()
	raw, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	layouts, err := decodeShardLayouts(raw)
	if err != nil {
		t.Fatal(err)
	}
	if layouts["shadow"] == nil || r.s.shards == nil || r.s.shadowShards.Load() == nil {
		t.Fatal("两类分片未按复制布局装配")
	}
	for _, group := range []string{"session", "shadow"} {
		state, err := r.s.readPlacementState(context.Background(), group)
		if err != nil || state.Generation != 1 {
			t.Fatal("权威状态读取失败", group, state, err)
		}
	}
	wantRev := r.s.store.View().Revision()
	r.stop()
	again := &testRig{t: t, cfg: r.cfg, dd: r.dd, mf: r.mf}
	again.start()
	got, err := again.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, got) {
		t.Fatal("重启改变了布局")
	}
	if again.s.store.View().Revision() != wantRev {
		t.Fatal("重启重复播种了布局")
	}
}

func TestShardLayoutsUpgradeIdentitiesFromAuthority(t *testing.T) {
	kv := store.NewMemKV()
	seed := layoutServer(t, kv, nil)
	raw, err := seed.initialShardLayouts(map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3})
	if err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatal(err)
	}
	want := record.States
	record.Version, record.States = 1, nil
	legacy, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.store.Apply(context.Background(), meta.Command{Kind: meta.CmdNop, Records: []meta.RecordOp{{Key: shardLayoutKey, Value: legacy}}}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		join := layoutServer(t, kv, seed.store)
		join.cfg.Node.Mode = config.ModeJoin
		join.replPeers = map[cluster.NodeID]string{"d": "d:1"}
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- join.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"d": 99})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	upgraded, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(upgraded, &record); err != nil {
		t.Fatal(err)
	}
	if record.Version != 2 || !reflect.DeepEqual(record.States, want) {
		t.Fatalf("升级使用了本地配置或丢失身份: %+v", record)
	}
	if err := seed.loadShardLayouts(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	after, _ := kv.Get(shardLayoutKey)
	if !bytes.Equal(after, upgraded) {
		t.Fatal("重复升级")
	}
}

func TestShardLayoutsRejectUnsupportedIdentityState(t *testing.T) {
	s := layoutServer(t, store.NewMemKV(), nil)
	for name, mutate := range map[string]func(*shardLayoutsRecord){
		"missing":     func(r *shardLayoutsRecord) { r.States = nil },
		"wrong group": func(r *shardLayoutsRecord) { r.States["other"] = r.States["session"]; delete(r.States, "session") },
		"wrong range": func(r *shardLayoutsRecord) { v := r.States["session"]; v.Base++; r.States["session"] = v },
		"identity drift": func(r *shardLayoutsRecord) {
			v := r.States["session"]
			v.Current[16]["a"] = cluster.PlacementReplica{ID: 3, Address: "a:1"}
			r.States["session"] = v
		},
		"legacy with state": func(r *shardLayoutsRecord) { r.Version = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := s.initialShardLayouts(map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3})
			if err != nil {
				t.Fatal(err)
			}
			var r shardLayoutsRecord
			if err := json.Unmarshal(raw, &r); err != nil {
				t.Fatal(err)
			}
			mutate(&r)
			raw, err = json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := decodeShardLayouts(raw); err == nil {
				t.Fatal("接受不支持的身份状态")
			}
		})
	}
}

// 缓存只按原文命中：布局变了必须立刻看到新内容，坏记录既不能返回也不能留下
// （CLU-325）。认错一次就是拿旧的围栏或接入资格去续服务许可。
func TestSharedLayoutRecordFollowsRawBytes(t *testing.T) {
	_, raw, _ := policyFixture(t)
	s := &Server{}
	first, err := s.sharedLayoutRecord(raw)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := s.sharedLayoutRecord(bytes.Clone(raw)); err != nil || again != first {
		t.Fatal("同一份原文重复解析", err)
	}
	fenced, err := planNodeFenceRecord(raw, "a")
	if err != nil {
		t.Fatal(err)
	}
	if next, err := s.sharedLayoutRecord(fenced); err != nil || next.FencedNodes["a"] == 0 {
		t.Fatal("布局变化后仍返回旧记录", err)
	}
	if _, err := s.sharedLayoutRecord([]byte("{}")); err == nil {
		t.Fatal("无效布局被接受")
	}
	if back, err := s.sharedLayoutRecord(raw); err != nil || back.FencedNodes["a"] != 0 {
		t.Fatal("换回旧原文却返回了别的记录", err)
	}
}
