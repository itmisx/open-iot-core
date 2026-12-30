package server

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/shadow"
	"github.com/itmisx/open-iot-core/internal/store"
)

type fencedShadowTestLog func(context.Context, string, []byte) error

func (f fencedShadowTestLog) AppendShadow(ctx context.Context, id string, raw []byte) error {
	return f(ctx, id, raw)
}

func TestDelayedMetadataShadowRejectedAtFenceTransaction(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	s.shadows = store.NewShadowStore(kv)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	rs, err := shadow.NewReplicatedStore(s.shadows, fencedShadowTestLog(func(ctx context.Context, id string, raw []byte) error {
		guarded, err := stampShadowServiceOrigin(raw, "a")
		if err != nil {
			return err
		}
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		var post func()
		err = kv.InTx(true, func(tx store.Tx) error {
			var applyErr error
			post, applyErr = s.applyShadowCommandTx(id, guarded, tx)
			return applyErr
		})
		if err == nil {
			post()
		}
		return err
	}), "a")
	if err != nil {
		t.Fatal(err)
	}
	s.shadowRepl = rs
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := rs.Apply(ctx, shadow.Command{Kind: shadow.CmdUpdate, Thing: "delayed", Patch: shadow.Object{"reported": shadow.Object{"value": 1}}, NowSec: 1})
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	before, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planNodeFenceRecord(before, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.commitPlacementIntent(ctx, before, after); err != nil {
		t.Fatal(err)
	}
	// 让请求继续；不能用入口检查、请求取消或墙上时钟替代事务围栏。
	unblock()
	if err := <-result; !errors.Is(err, errShadowServiceUnavailable) {
		t.Fatal("迟到请求未收到确定性 503", err)
	}
	if _, found := s.shadows.Get("delayed", ""); found {
		t.Fatal("围栏后的迟到写入生效")
	}
}

func TestMetadataShadowFenceRealRaftOrdering(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	cmd := shadow.Command{Kind: shadow.CmdUpdate, Thing: "fence-order", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"value": 1}}}
	if _, err := r.s.shadowRepl.Apply(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planNodeFenceRecord(before, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	// 直接走复制入口，故意绕过许可入口检查，代表早已进入系统的旧请求。
	if _, err := r.s.shadowRepl.Apply(context.Background(), cmd); !errors.Is(err, errShadowServiceUnavailable) {
		t.Fatal("旧来源写入未拒绝", err)
	}
	doc, found := r.s.shadows.Get("fence-order", "")
	if !found || doc.Version != 1 {
		t.Fatal("拒绝仍改变文档版本", doc)
	}
	if err := r.s.repl.Barrier(5 * time.Second); err != nil {
		t.Fatal("业务拒绝误停复制组", err)
	}
	// 同一日志上的未围栏来源仍可写；raw 保持数字字面量。
	raw, err := shadow.EncodeCommand(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.replStore.Apply(context.Background(), meta.Command{ID: "legacy-after-metadata-fence", Kind: meta.CmdNop, Shadow: raw}); err != nil {
		t.Fatal(err)
	}
	doc, found = r.s.shadows.Get("fence-order", "")
	if !found || doc.Version != 1 {
		t.Fatal("元数据无来源写入绕过围栏", doc)
	}
	guarded, err := stampShadowServiceOrigin(raw, "b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.replStore.Apply(context.Background(), meta.Command{ID: "unfenced-source", Kind: meta.CmdNop, Shadow: guarded}); err != nil {
		t.Fatal(err)
	}
	doc, found = r.s.shadows.Get("fence-order", "")
	if !found || doc.Version != 2 {
		t.Fatal("误拒绝其他来源", doc)
	}
}

func TestShadowOriginEncodingAndLegacyReplay(t *testing.T) {
	raw := []byte(`{"v":1,"patch":{"reported":{"large":9007199254740993}},"serviceOrigin":"spoof"}`)
	stamped, err := stampShadowServiceOrigin(raw, "real")
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(stamped, &fields); err != nil {
		t.Fatal(err)
	}
	if string(fields["serviceOrigin"]) != `"real"` || string(fields["patch"]) != `{"reported":{"large":9007199254740993}}` {
		t.Fatal(string(stamped))
	}
	for _, raw := range []string{"null", "[]", "bad"} {
		if _, err := stampShadowServiceOrigin([]byte(raw), "a"); err == nil {
			t.Fatal(raw)
		}
	}
	if _, err := stampShadowServiceOrigin([]byte(`{}`), ""); err == nil {
		t.Fatal("空来源")
	}
	if err := checkShadowServiceOrigin(nil, []byte(`{"v":1}`)); err != nil {
		t.Fatal("历史日志不可重放", err)
	}
	if err := checkShadowServiceOrigin(nil, stamped); err == nil {
		t.Fatal("无事务也执行新来源")
	}
}

func TestShadowOriginFenceRecordValidation(t *testing.T) {
	for _, tc := range []struct {
		name, layout, origin string
		denied               bool
	}{
		{"allowed", `{"version":2}`, `"a"`, false},
		{"fenced", `{"version":3,"fence_generation":1,"fenced_nodes":{"a":1}}`, `"a"`, true},
		{"other", `{"version":3,"fence_generation":1,"fenced_nodes":{"a":1}}`, `"b"`, false},
		{"excluded", `{"version":2,"excluded_nodes":{"a":true}}`, `"a"`, true},
		{"broken", `broken`, `"a"`, true},
		{"missing-version", `{}`, `"a"`, true},
		{"invalid-fence", `{"version":3,"fence_generation":2,"fenced_nodes":{"a":1}}`, `"a"`, true},
		{"invalid-exclusion", `{"version":2,"excluded_nodes":{"a":false}}`, `"a"`, true},
		{"empty-origin", `{"version":2}`, `""`, true},
		{"null-origin", `{"version":2}`, `null`, true},
		{"numeric-origin", `{"version":2}`, `1`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := store.NewMemKV()
			defer kv.Close()
			err := kv.InTx(true, func(tx store.Tx) error {
				if err := tx.Set(shardLayoutKey, []byte(tc.layout)); err != nil {
					return err
				}
				return checkShadowServiceOrigin(tx, []byte(`{"serviceOrigin":`+tc.origin+`}`))
			})
			if (err != nil) != tc.denied {
				t.Fatal("围栏结果错误", err)
			}
		})
	}
}

func TestLegacyMetadataShadowRequiresNoFence(t *testing.T) {
	for _, tc := range []struct {
		layout string
		denied bool
	}{
		{"", false},
		{`{"version":2}`, false},
		{`{"version":3,"fence_generation":1,"fenced_nodes":{"a":1}}`, true},
		{`{"version":2,"excluded_nodes":{"a":true}}`, true},
	} {
		kv := store.NewMemKV()
		err := kv.InTx(true, func(tx store.Tx) error {
			if tc.layout != "" {
				if err := tx.Set(shardLayoutKey, []byte(tc.layout)); err != nil {
					return err
				}
			}
			return checkShadowServiceOrigin(tx, []byte(`{"v":1}`))
		})
		if (err != nil) != tc.denied {
			t.Fatal(tc.layout, err)
		}
		kv.Close()
	}
}
