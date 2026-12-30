package server

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/shadow"
)

// 每个分片选一个独立文档，写入累积字段而非反复覆盖一个值；迁移后逐项
// 核对所有已确认写入，避免只验证最后一次写而漏掉中间数据丢失。
func startResizeShadowWrites(t *testing.T, rigs []*testRig, generation uint64) func() {
	t.Helper()
	keys := make([]string, 4)
	for n := 0; ; n++ {
		key := fmt.Sprintf("moving-%d-%d", generation, n)
		slot := cluster.ShardFor(shadowShardBase, 4, key) - shadowShardBase
		keys[slot] = key
		full := true
		for _, key := range keys {
			full = full && key != ""
		}
		if full {
			break
		}
	}
	type outcome struct {
		versions [4]int64
		err      error
	}
	stop := make(chan struct{})
	done := make(chan outcome, 1)
	go func() {
		result := outcome{}
		defer func() { done <- result }()
		for round := 0; ; round++ {
			for i, key := range keys {
				next := result.versions[i] + 1
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				updated, err := rigs[round%len(rigs)].s.applyForwardedShadow(ctx, "", shadow.Command{
					Kind: shadow.CmdUpdate, Thing: key, NowSec: next, ExpectVersion: result.versions[i],
					Patch: shadow.Object{"reported": shadow.Object{fmt.Sprint(next): fmt.Sprint(next)}},
				})
				cancel()
				if err != nil || updated == nil || updated.Version != next {
					result.err = fmt.Errorf("迁移中写入 %s 版本 %d: %+v %v", key, next, updated, err)
					return
				}
				result.versions[i] = next
			}
			select {
			case <-stop:
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}()
	var once sync.Once
	var result outcome
	finish := func() { once.Do(func() { close(stop); result = <-done }) }
	t.Cleanup(finish)
	return func() {
		t.Helper()
		finish()
		if result.err != nil {
			t.Fatal(result.err)
		}
		for i, key := range keys {
			if result.versions[i] < 2 {
				t.Fatalf("分片 %d 未覆盖持续写入", i)
			}
			for _, rig := range rigs {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				doc, ok, err := rig.s.localShadowGet(ctx, key, "")
				cancel()
				if err != nil || !ok || doc.Version != result.versions[i] {
					t.Fatalf("迁移后 %s 读取 %s: %+v %v", rig.mf.NodeID, key, doc, err)
				}
				for version := int64(1); version <= result.versions[i]; version++ {
					if doc.Reported[fmt.Sprint(version)] != fmt.Sprint(version) {
						t.Fatalf("%s 缺少已确认的 %s 写入 %d", rig.mf.NodeID, key, version)
					}
				}
			}
		}
	}
}
