package server

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/shadow"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestShadowShardFenceRealLogAndRestart(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) {
		clusterConfig(t, c, "a")
		c.Cluster.Replication.SessionShards = 1
		c.Cluster.Replication.ShadowShards = 1
	})
	r.start()
	cmd := shadow.Command{Kind: shadow.CmdUpdate, Thing: "shard-fence", NowSec: 1, Patch: shadow.Object{"reported": shadow.Object{"value": 1}}}
	if _, err := r.s.shadowRepl.Apply(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	// 直接注入真实分片日志以测试存储协议，不代表已开放协调者围栏操作。
	raw, err := json.Marshal(shadowShardEnvelope{ID: "fence-a-1", Fence: &store.ShadowSourceFence{Source: "a", Generation: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.shadowShards.Load().ProposeShard(shadowShardBase, raw); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		_, err := r.s.shadowRepl.Apply(context.Background(), cmd)
		var domain *shadow.Error
		if !errors.As(err, &domain) || domain.Code != 503 {
			t.Fatal("分片围栏未拒绝", err)
		}
		doc, found := r.s.shadows.Get("shard-fence", "")
		if !found || doc.Version != 1 {
			t.Fatal(doc)
		}
	}
	check()
	r.stop()
	r.start()
	check()
	rawCommand, err := shadow.EncodeCommand(cmd)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := json.Marshal(shadowShardEnvelope{ID: "legacy-after-fence", Raw: rawCommand})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.shadowShards.Load().ProposeShard(shadowShardBase, legacy); err != nil {
		t.Fatal(err)
	}
	doc, found := r.s.shadows.Get("shard-fence", "")
	if !found || doc.Version != 1 {
		t.Fatal("无来源提案绕过原盘恢复后的围栏", doc)
	}
	forged, err := stampShadowServiceOrigin(rawCommand, "b")
	if err != nil {
		t.Fatal(err)
	}
	response, err := r.s.handleShadowWriteRPC("a", forged)
	if err != nil {
		t.Fatal(err)
	}
	denied, err := decodeShadowRPCResponse(response)
	if err != nil || denied.Domain == nil || denied.Domain.Code != 503 {
		t.Fatal("载荷伪造来源绕过分片围栏", denied, err)
	}
	forged, err = stampShadowServiceOrigin(rawCommand, "a")
	if err != nil {
		t.Fatal(err)
	}
	response, err = r.s.handleShadowWriteRPC("b", forged)
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := decodeShadowRPCResponse(response)
	if err != nil || accepted.Domain != nil || accepted.Result == nil || accepted.Result.Version != 2 {
		t.Fatal("转发节点丢失认证来源", accepted, err)
	}

}

func TestShadowShardFenceMergePreservesOrder(t *testing.T) {
	fence, _ := json.Marshal(shadowShardEnvelope{ID: "fence", Fence: &store.ShadowSourceFence{Source: "a", Generation: 1}})
	write, _ := json.Marshal(shadowShardEnvelope{ID: "write", Source: "a", Raw: json.RawMessage(`{"v":1}`)})
	merged, _, n, err := mergeShadowShardProposals([][]byte{fence, write})
	if err != nil || n != 2 {
		t.Fatal(n, err)
	}
	decoded, err := decodeShadowShardEnvelopes(merged)
	if err != nil || len(decoded) != 2 || decoded[0].Fence == nil || decoded[0].Fence.Source != "a" || decoded[1].Source != "a" || decoded[1].ID != "write" {
		t.Fatal(decoded, err)
	}
	for _, bad := range []string{
		`{"id":"x","fence":{"source":"a","generation":0}}`,
		`{"id":"x","fence":{"source":"a","generation":1},"raw":{"v":1}}`,
		`{"id":"x","fence":{"source":"a","generation":1},"source":"a"}`,
		`{"fence":{"source":"a","generation":1},"batch":[{"id":"x","raw":{"v":1}}]}`,
	} {
		if _, err := decodeShadowShardEnvelopes([]byte(bad)); err == nil {
			t.Fatal("apply 接受非法围栏", bad)
		}
		if _, _, _, err := mergeShadowShardProposals([][]byte{[]byte(bad)}); err == nil {
			t.Fatal("merge 接受非法围栏", bad)
		}
	}
}
