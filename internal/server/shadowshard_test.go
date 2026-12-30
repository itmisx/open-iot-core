package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	metricspkg "github.com/itmisx/open-iot-core/internal/metrics"
	"github.com/itmisx/open-iot-core/internal/shadow"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestSessionShardMetricsExposeTopologyAndSafeReroutes(t *testing.T) {
	r := newTestRig(t, func(cfg *config.Config) {
		clusterConfig(t, cfg, "n1")
		cfg.Cluster.Replication.SessionShards = 1
	})
	r.start()

	if r.s.shards == nil || !r.s.shards.Ready() {
		t.Fatal("单节点会话分片没有就绪")
	}
	var buf bytes.Buffer
	enc := metricspkg.NewEncoder(&buf)
	(&adminServer{s: r.s}).collectSessionShards(enc, metricspkg.Label{
		Name: "node", Value: string(r.s.mf.NodeID),
	})
	if err := enc.Flush(); err != nil {
		t.Fatal(err)
	}
	text := buf.String()
	for _, fragment := range []string{
		"openiot_session_shard_ready{node=\"" + string(r.s.mf.NodeID) + "\",shard=\"16\"} 1",
		"openiot_session_shard_is_leader{node=\"" + string(r.s.mf.NodeID) + "\",shard=\"16\"} 1",
		"openiot_session_shard_applied_index{node=\"" + string(r.s.mf.NodeID) + "\",shard=\"16\"}",
		"openiot_session_proposal_safe_reroutes_total{node=\"" + string(r.s.mf.NodeID) + "\",source=\"local\"} 0",
		"openiot_session_proposal_safe_reroutes_total{node=\"" + string(r.s.mf.NodeID) + "\",source=\"remote\"} 0",
	} {
		if !strings.Contains(text, fragment) {
			t.Fatalf("会话指标缺少%q:\n%s", fragment, text)
		}
	}
}

func TestShadowShardMetricsExposePersistedAppliedIndex(t *testing.T) {
	r := newTestRig(t, func(cfg *config.Config) {
		clusterConfig(t, cfg, "n1")
		cfg.Cluster.Replication.ShadowShards = 1
	})
	r.start()

	g := r.s.shadowShards.Load()
	if g == nil || !g.Ready() {
		t.Fatal("单节点影子分片没有就绪")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := r.s.shadowRepl.Apply(ctx, shadow.Command{
		Kind: shadow.CmdUpdate, Thing: "metrics-device", NowSec: 1,
		Patch: shadow.Object{"reported": shadow.Object{"value": json.Number("1")}},
	})
	if err != nil || res == nil || res.Version != 1 {
		t.Fatalf("影子分片写入结果=%+v err=%v", res, err)
	}

	var buf bytes.Buffer
	enc := metricspkg.NewEncoder(&buf)
	(&adminServer{s: r.s}).collectShadowShards(enc, metricspkg.Label{
		Name: "node", Value: string(r.s.mf.NodeID),
	})
	if err := enc.Flush(); err != nil {
		t.Fatal(err)
	}
	text := buf.String()
	shard := strconv.FormatUint(shadowShardBase, 10)
	for _, fragment := range []string{
		"openiot_shadow_shard_ready{node=\"" + string(r.s.mf.NodeID) + "\",shard=\"" + shard + "\"} 1",
		"openiot_shadow_shard_is_leader{node=\"" + string(r.s.mf.NodeID) + "\",shard=\"" + shard + "\"} 1",
		"openiot_shadow_shard_applied_index{node=\"" + string(r.s.mf.NodeID) + "\",shard=\"" + shard + "\"}",
		"openiot_shadow_leader_merge_logical_total",
	} {
		if !strings.Contains(text, fragment) {
			t.Fatalf("影子指标缺少%q:\n%s", fragment, text)
		}
	}
	if strings.Contains(text, "openiot_shadow_shard_applied_index{node=\""+
		string(r.s.mf.NodeID)+"\",shard=\""+shard+"\"} 0") {
		t.Fatalf("影子写入后applied index仍为0:\n%s", text)
	}
}

func TestMetadataSnapshotPreservesShadowPruneMarker(t *testing.T) {
	s := &Server{cfg: config.Config{}}
	s.cfg.Cluster.Replication.ShadowShards = 8
	for _, key := range [][]byte{
		store.Key(store.PrefixShadow, "thing", ""),
		store.Key(store.PrefixSystem, "shadow-applied-1024"),
		store.Key(store.PrefixSystem, "shadow-replica-1024"),
		store.Key(store.PrefixSystem, "session-replica-16"),
		store.Key(store.PrefixSystem, "session-source-fence-16", "a"),
		store.Key(store.PrefixSystem, "shadow-pruned-v1-layout"),
		store.Key(store.PrefixSystem, "shadow-source-fence-2", "a"),
	} {
		if !s.preserveShardKey(key) {
			t.Fatalf("metadata restore would overwrite shard-owned key %q", key)
		}
	}
}

func TestShadowReadFallsBackToSecondReplicaAndCountsPhysicalRPCs(t *testing.T) {
	s := &Server{}
	nodes := []cluster.NodeID{"node-a", "node-b", "node-c"}
	var called []cluster.NodeID
	want := shadowRPCResponse{Found: true, Document: &shadow.Document{Version: 7}}
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.tryShadowRead(nodes, []byte(`{"op":"get"}`),
		func(node cluster.NodeID, _ []byte) ([]byte, error) {
			called = append(called, node)
			if node == "node-a" {
				return nil, errors.New("first replica unavailable")
			}
			return raw, nil
		})
	if err != nil || !got.Found || got.Document == nil || got.Document.Version != 7 {
		t.Fatalf("fallback result = %+v, %v", got, err)
	}
	if !reflect.DeepEqual(called, nodes[:2]) {
		t.Fatalf("called replicas = %v", called)
	}
	if n := s.shadowRoute.remoteReadRPCs.Load(); n != 2 {
		t.Fatalf("physical RPCs = %d", n)
	}
	if n := s.shadowRoute.remoteReadFallbacks.Load(); n != 1 {
		t.Fatalf("fallbacks = %d", n)
	}
	if n := s.shadowRoute.remoteReadErrors.Load(); n != 0 {
		t.Fatalf("logical errors = %d", n)
	}
}

func TestShadowReadAllReplicasFailCountsOneLogicalError(t *testing.T) {
	s := &Server{}
	nodes := []cluster.NodeID{"node-a", "node-b", "node-c"}
	_, err := s.tryShadowRead(nodes, nil,
		func(cluster.NodeID, []byte) ([]byte, error) { return nil, errors.New("down") })
	if err == nil {
		t.Fatal("all failed read returned success")
	}
	if n := s.shadowRoute.remoteReadRPCs.Load(); n != 3 {
		t.Fatalf("physical RPCs = %d", n)
	}
	if n := s.shadowRoute.remoteReadFallbacks.Load(); n != 2 {
		t.Fatalf("fallbacks = %d", n)
	}
	if n := s.shadowRoute.remoteReadErrors.Load(); n != 1 {
		t.Fatalf("logical errors = %d", n)
	}
}

func shadowEnvelopeBytes(t *testing.T, id string) []byte {
	t.Helper()
	raw, err := json.Marshal(shadowShardEnvelope{ID: id, Raw: json.RawMessage(`{"v":1}`)})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestShadowRPCResponsePreservesJSONNumbers(t *testing.T) {
	want := json.Number("9007199254740993")
	raw, err := json.Marshal(shadowRPCResponse{Result: &shadow.Result{
		Version: 3,
		Current: &shadow.Document{Version: 3, Reported: shadow.Object{"counter": want}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeShadowRPCResponse(raw)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := got.Result.Current.Reported["counter"].(json.Number)
	if !ok || value.String() != want.String() {
		t.Fatalf("number = %#v (%T), want %s", got.Result.Current.Reported["counter"], got.Result.Current.Reported["counter"], want)
	}
}

func TestMergeShadowShardProposalsFlattensLeaderBatch(t *testing.T) {
	items := make([][]byte, 5)
	for i := range items {
		items[i] = shadowEnvelopeBytes(t, fmt.Sprintf("id-%d", i))
	}
	merged, widths, consumed, err := mergeShadowShardProposals(items)
	if err != nil {
		t.Fatal(err)
	}
	if consumed != len(items) || len(widths) != len(items) {
		t.Fatalf("consumed=%d widths=%v", consumed, widths)
	}
	for _, width := range widths {
		if width != 1 {
			t.Fatalf("widths=%v", widths)
		}
	}
	envs, err := decodeShadowShardEnvelopes(merged)
	if err != nil {
		t.Fatal(err)
	}
	if len(envs) != len(items) {
		t.Fatalf("merged logical commands=%d", len(envs))
	}
	for i := range envs {
		if envs[i].ID != fmt.Sprintf("id-%d", i) {
			t.Fatalf("order changed at %d: %q", i, envs[i].ID)
		}
	}
}

func TestMergeShadowShardProposalsPreservesSingleWireCommand(t *testing.T) {
	one := shadowEnvelopeBytes(t, "id-1")
	merged, widths, consumed, err := mergeShadowShardProposals([][]byte{one})
	if err != nil {
		t.Fatal(err)
	}
	if consumed != 1 || len(widths) != 1 || widths[0] != 1 || string(merged) != string(one) {
		t.Fatalf("single proposal rewritten: consumed=%d widths=%v raw=%s", consumed, widths, merged)
	}
}

func TestDecodeShadowShardEnvelopeRejectsNestedBatch(t *testing.T) {
	nested, err := json.Marshal(shadowShardEnvelope{Batch: []shadowShardEnvelope{{
		Batch: []shadowShardEnvelope{{ID: "id", Raw: json.RawMessage(`{"v":1}`)}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeShadowShardEnvelopes(nested); err == nil {
		t.Fatal("nested batch accepted")
	}
}

func TestMergeShadowShardProposalsUsesExtendedBatchWithoutResultBitmap(t *testing.T) {
	items := make([][]byte, shadowProposalBatchMax+20)
	for i := range items {
		items[i] = shadowEnvelopeBytes(t, fmt.Sprintf("id-%d", i))
	}
	merged, widths, consumed, err := mergeShadowShardProposals(items)
	if err != nil {
		t.Fatal(err)
	}
	if consumed != shadowProposalBatchMax || len(widths) != shadowProposalBatchMax {
		t.Fatalf("consumed=%d widths=%d，期望扩展批次%d", consumed, len(widths), shadowProposalBatchMax)
	}
	envs, err := decodeShadowShardEnvelopes(merged)
	if err != nil {
		t.Fatal(err)
	}
	if len(envs) != shadowProposalBatchMax {
		t.Fatalf("merged logical commands=%d，期望%d", len(envs), shadowProposalBatchMax)
	}
	for i := range envs {
		if widths[i] != 1 || envs[i].ID != fmt.Sprintf("id-%d", i) {
			t.Fatalf("第%d条顺序或宽度错误: width=%d id=%q", i, widths[i], envs[i].ID)
		}
	}
}

func BenchmarkMergeShadowShardProposals64(b *testing.B) {
	items := make([][]byte, 64)
	for i := range items {
		raw, err := json.Marshal(shadowShardEnvelope{
			ID:  fmt.Sprintf("node-1-sh-%d", i),
			Raw: json.RawMessage(`{"v":1,"kind":1,"thing":"lamp","patch":{"desired":{"power":"on"}},"nowSec":1}`),
		})
		if err != nil {
			b.Fatal(err)
		}
		items[i] = raw
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, consumed, err := mergeShadowShardProposals(items); err != nil || consumed != 64 {
			b.Fatalf("consumed=%d err=%v", consumed, err)
		}
	}
}

func TestShadowReadUnavailablePreservesDomainError(t *testing.T) {
	s := &Server{}
	raw, err := json.Marshal(shadowRPCResponse{Domain: errShadowServiceUnavailable})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.tryShadowRead([]cluster.NodeID{"a", "b"}, nil,
		func(cluster.NodeID, []byte) ([]byte, error) { return raw, nil })
	var domain *shadow.Error
	if !errors.As(err, &domain) || domain.Code != 503 {
		t.Fatalf("领域错误丢失: %v", err)
	}
	if s.shadowRoute.remoteReadRPCs.Load() != 2 {
		t.Fatal("未尝试其他副本")
	}
}

func TestResolveShadowWriteLeader(t *testing.T) {
	t.Run("transient", func(t *testing.T) {
		calls := 0
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		node, err := resolveShadowWriteLeader(ctx, func() (cluster.NodeID, bool) {
			calls++
			return "a", calls == 2
		})
		if err != nil || node != "a" || calls != 2 {
			t.Fatal(node, err, calls)
		}
	})
	t.Run("expired", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := resolveShadowWriteLeader(ctx, func() (cluster.NodeID, bool) {
			t.Fatal("过期请求仍在寻址")
			return "a", true
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer cancel()
		_, err := resolveShadowWriteLeader(ctx, func() (cluster.NodeID, bool) { return "", false })
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	})
	t.Run("canceled during resolution", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, err := resolveShadowWriteLeader(ctx, func() (cluster.NodeID, bool) {
			cancel()
			return "a", true
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

// 只有「可证明未发送」才重发，而且耗尽预算后交出去的仍是那个结论。
func TestRetryUnsentShadowWrite(t *testing.T) {
	t.Run("rerouted", func(t *testing.T) {
		var reroutes atomic.Uint64
		calls := 0
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		result, err := retryUnsentShadowWrite(ctx, &reroutes, func() (*shadow.Result, error) {
			calls++
			if calls == 1 {
				return nil, cluster.ErrRequestUnsent
			}
			return &shadow.Result{Version: 5}, nil
		})
		if err != nil || result == nil || result.Version != 5 || calls != 2 || reroutes.Load() != 1 {
			t.Fatal(result, err, calls, reroutes.Load())
		}
	})
	t.Run("uncertain", func(t *testing.T) {
		var reroutes atomic.Uint64
		calls := 0
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		// 结果不确定的错误一次都不许重发：重放它就是重复写。
		_, err := retryUnsentShadowWrite(ctx, &reroutes, func() (*shadow.Result, error) {
			calls++
			return nil, cluster.ErrNoQuorum
		})
		if !errors.Is(err, cluster.ErrNoQuorum) || calls != 1 || reroutes.Load() != 0 {
			t.Fatal(err, calls, reroutes.Load())
		}
	})
	t.Run("budget", func(t *testing.T) {
		var reroutes atomic.Uint64
		calls := 0
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		// 预算耗尽时返回「未发送」而不是 ctx 超时：后者会把「确定没写」
		// 降级成「不知道有没有写」，调用方据此就不敢再发了。
		_, err := retryUnsentShadowWrite(ctx, &reroutes, func() (*shadow.Result, error) {
			calls++
			return nil, cluster.ErrRequestUnsent
		})
		if !errors.Is(err, cluster.ErrRequestUnsent) || calls < 2 {
			t.Fatal(err, calls, reroutes.Load())
		}
	})
}
