package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestReplicaControlRejectsUntrustedIntent(t *testing.T) {
	state := routingTestState()
	digest, err := placementDigest(state)
	if err != nil {
		t.Fatal(err)
	}
	g := &TLSGroup{id: "a"}
	reads := 0
	sg := &ShardGroup{base: 16, count: 2, transport: g, replicaOptions: &ShardOptions{PlacementSource: func(context.Context) (PlacementState, error) { reads++; return state, nil }}}
	for name, req := range map[string]replicaControlRequest{
		"old generation":    {Protocol: placementControlProtocol, Operation: "start", Generation: 1, Digest: digest, Replica: 11},
		"wrong digest":      {Protocol: placementControlProtocol, Operation: "start", Generation: 2, Digest: strings.Repeat("0", 64), Replica: 11},
		"wrong replica":     {Protocol: placementControlProtocol, Operation: "barrier", Generation: 2, Digest: digest, Replica: 99},
		"no target":         {Protocol: placementControlProtocol, Operation: "start", Generation: 2, Digest: digest, Replica: 11},
		"unknown operation": {Protocol: placementControlProtocol, Operation: "remove", Generation: 2, Digest: digest, Replica: 11},
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			if err := sg.handleReplicaControl(context.Background(), 16, raw); err == nil {
				t.Fatal("接受未授权迁移请求")
			}
		})
	}
	for _, raw := range []string{"{", strings.Repeat(" ", 1025), `{"unknown":true}`, `{} {}`} {
		if err := sg.handleReplicaControl(context.Background(), 16, []byte(raw)); err == nil {
			t.Fatal("接受无效请求")
		}
	}
	if reads == 0 {
		t.Fatal("未读权威来源")
	}
	sourceErr := errors.New("metadata barrier failed")
	sg.replicaOptions.PlacementSource = func(context.Context) (PlacementState, error) { return PlacementState{}, sourceErr }
	raw, _ := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: "barrier", Generation: 2, Digest: digest, Replica: 11})
	if err := sg.handleReplicaControl(context.Background(), 16, raw); !errors.Is(err, sourceErr) {
		t.Fatal("未传播元数据追平失败", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.controlReplica(ctx, "b", state, 16, 11, "barrier"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReplicaControlUsesReplicatedAddressWithoutLocalCache(t *testing.T) {
	groups, addrs := newTLSPair(t)
	state := routingTestState()
	for _, replicas := range state.Current {
		for id, replica := range replicas {
			replica.Address = addrs[id]
			replicas[id] = replica
		}
	}
	sourceErr := errors.New("authoritative layout unavailable")
	receiver := groups["b"]
	sg := &ShardGroup{base: state.Base, count: state.Count, transport: receiver,
		replicaOptions: &ShardOptions{PlacementSource: func(context.Context) (PlacementState, error) {
			return PlacementState{}, sourceErr
		}}}
	if err := receiver.registerShardGroup(sg); err != nil {
		t.Fatal(err)
	}
	// 单独构造发送端，避免修改运行中 Raft 的地址表；成员查询不得参与寻址。
	sender := &TLSGroup{id: "a", tlsCfg: groups["a"].tlsCfg, dialTO: time.Second, reqTO: 2 * time.Second}
	sender.group.Store(&groupRef{g: noEvictionMembershipRead{}})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := sender.controlReplica(ctx, "b", state, 16, 22, "barrier")
	if err == nil || !strings.Contains(err.Error(), sourceErr.Error()) {
		t.Fatalf("未通过复制布局地址到达权威读取器: %v", err)
	}
}

func TestReplicaControlRejectsMissingOrIncompatibleProtocolBeforeAuthority(t *testing.T) {
	reads := 0
	state := routingTestState()
	digest, err := placementDigest(state)
	if err != nil {
		t.Fatal(err)
	}
	group := &ShardGroup{base: 16, count: 2, transport: &TLSGroup{id: "a"}, replicaOptions: &ShardOptions{
		PlacementSource: func(context.Context) (PlacementState, error) { reads++; return state, nil },
	}}
	for _, protocol := range []string{"", "openiot-placement-control-v0", "openiot-placement-control-v2"} {
		raw, err := json.Marshal(replicaControlRequest{Protocol: protocol, Operation: "barrier", Generation: 2, Digest: digest, Replica: 11})
		if err != nil {
			t.Fatal(err)
		}
		err = group.handleReplicaControl(context.Background(), 16, raw)
		if err == nil || !strings.Contains(err.Error(), "不兼容") || reads != 0 {
			t.Fatalf("不兼容请求进入了迁移执行路径: %q %v reads=%d", protocol, err, reads)
		}
	}
}
