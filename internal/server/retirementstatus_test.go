package server

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
)

func assertRetirementStatus(t *testing.T, rig *testRig, id cluster.NodeID, phase string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	code, raw := rig.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil)
	// 被删节点可能正是元数据 leader。换届期间 503 是接口明确的
	// “未知”，只允许重新查询，不能把它解释为完成或使用旧成员回退。
	for code == 503 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
		code, raw = rig.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil)
	}
	if code != 200 {
		t.Fatalf("查询退役状态: %d %s", code, raw)
	}
	var body struct {
		Nodes []nodeRetirementStatus `json:"nodes"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	for _, node := range body.Nodes {
		if node.NodeID == id && node.Phase == phase {
			return
		}
	}
	t.Fatalf("缺少 %s 的 %s 状态: %s", id, phase, raw)
}

func TestRetirementStatusRequiresAvailableAuthority(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	if code, raw := r.adminReqToken(t, "GET", "/api/admin/v1/cluster/retirements", nil, ""); code != 401 {
		t.Fatal(code, string(raw))
	}
	code, raw := r.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil)
	if code != 200 {
		t.Fatal(code, string(raw))
	}
	var body struct {
		Nodes []nodeRetirementStatus `json:"nodes"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || body.Nodes == nil || len(body.Nodes) != 0 {
		t.Fatal(string(raw), err)
	}
	code, raw = r.adminReq(t, "PUT", "/api/admin/v1/users/retirement-reader", map[string]string{"role": roleReader})
	var reader struct {
		Token string `json:"token"`
	}
	if code != 200 || json.Unmarshal(raw, &reader) != nil || reader.Token == "" {
		t.Fatal("无法创建只读凭据", code, string(raw))
	}
	if code, raw := r.adminReqToken(t, "GET", "/api/admin/v1/cluster/retirements", nil, reader.Token); code != 200 {
		t.Fatal("只读角色无法查询退役", code, string(raw))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if nodes, err := r.s.retirementStatus(ctx); !errors.Is(err, context.Canceled) || nodes != nil {
		t.Fatal(nodes, err)
	}
}

func TestRetirementStatusSingleNodeUnavailable(t *testing.T) {
	r := newAdminRig(t, nil)
	r.start()
	if code, raw := r.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil); code != 503 {
		t.Fatal("单机查询伪造了集群状态", code, string(raw))
	}
}
