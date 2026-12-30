package server

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
)

func TestPlacementAPIValidationAndConflict(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) {
		clusterConfig(t, c, "a")
		c.Cluster.Replication.SessionShards = 1
	})
	r.start()
	const path = "/api/admin/v1/cluster/placement"
	before, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body string
		code int
	}{
		{`{}`, 400}, {`{"nodes":[]}`, 400}, {`{"nodes":["a","a"]}`, 400},
		{`{"nodes":["unknown"]}`, 409}, {`{"nodes":["a"],"addr":"override"}`, 400},
	} {
		code, body := r.adminReq(t, "PUT", path, tc.body)
		if code != tc.code {
			t.Fatalf("%s: code=%d want=%d body=%s", tc.body, code, tc.code, body)
		}
		got, err := r.s.kv.Get(shardLayoutKey)
		if err != nil || !bytes.Equal(got, before) {
			t.Fatal("拒绝或无变化请求修改了布局", err)
		}
	}
	if code, body := r.adminReq(t, "PUT", path, `{"nodes":["a"]}`); code != 202 {
		t.Fatal("首次升级接入资格", code, string(body))
	}
	before, err = r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := r.adminReq(t, "PUT", path, `{"nodes":["a"]}`); code != 200 {
		t.Fatal("重复目标不幂等", code, string(body))
	}
	if got, err := r.s.kv.Get(shardLayoutKey); err != nil || !bytes.Equal(got, before) {
		t.Fatal("幂等请求改变记录", err)
	}
	code, body := r.adminReq(t, "PUT", "/api/admin/v1/users/placement-reader", map[string]string{"role": roleReader})
	if code != 200 {
		t.Fatalf("创建 reader: %d %s", code, body)
	}
	var reader struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body, &reader); err != nil || reader.Token == "" {
		t.Fatalf("reader 凭据: %s %v", body, err)
	}
	if code, body := r.adminReqToken(t, "PUT", path, `{"nodes":["a"]}`, reader.Token); code != 403 {
		t.Fatalf("reader 可提交放置: %d %s", code, body)
	}
	// 元数据接纳不等于完成全组守卫；不可达参与者须在提交资格前拒绝。
	if err := r.s.AddClusterNonVotingMember("b", "127.0.0.1:1", 2); err != nil {
		t.Fatal(err)
	}
	before, err = r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := r.adminReq(t, "PUT", path, `{"nodes":["a","b"]}`); code != 503 {
		t.Fatal("不可达参与者仍获资格", code, string(body))
	}
	if got, err := r.s.kv.Get(shardLayoutKey); err != nil || !bytes.Equal(got, before) {
		t.Fatal("失败协商改变授权或目标", err)
	}
	// 单独种入在途记录验证状态/冲突响应；不把此装置写入当成API接纳证据。
	after, err := planPlacementRecord(before, map[cluster.NodeID]string{"a": r.cfg.Cluster.Replication.Addr, "b": "127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.commitPlacementIntent(context.Background(), before, after); err != nil {
		t.Fatal(err)
	}
	pending, err := r.s.kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(pending, &record); err != nil || record.States["session"].Target == nil {
		t.Fatalf("202 未持久化在途目标: %s %v", pending, err)
	}
	code, body = r.adminReq(t, "GET", path, nil)
	var status struct {
		Groups map[string]placementGroupStatus `json:"groups"`
	}
	if code != 200 || json.Unmarshal(body, &status) != nil {
		t.Fatalf("查询在途目标失败: %d %s", code, body)
	}
	group := status.Groups["session"]
	if group.Generation != 2 || group.Phase != "copying" || group.Target[16]["b"].ID == 0 || group.Current[16]["a"].ID == 0 {
		t.Fatalf("状态没有区分当前与目标身份: %+v", group)
	}
	if code, body := r.adminReq(t, "PUT", path, `{"nodes":["a"]}`); code != 409 {
		t.Fatalf("允许覆盖在途目标: %d %s", code, body)
	}
	got, err := r.s.kv.Get(shardLayoutKey)
	if err != nil || !bytes.Equal(got, pending) {
		t.Fatal("冲突请求修改了在途目标", err)
	}
}
