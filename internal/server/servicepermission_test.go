package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/awsapi"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

func TestMajorityServicePermissionExpiresAndRecovers(t *testing.T) {
	r := newAdminRig(t, func(c *config.Config) { clusterConfig(t, c, "a"); c.Cluster.Replication.SessionShards = 1 })
	cert := r.issue("lease-device")
	recoveredCert := r.issue("lease-recovered")
	r.start()
	client, err := r.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := client.connect("lease-device"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	lease := r.s.servicePermit
	if lease == nil || !r.s.deviceServiceAllowed() {
		t.Fatal("集群没有多数派服务许可")
	}
	shadowPath := "/api/admin/v1/things/lease-device/shadow"
	patch := json.RawMessage(`{"state":{"reported":{"value":1}}}`)
	if code, raw := r.adminReq(t, "PUT", shadowPath, patch); code != 200 {
		t.Fatal(code, string(raw))
	}
	before, found := r.s.shadows.Get("lease-device", "")
	if !found {
		t.Fatal("影子未创建")
	}
	// 每次读钟都跨过完整期限，模拟续约响应延迟超过许可预算。
	// 时钟替换与实际后台续约共用锁，不关闭控制通道来伪造成功。
	lease.mu.Lock()
	epoch := time.Now()
	tick := time.Duration(0)
	lease.now = func() time.Time { tick += 2 * clusterServiceLeaseTTL; return epoch.Add(tick) }
	lease.mu.Unlock()
	if r.s.deviceServiceAllowed() {
		t.Fatal("过期许可仍被接受")
	}
	if err := r.s.renewServicePermission(5 * time.Second); err == nil || r.s.deviceServiceAllowed() {
		t.Fatal("迟到的多数派响应重新放开服务", err)
	}
	for _, method := range []string{"PUT", "GET", "DELETE"} {
		if code, raw := r.adminReq(t, method, shadowPath, patch); code != 503 {
			t.Fatalf("许可失效后 %s: %d %s", method, code, raw)
		}
	}
	if code, raw := r.adminReq(t, "GET", "/api/admin/v1/things/lease-device/shadows", nil); code != 503 {
		t.Fatal(code, string(raw))
	}
	after, found := r.s.shadows.Get("lease-device", "")
	if !found || after.Version != before.Version {
		t.Fatal("被拒绝的写入改变影子")
	}
	err = (&adminServer{s: r.s}).publishData(context.Background(), "lease/topic", []byte("blocked"), 0, true)
	var dataErr *awsapi.DataError
	if !errors.As(err, &dataErr) || dataErr.Type != "ServiceUnavailableException" {
		t.Fatal(err)
	}
	client.send(&packet.Pingreq{})
	if packet, err := client.recv(); err == nil || (!errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed)) {
		t.Fatalf("过期后没有关闭旧连接: %v %v", packet, err)
	}
	if code, raw := r.adminReq(t, "GET", "/api/admin/v1/cluster/retirements", nil); code != 200 {
		t.Fatal("服务许可失效误停了控制通道", code, string(raw))
	}
	lease.mu.Lock()
	lease.now = time.Now
	lease.mu.Unlock()
	if err := r.s.renewServicePermission(5 * time.Second); err != nil || !r.s.deviceServiceAllowed() {
		t.Fatal(err)
	}
	if code, raw := r.adminReq(t, "PUT", shadowPath, patch); code != 200 {
		t.Fatal(code, string(raw))
	}
	after, found = r.s.shadows.Get("lease-device", "")
	if !found || after.Version != before.Version+1 {
		t.Fatal("恢复后版本不连续")
	}
	recovered, err := r.dial(&recoveredCert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := recovered.connect("lease-recovered"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	lease.revoke()
	if err := r.s.renewServicePermission(5 * time.Second); err == nil || r.s.deviceServiceAllowed() {
		t.Fatal("撤销被多数派确认重新开启", err)
	}
}
