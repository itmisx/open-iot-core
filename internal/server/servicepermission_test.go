package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/awsapi"
	"github.com/itmisx/open-iot-core/internal/broker"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

func TestServiceLeaseUsesReadStartAndExpiresClosed(t *testing.T) {
	now := time.Unix(100, 0)
	lease, err := newServiceLease(10*time.Second, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if lease.allowed() {
		t.Fatal("启动未取得授权却允许服务")
	}
	attempt := lease.begin()
	now = now.Add(9 * time.Second)
	if !lease.confirm(attempt) || !lease.allowed() {
		t.Fatal("有效授权被拒绝")
	}
	now = now.Add(time.Second)
	if lease.allowed() {
		t.Fatal("期限从响应到达重新起算")
	}
	if lease.confirm(attempt) {
		t.Fatal("过期授权重放被接受")
	}
	delayed := lease.begin()
	now = now.Add(11 * time.Second)
	if lease.confirm(delayed) || lease.allowed() {
		t.Fatal("暂停后迟到的读取延长了许可")
	}
	fresh := lease.begin()
	if !lease.confirm(fresh) || !lease.allowed() {
		t.Fatal("重新取得授权未恢复服务许可")
	}
	restarted, _ := newServiceLease(10*time.Second, func() time.Time { return now })
	if restarted.allowed() || restarted.confirm(fresh) {
		t.Fatal("重启继承了旧生命期许可")
	}
}

func TestServiceLeaseRejectsOutOfOrderAndRevocationRace(t *testing.T) {
	now := time.Unix(100, 0)
	lease, _ := newServiceLease(10*time.Second, func() time.Time { return now })
	old := lease.begin()
	now = now.Add(time.Second)
	latest := lease.begin()
	if !lease.confirm(latest) || lease.confirm(old) {
		t.Fatal("响应乱序回退了授权")
	}
	pending := lease.begin()
	lease.revoke()
	if lease.allowed() || lease.confirm(pending) || lease.confirm(lease.begin()) {
		t.Fatal("撤销被迟到续约重新开启")
	}
}

func TestServiceLeaseRejectsInvalidInputs(t *testing.T) {
	if _, err := newServiceLease(0, time.Now); err == nil {
		t.Fatal("接受零期限")
	}
	if _, err := newServiceLease(time.Second, nil); err == nil {
		t.Fatal("接受缺失时钟")
	}
	now := time.Unix(100, 0)
	lease, _ := newServiceLease(time.Second, func() time.Time { return now })
	if lease.confirm(serviceLeaseAttempt{}) {
		t.Fatal("接受未开始的确认")
	}
	attempt := lease.begin()
	now = now.Add(-time.Second)
	if lease.confirm(attempt) {
		t.Fatal("接受来自未来的请求起点")
	}
}

func TestServiceLeaseConcurrentRevokeWins(t *testing.T) {
	now := time.Unix(100, 0)
	lease, _ := newServiceLease(time.Second, func() time.Time { return now })
	start := make(chan struct{})
	var workers sync.WaitGroup
	for i := 0; i < 16; i++ {
		attempt := lease.begin()
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			lease.confirm(attempt)
			_ = lease.allowed()
		}()
	}
	close(start)
	lease.revoke()
	workers.Wait()
	if lease.allowed() {
		t.Fatal("并发确认覆盖了撤销")
	}
}

// testServiceLeaseTTL 是测试进程里的服务许可期限（TST-394）。
//
// 围栏与失去多数派的用例都要等旧许可过期，验的是「过期之后才放行、过期之后必停」，
// 与期限多长无关。不取得更短：续约要过一次多数派读，负载下可能慢到秒级，期限太短
// 会让健康节点也断续失去许可，红的就不再是被测的东西。
const testServiceLeaseTTL = 6 * time.Second

// 放在 TestMain：自我重新执行的子进程也经过这里，同一条用例里的节点期限必须一致，
// 否则协调者会早于对方的许可过期就放行。
func TestMain(m *testing.M) {
	clusterServiceLeaseTTL = testServiceLeaseTTL
	os.Exit(m.Run())
}

// useProductionServiceLease 让本条用例按生产期限跑，须在建节点之前调用。
func useProductionServiceLease(t *testing.T) {
	t.Helper()
	clusterServiceLeaseTTL = productionServiceLeaseTTL
	t.Cleanup(func() { clusterServiceLeaseTTL = testServiceLeaseTTL })
}

// 期限是节点之间的协议约束，对端按能力串里写的时长等待，两处必须一致。
func TestProductionServiceLeaseMatchesAdvertisedCapability(t *testing.T) {
	if !strings.Contains(serviceLeaseCapability, "-"+productionServiceLeaseTTL.String()+"-") {
		t.Fatalf("能力 %q 与生产期限 %s 不一致", serviceLeaseCapability, productionServiceLeaseTTL)
	}
}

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

func TestConsoleQueuedMessageDeniedAfterPermissionExpires(t *testing.T) {
	r := newAdminRig(t, nil)
	r.start()
	tap, err := r.s.brk.OpenTap()
	if err != nil {
		t.Fatal(err)
	}
	defer tap.Close()
	if err = tap.Subscribe("permit/#", 1); err != nil {
		t.Fatal(err)
	}
	if err = r.s.brk.PublishConsole(context.Background(), broker.ConsolePublish{Topic: "permit/queued", Payload: []byte("private")}); err != nil {
		t.Fatal(err)
	}
	lease, err := newServiceLease(time.Second, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	attempt := lease.begin()
	if !lease.confirm(attempt) {
		t.Fatal("许可确认失败")
	}
	lease.revoke()
	a := &adminServer{s: &Server{servicePermit: lease, brk: r.s.brk}}
	writer, reader := net.Pipe()
	defer writer.Close()
	defer reader.Close()
	ws := &consoleWS{conn: writer, rw: bufio.NewReadWriter(bufio.NewReader(writer), bufio.NewWriter(writer))}
	done := make(chan struct{})
	go func() { defer close(done); a.writeConsoleMessages(ws, tap) }()
	_ = reader.SetReadDeadline(time.Now().Add(time.Second))
	var b [1]byte
	n, err := reader.Read(b[:])
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("失效许可仍写出或未关闭: n=%d err=%v", n, err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("输出协程未退出")
	}
	select {
	case <-tap.Done():
	default:
		t.Fatal("订阅未清理")
	}
}
