package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
)

// 使用真实 Raft 多数派和生产许可期限，不替换时钟或续约函数。
func TestServicePermissionQuorumLossAndRecovery(t *testing.T) {
	useProductionServiceLease(t)
	ids := []string{"a", "b", "c"}
	pki := mintResizePKI(t, ids)
	peers := map[string]string{}
	replicas := map[string]uint64{}
	for i, id := range ids {
		peers[id], replicas[id] = freeAddr(t), uint64(i+1)
	}
	rigs := make([]*testRig, 0, 3)
	var logs safeBuffer
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	for _, id := range ids {
		r := newAdminRig(t, func(c *config.Config) {
			c.Node.ID, c.Node.Mode = id, config.ModeBootstrap
			if id != "a" {
				c.Node.Mode, c.Node.Seeds = config.ModeJoin, []string{peers["a"]}
			}
			c.Cluster.Voters = 3
			c.Cluster.Replication = config.ReplicationConfig{
				Addr: peers[id], CertFile: pki[id][0], KeyFile: pki[id][1], CAFile: pki[id][2],
				Peers: peers, Replicas: replicas, SessionShards: 8, PumpInterval: config.Duration(50 * time.Millisecond),
			}
		})
		r.logw = &logs
		rigs = append(rigs, r)
	}
	a, b, c := rigs[0], rigs[1], rigs[2]
	cert := a.issue("quorum-device")
	recoveredCert := a.issue("quorum-recovered")
	for _, r := range rigs {
		var err error
		r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		r.cancel, r.done = cancel, make(chan error, 1)
		go func(r *testRig) { r.done <- r.s.Run(ctx) }(r)
		t.Cleanup(r.stop)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		ready := true
		for _, r := range rigs {
			ready = ready && r.s.Ready() && len(r.s.MQTTAddrs()) > 0
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("三节点未就绪")
		}
		time.Sleep(25 * time.Millisecond)
	}
	// 三节点刚报就绪，所有权 Claim 的那一轮写 RPC 仍可能撞上换届。
	client := connectDeviceWithin(t, func() (*mqttClient, error) { return a.dial(&cert) },
		"quorum-device", 15*time.Second)
	b.stop()
	c.stop()
	if err := a.s.renewServicePermission(time.Second); err == nil {
		t.Fatal("无多数派仍可续约")
	}
	deadline = time.Now().Add(clusterServiceLeaseTTL + 5*time.Second)
	for a.s.deviceServiceAllowed() {
		if time.Now().After(deadline) {
			t.Fatal("无多数派时许可未过期")
		}
		time.Sleep(50 * time.Millisecond)
	}
	client.send(&packet.Pingreq{})
	if p, err := client.recv(); err == nil || (!errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed)) {
		t.Fatalf("过期连接仍得到响应: %v", p)
	}
	if code, raw := a.adminReq(t, "GET", "/api/admin/v1/things/quorum-device/shadow", nil); code != 503 {
		t.Fatal(code, string(raw))
	}
	b.start()
	deadline = time.Now().Add(10 * time.Second)
	for !a.s.deviceServiceAllowed() || !a.s.shardsReady() {
		if time.Now().After(deadline) {
			t.Fatal("多数派恢复后许可或分片未就绪", a.s.ready.NotReady())
		}
		time.Sleep(25 * time.Millisecond)
	}
	connectDeviceWithin(t, func() (*mqttClient, error) { return a.dial(&recoveredCert) },
		"quorum-recovered", 15*time.Second)
}
