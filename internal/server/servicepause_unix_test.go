//go:build linux || darwin

package server

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

// 真正停止整个进程，覆盖续约协程、网络处理和单调时钟一起暂停的情况。
// 不缩短生产 TTL，也不在被测进程内注入许可或时钟结果。
func TestPausedProcessCannotReuseExpiredServicePermission(t *testing.T) {
	ids := []string{"a", "b", "c"}
	pki := mintResizePKI(t, ids)
	peers := map[string]string{}
	replicas := map[string]uint64{}
	for i, id := range ids {
		peers[id] = freeAddr(t)
		replicas[id] = uint64(i + 1)
	}
	rigs := make([]*testRig, 3)
	for i, id := range ids {
		rigs[i] = newTestRig(t, func(c *config.Config) {
			c.Node.ID, c.Node.Mode = id, config.ModeBootstrap
			if id != "a" {
				c.Node.Mode, c.Node.Seeds = config.ModeJoin, []string{peers["a"]}
			}
			c.Cluster.Voters = 3
			c.Cluster.Replication = config.ReplicationConfig{Addr: peers[id], Peers: peers, Replicas: replicas,
				CertFile: pki[id][0], KeyFile: pki[id][1], CAFile: pki[id][2], SessionShards: 1,
				PumpInterval: config.Duration(50 * time.Millisecond)}
		})
	}
	a := rigs[0]
	cert, recoveredCert := a.issue("pause-device"), a.issue("pause-recovered")
	processes := make([]*resizeProcess, 3)
	for i, r := range rigs {
		processes[i] = startResizeProcess(t, r)
	}
	wait := func(p *resizeProcess) resizeProcessStatus {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			status := p.request(t, resizeProcessCommand{Op: "status"})
			if status.Ready && status.ServiceAllowed && len(status.MQTT) > 0 {
				return status
			}
			if time.Now().After(deadline) {
				t.Fatalf("节点未恢复: %+v", status)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	var ready resizeProcessStatus
	for i, p := range processes {
		status := wait(p)
		if i == 0 {
			ready = status
		}
	}
	dial := func(cert *tls.Certificate) *mqttClient {
		t.Helper()
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", ready.MQTT[0], &tls.Config{
			RootCAs: a.trustPool(), ServerName: "localhost", Certificates: []tls.Certificate{*cert}, MinVersion: tls.VersionTLS12})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return &mqttClient{t: t, nc: conn}
	}
	client := dial(&cert)
	if ack := client.connect("pause-device"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	paused := processes[0]
	if err := paused.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	// 即使用例失败，也先恢复，避免遗留暂停的测试进程。
	defer func() { _ = paused.cmd.Process.Signal(syscall.SIGCONT) }()
	for _, p := range processes[1:] {
		if err := p.cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-p.exited:
		case <-time.After(5 * time.Second):
			t.Fatal("voter 未退出")
		}
	}
	time.Sleep(clusterServiceLeaseTTL + 2*time.Second)
	// 在暂停期间排入请求，恢复时必须按当前时刻检查，而不是沿用暂停前许可。
	client.send(&packet.Pingreq{})
	if err := paused.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	if p, err := client.recv(); err == nil || (!errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed)) {
		t.Fatalf("恢复进程仍响应过期连接或未关闭: %v %v", p, err)
	}
	if status := paused.request(t, resizeProcessCommand{Op: "status"}); status.ServiceAllowed {
		t.Fatal("无多数派时暂停前许可仍有效")
	}
	recovered := startResizeProcess(t, rigs[1])
	wait(recovered)
	ready = wait(paused)
	fresh := dial(&recoveredCert)
	if ack := fresh.connect("pause-recovered"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
}
