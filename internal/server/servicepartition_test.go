package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

// TCP 代理不解密 TLS；仅丢弃到 a 复制监听的字节，反向流及 a 主动连接
// b/c 的路径保持开放。它模拟单向复制入口黑洞，不模拟双向断网或停进程。
type ingressPartitionProxy struct {
	ln      net.Listener
	backend string
	blocked atomic.Bool
	dropped atomic.Int64
	mu      sync.Mutex
	closed  bool
	conns   map[net.Conn]bool
	wg      sync.WaitGroup
}

func newIngressPartitionProxy(t *testing.T, backend string) *ingressPartitionProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &ingressPartitionProxy{ln: ln, backend: backend, conns: map[net.Conn]bool{}}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			incoming, err := ln.Accept()
			if err != nil {
				return
			}
			p.wg.Add(1)
			go func() {
				defer p.wg.Done()
				defer incoming.Close()
				outgoing, err := net.DialTimeout("tcp", backend, time.Second)
				if err != nil {
					return
				}
				defer outgoing.Close()
				p.mu.Lock()
				if p.closed {
					p.mu.Unlock()
					return
				}
				p.conns[incoming] = true
				p.conns[outgoing] = true
				p.mu.Unlock()
				defer func() { p.mu.Lock(); delete(p.conns, incoming); delete(p.conns, outgoing); p.mu.Unlock() }()
				returned := make(chan struct{})
				go func() { defer close(returned); _, _ = io.Copy(incoming, outgoing); _ = incoming.Close() }()
				buf := make([]byte, 32*1024)
				for {
					n, err := incoming.Read(buf)
					if n > 0 {
						if p.blocked.Load() {
							p.dropped.Add(int64(n))
						} else {
							if _, writeErr := outgoing.Write(buf[:n]); writeErr != nil {
								break
							}
						}
					}
					if err != nil {
						break
					}
				}
				_ = outgoing.Close()
				<-returned
			}()
		}
	}()
	t.Cleanup(func() {
		p.mu.Lock()
		p.closed = true
		p.mu.Unlock()
		_ = ln.Close()
		p.closeConnections()
		p.wg.Wait()
	})
	return p
}

func (p *ingressPartitionProxy) closeConnections() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for conn := range p.conns {
		_ = conn.Close()
	}
}

func TestServicePermissionAsymmetricIngressPartition(t *testing.T) {
	ids := []string{"a", "b", "c"}
	pki := mintResizePKI(t, ids)
	peers := map[string]string{}
	replicas := map[string]uint64{}
	for i, id := range ids {
		peers[id], replicas[id] = freeAddr(t), uint64(i+1)
	}
	backend := peers["a"]
	proxy := newIngressPartitionProxy(t, backend)
	peers["a"] = proxy.ln.Addr().String()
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
				Peers: peers, Replicas: replicas, SessionShards: 1, PumpInterval: config.Duration(50 * time.Millisecond),
			}
			if id == "a" {
				c.Cluster.Replication.Addr = backend
			}
		})
		r.logw = &logs
		rigs = append(rigs, r)
	}
	a := rigs[0]
	cert := a.issue("partition-device")
	recoveredCert := a.issue("partition-recovered")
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
	client, err := a.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := client.connect("partition-device"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}

	proxy.blocked.Store(true)
	// 保持所有服务器和客户端监听运行，只破坏 a 的复制入站方向。
	if err := a.s.renewServicePermission(time.Second); err == nil {
		t.Fatal("复制入站黑洞仍取得多数派确认")
	}
	deadline = time.Now().Add(clusterServiceLeaseTTL + 5*time.Second)
	for a.s.deviceServiceAllowed() {
		if time.Now().After(deadline) {
			t.Fatal("单向隔离节点许可未过期")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if proxy.dropped.Load() == 0 {
		t.Fatal("没有实际丢弃网络数据")
	}
	client.send(&packet.Pingreq{})
	if p, err := client.recv(); err == nil || (!errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed)) {
		t.Fatalf("隔离后旧连接未关闭: %v %v", p, err)
	}
	if code, raw := a.adminReq(t, "GET", "/api/admin/v1/things/partition-device/shadow", nil); code != 503 {
		t.Fatal(code, string(raw))
	}
	// 存活多数派仍能形成读屏障并续约，不能用整个集群都停服冒充围栏成功。
	// a 原来若是 leader，这一刻可能正在换届，读会被立即丢弃而不是等到期限；产品里由
	// 续约循环再试，这里同样在原来的 5 秒之内重试。
	for _, r := range rigs[1:] {
		deadline = time.Now().Add(5 * time.Second)
		for {
			err := r.s.renewServicePermission(max(time.Until(deadline), time.Second))
			if time.Now().After(deadline) {
				t.Fatal("存活多数派 5 秒内不能服务", err)
			}
			if err == nil && r.s.deviceServiceAllowed() {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	shadowPath := "/api/admin/v1/things/partition-device/shadow"
	patch := json.RawMessage(`{"state":{"reported":{"partition":"majority"}}}`)
	if code, raw := rigs[1].adminReq(t, "PUT", shadowPath, patch); code != 200 {
		t.Fatal("存活多数派无法提交影子", code, string(raw))
	}
	proxy.blocked.Store(false)
	// 丢失的 TLS 字节不能续传，关闭旧流后由真实传输重新握手建链。
	proxy.closeConnections()
	// 整个恢复（许可续约、分片就绪、建连与接纳）仍限在原来的 15 秒内。
	deadline = time.Now().Add(15 * time.Second)
	for !a.s.deviceServiceAllowed() || !a.s.shardsReady(context.Background()) {
		if time.Now().After(deadline) {
			t.Fatal("网络恢复后15秒内未恢复服务许可", a.s.ready.NotReady())
		}
		time.Sleep(25 * time.Millisecond)
	}
	connectDeviceWithin(t, func() (*mqttClient, error) { return a.dial(&recoveredCert) },
		"partition-recovered", time.Until(deadline))
	code, raw := a.adminReq(t, "GET", shadowPath, nil)
	var document struct {
		Version uint64 `json:"version"`
		State   struct {
			Reported struct {
				Partition string `json:"partition"`
			} `json:"reported"`
		} `json:"state"`
	}
	if err := json.Unmarshal(raw, &document); err != nil || code != 200 || document.Version != 1 || document.State.Reported.Partition != "majority" {
		t.Fatal("恢复节点未读到隔离期间已确认写入", code, string(raw), err)
	}
}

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
	for !a.s.deviceServiceAllowed() || !a.s.shardsReady(context.Background()) {
		if time.Now().After(deadline) {
			t.Fatal("多数派恢复后许可或分片未就绪", a.s.ready.NotReady())
		}
		time.Sleep(25 * time.Millisecond)
	}
	connectDeviceWithin(t, func() (*mqttClient, error) { return a.dial(&recoveredCert) },
		"quorum-recovered", 15*time.Second)
}
