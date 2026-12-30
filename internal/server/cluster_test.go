package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/registry"
	"github.com/itmisx/open-iot-core/internal/store"
)

// 集群模式的装配（CLU-067 至 CLU-074）。
//
// 这里是**单节点的集群**：voters 为 1，投票者名单只有自己。它和
// standalone 不是同一条路径——命令要经过真的共识组、线格式、TLS 监听与
// 追平循环，只是多数派恰好是一个人。三个进程的那套在
// tests/cluster/run.sh，不进门禁（要 openssl，要等选举）。

var (
	freeAddrMu   sync.Mutex
	freeAddrSeen = map[string]bool{}
)

// freeAddr 取一个当前空闲的本地地址。
//
// 复制组的监听地址要写进投票者名单，所以不能用 :0 让内核挑——
// 名单里必须是别人能拨过来的那个地址。
//
// 发过的端口不再发第二次：端口在监听关闭后立刻归还系统，Linux 会把刚还回去的
// 那个又分出来，两个节点拿到同一个地址就起不来（CI 上撞过，与 internal/cluster
// 里那份同一个道理）。
func freeAddr(t *testing.T) string {
	t.Helper()
	freeAddrMu.Lock()
	defer freeAddrMu.Unlock()
	for range 64 {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		if !freeAddrSeen[addr] {
			freeAddrSeen[addr] = true
			return addr
		}
	}
	t.Fatal("连续 64 次都拿到已经用过的端口")
	return ""
}

// mintReplicationPKI 签一条复制用的信任链。
//
// 与设备 CA 无关（CLU-068）：共用的话，拿一张设备证书就能冒充节点。
// 证书的 CommonName 是节点 ID（CLU-069 要求握手时按它认身份），
// SAN 含 localhost 与 127.0.0.1 供拨号侧做主机名校验。
func mintReplicationPKI(t *testing.T, nodeID string) (certFile, keyFile, caFile string) {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "replication-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: nodeID},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{
			x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth,
		},
		DNSNames:    []string{"localhost"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}

	certFile = filepath.Join(dir, "node.pem")
	keyFile = filepath.Join(dir, "node.key")
	caFile = filepath.Join(dir, "ca.pem")
	write := func(path, blockType string, der []byte) {
		if err := os.WriteFile(path,
			pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(certFile, "CERTIFICATE", der)
	write(keyFile, "EC PRIVATE KEY", keyDER)
	write(caFile, "CERTIFICATE", caDER)
	return certFile, keyFile, caFile
}

// clusterConfig 把一份配置改成单节点集群。
func clusterConfig(t *testing.T, cfg *config.Config, nodeID string) {
	t.Helper()
	certFile, keyFile, caFile := mintReplicationPKI(t, nodeID)
	cfg.Node.ID = nodeID
	cfg.Node.Mode = config.ModeBootstrap
	cfg.Cluster.Voters = 1
	cfg.Cluster.Replication = config.ReplicationConfig{
		Addr:         freeAddr(t),
		CertFile:     certFile,
		KeyFile:      keyFile,
		CAFile:       caFile,
		PumpInterval: config.Duration(50 * time.Millisecond),
	}
	cfg.Cluster.Replication.Peers = map[string]string{
		nodeID: cfg.Cluster.Replication.Addr,
	}
	// 副本号映射：共识库按 uint64 认成员（CLU-002 修订）。
	cfg.Cluster.Replication.Replicas = map[string]uint64{nodeID: 1}
}

// TestClusterModeWritesThroughTheLog 集群模式下写入经复制日志，
// 冷层与热视图都跟着走。
//
// 单机那条路径（LocalStore 直接追加一副本组）不经过线格式、不经过
// 共识组、不经过追平循环。这条测试是唯一在门禁里走那三样的。
func TestClusterModeWritesThroughTheLog(t *testing.T) {
	r := newTestRig(t, func(cfg *config.Config) { clusterConfig(t, cfg, "n1") })
	r.start()

	ctx := context.Background()
	// 起步策略由 init 写成文件，集群下由 bootstrap 节点导入（CLU-074）。
	// 它应当已经在日志里，于是能直接拿来绑设备。
	if _, ok := r.s.reg2.PolicySetID("device"); !ok {
		t.Fatal("bootstrap 节点没有导入文件化注册表里的策略")
	}

	if err := r.s.reg2.PutThing(ctx, registry.Thing{
		Name: "lamp-1", PolicyName: "device",
		Attributes: map[string]string{"site": "sh"},
	}); err != nil {
		t.Fatalf("集群模式下写设备失败: %v", err)
	}

	// 冷层读得到完整记录（CLU-065：记录与热视图在同一条日志里）
	got, err := r.s.reg2.GetThing("lamp-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Attributes["site"] != "sh" || got.PolicyName != "device" {
		t.Fatalf("读回 = %+v", got)
	}
	// 热视图也要有
	if _, ok := r.s.store.View().Thing("lamp-1"); !ok {
		t.Error("热视图里没有这台设备")
	}
	// revision 推进了，而且是日志序号
	if rev := r.s.store.View().Revision(); rev < 2 {
		t.Errorf("revision = %d，至少该有导入的策略加这台设备", rev)
	}
	// applied index 必须随冷层落盘，且等于视图的 revision（CLU-109）。没有它，
	// 状态机重启时只能报 0，而早于快照的日志不会重放——后果是丢数据，不是慢；
	// 两者不等时也没有任何东西会报错。
	raw, err := r.s.kv.Get(store.MetaRevisionKey())
	if err != nil {
		t.Fatalf("冷层里没有 applied index：%v", err)
	}
	if got, want := meta.DecodeRevision(raw), r.s.store.View().Revision(); got != want {
		t.Errorf("冷层 applied index = %d，视图 revision = %d", got, want)
	}
	// 复制日志落在 data dir 的 raft/ 下，与冷层分开（DirRaft 的理由：
	// 冷层可以从日志重建，反过来不行，所以"备份冷层"与"备份日志"
	// 不该是同一次操作）。
	//
	// 只断言那个目录非空，不钉具体文件名：日志的内部布局归共识库管
	// （换库之后它是 dragonboat 的 LogDB），钉文件名等于把库的实现
	// 细节写进用例，而那会在下一次升级时报假红。
	ents, err := os.ReadDir(filepath.Join(r.dd.Root(), "raft"))
	if err != nil || len(ents) == 0 {
		t.Errorf("raft 目录里没有复制日志: %v（%d 项）", err, len(ents))
	}
}

// TestStandaloneRejectsReplicationConfig 单机写了复制配置要报错。
//
// 忽略它的后果是：那份配置看起来像在跑集群，而进程其实是单机——
// 「不能把单机进程说成高可用」（RMAP-004）只有在配置层面也拦住
// 才守得住（CLU-070）。
func TestStandaloneRejectsReplicationConfig(t *testing.T) {
	cfg := config.Default()
	cfg.Node.DataDir = t.TempDir()
	cfg.Cluster.Replication.Addr = "127.0.0.1:7000"
	err := cfg.Validate()
	if err == nil {
		t.Fatal("standalone 写了复制配置应当被拒")
	}
	if !strings.Contains(err.Error(), "cluster.replication") {
		t.Errorf("错误没指向那个字段: %v", err)
	}
}

// TestLoadReplicationTLSRejectsBadMaterial 证书材料不对要在启动时报错。
func TestLoadReplicationTLSRejectsBadMaterial(t *testing.T) {
	certFile, keyFile, caFile := mintReplicationPKI(t, "n1")
	bogus := filepath.Join(t.TempDir(), "bogus.pem")
	if err := os.WriteFile(bogus, []byte("这不是 PEM"), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		rep  config.ReplicationConfig
	}{
		{"证书读不了", config.ReplicationConfig{
			CertFile: filepath.Join(t.TempDir(), "missing.pem"), KeyFile: keyFile, CAFile: caFile,
		}},
		{"私钥不匹配", config.ReplicationConfig{
			CertFile: certFile, KeyFile: bogus, CAFile: caFile,
		}},
		{"CA 读不了", config.ReplicationConfig{
			CertFile: certFile, KeyFile: keyFile,
			CAFile: filepath.Join(t.TempDir(), "missing-ca.pem"),
		}},
		{"CA 里没有证书", config.ReplicationConfig{
			CertFile: certFile, KeyFile: keyFile, CAFile: bogus,
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := loadReplicationTLS(&c.rep); err == nil {
				t.Error("应当被拒")
			}
		})
	}
	// 正常材料要能装起来
	ok := config.ReplicationConfig{CertFile: certFile, KeyFile: keyFile, CAFile: caFile}
	cfg, err := loadReplicationTLS(&ok)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Certificates) != 1 || cfg.RootCAs == nil || cfg.ClientCAs == nil {
		t.Errorf("装出来的 TLS 配置不完整: %+v", cfg)
	}
}

// TestRestartKeepsEveryRecordKind 重启后三类记录都要在热视图里（P2）。
//
// 只验一台设备不够：热视图是由 registry 扫冷层重建的，而"重建时漏了
// 一类记录"的表现是那一类对象静默消失——策略漏了，所有设备都连不上；
// 证书漏了，整批设备连不上。所以三类都要断言。
//
// 同一次重启还钉住一条只在真 k8s 上显形过的缺陷：`node.mode` 在编排里按序号
// 算死，0 号 Pod 重建时仍是 bootstrap，而集群早已存在、leader 多半是别人。
// 启动路径若无条件等「自己是 leader」就永远等不到，表现为 CrashLoopBackOff。
// 用例里起不了第二个节点来抢 leader，所以验的是判据本身：带着已有数据
// （initialRev 非零）的 bootstrap 节点必须认出这不是首次启动。
func TestRestartKeepsEveryRecordKind(t *testing.T) {
	r := newTestRig(t, func(cfg *config.Config) { clusterConfig(t, cfg, "n1") })
	r.start()
	ctx := context.Background()

	if err := r.s.reg2.PutPolicy(ctx, "device", []byte(policyFullAccess)); err != nil {
		t.Fatal(err)
	}
	if err := r.s.reg2.PutThing(ctx, registry.Thing{
		Name: "lamp-1", PolicyName: "device",
	}); err != nil {
		t.Fatal(err)
	}
	if r.s.initialRev != 0 {
		t.Fatalf("首次启动的 initialRev = %d，期望 0", r.s.initialRev)
	}
	wantRev := r.s.store.View().Revision()
	addr := r.cfg.Cluster.Replication.Addr
	r.stop()

	cfg := r.cfg
	clusterConfig(t, &cfg, "n1")
	cfg.Node.DataDir = r.cfg.Node.DataDir
	cfg.Node.Mode = config.ModeBootstrap // 编排按序号算死，重建时仍是它
	cfg.Cluster.Replication.Addr = addr
	cfg.Cluster.Replication.Peers = map[string]string{"n1": addr}
	cfg.Cluster.Replication.Replicas = map[string]uint64{"n1": 1}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	again := &testRig{t: t, cfg: cfg, dd: r.dd, mf: r.mf}
	again.start()

	if again.s.initialRev == 0 {
		t.Fatal("重启后 initialRev 仍是 0：冷层里的 applied index 没读回来，" +
			"启动路径会把这次当成首次 bootstrap 而去等自己当选")
	}

	view := again.s.store.View()
	if _, ok := view.Thing("lamp-1"); !ok {
		t.Error("重启后热视图里没有设备")
	}
	// 设备绑的那套策略必须既有编号（冷层给）又有编译结果（热视图给）：
	// 少任何一层，registry 的写入前校验就会判"策略不存在"，而它明明在
	// 冷层里（CLU-072 是同一类）。
	psid := view.ThingPolicySet("lamp-1")
	if psid == 0 {
		t.Fatal("重启后设备没有策略集编号")
	}
	if _, ok := view.PolicySet(psid); !ok {
		t.Error("重启后热视图里没有策略集；策略漏了的表现是所有设备都连不上")
	}
	if got := view.Revision(); got != wantRev {
		t.Errorf("重启后 revision = %d，期望 %d", got, wantRev)
	}
}

// TestLateBindPointsFailLoudly 钉住装配期后置绑定点在绑定之前**报错而不是
// 静默成功**（CLU-196）。
//
// 这一条拦的是一个已经发生过的形状：`lateMesh.Forward` 原先返回 nil，于是
// 绑定前要跨节点投的那批帧被悄悄丢掉并报成功——订阅方收不到，发布方看不到
// 异常，事件与指标里都没有痕迹。而同一个文件里 `OnReceive` 的注释自己写着
// 「回调丢掉的后果是订阅成功但收不到」。
//
// 判据是**一个共同的哨兵错误**（errNotBound），不是「随便返回点什么」：
// 装配期的绑定点有两类——回落本地是正确语义的那一类（sessionSwitch、
// SwitchableOwnership），和没有本地等价物、只能报错的这一类（lateGroup、
// lateMesh）。统一哨兵让第二类不会再各自长出第三种行为。
func TestLateBindPointsFailLoudly(t *testing.T) {
	t.Run("复制组", func(t *testing.T) {
		var g lateGroup
		err := g.Propose([]byte("x"))
		if !errors.Is(err, errNotBound) {
			t.Fatalf("绑定前 Propose 的错误是 %v，期望匹配 errNotBound", err)
		}
	})

	t.Run("mesh 转发", func(t *testing.T) {
		m := &lateMesh{self: "node-1"}
		err := m.Forward(context.Background(),
			[]cluster.NodeID{"node-2"}, []cluster.Frame{{Topic: "t"}})
		if !errors.Is(err, errNotBound) {
			t.Fatalf("绑定前 Forward 的错误是 %v，期望匹配 errNotBound"+
				"（返回 nil 就是把帧丢了还报成功）", err)
		}
	})

	t.Run("mesh 查询", func(t *testing.T) {
		m := &lateMesh{self: "node-1"}
		res, err := m.Query(context.Background(),
			[]cluster.NodeID{"node-2"}, cluster.AdminQuery{})
		if !errors.Is(err, errNotBound) {
			t.Fatalf("绑定前 Query 的错误是 %v，期望匹配 errNotBound"+
				"（返回 nil,nil 会被扇出层当成「这些节点没有结果」，"+
				"而 ARCH-041 要的是 partial）", err)
		}
		if res != nil {
			t.Fatalf("绑定前 Query 还返回了 %d 条结果", len(res))
		}
	})
}
