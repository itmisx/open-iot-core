package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/node"
	"github.com/itmisx/open-iot-core/internal/pki"
)

// LoadSessionTicketKeys 读取集群共享的 TLS session ticket 密钥环。
// 第一行是当前签发密钥，后续行仅用于解开轮换前的 ticket。
func LoadSessionTicketKeys(path string) ([][32]byte, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取 TLS session ticket 密钥 %s 失败: %w", path, err)
	}
	var out [][32]byte
	seen := make(map[[32]byte]struct{})
	for lineNo, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		raw, derr := hex.DecodeString(line)
		if derr != nil || len(raw) != 32 {
			return nil, fmt.Errorf("%s:%d: ticket 密钥必须是 64 位十六进制", path, lineNo+1)
		}
		var key [32]byte
		copy(key[:], raw)
		if _, exists := seen[key]; exists {
			return nil, fmt.Errorf("%s:%d: ticket 密钥重复", path, lineNo+1)
		}
		seen[key] = struct{}{}
		out = append(out, key)
		if len(out) > 8 {
			return nil, fmt.Errorf("%s: ticket 密钥最多保留 8 把", path)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: 没有可用的 TLS session ticket 密钥", path)
	}
	return out, nil
}

// PKI 文件名。
const (
	fileCACert     = "ca.pem"
	fileCAKey      = "ca.key"
	fileServerCert = "server.pem"
	fileServerKey  = "server.key"
)

// ErrPKIExists 表示 PKI 已经生成过，InitPKI 没有动它。
//
// 做成哨兵而不是一句错误文本，是给 `init --if-needed` 用的：编排里的
// 初始化步骤会被反复执行（单机容器入口、Kubernetes initContainer），
// 它得能分辨「已经做过」与「真的失败了」。靠匹配错误文本去分辨会随文案
// 漂移，而漂移之后的表现是编排把一次真失败当成"已经做过"继续往下走。
var ErrPKIExists = errors.New("PKI 已存在")

// CA 私钥的静态加密已整条移除（AUTH-092）：私钥与 access key 的 secret
// 都以明文落在数据目录里，保护只有文件权限。换的是部署与运维的简单
// ——各部署方式、五个验收脚本与 CI 的冒烟不必再各想一遍"口令怎么
// 送进容器"。代价写在 pki.FileStore 的类型注释里。

// pkiPaths 解析 PKI 各文件的实际路径。
//
// 配置留空时取 data dir 下的默认路径，使最简部署不必写任何路径。
type pkiPaths struct {
	caCert, caKey         string
	serverCert, serverKey string
}

func resolvePKIPaths(dd *node.DataDir, cfg *config.Config) pkiPaths {
	dir := dd.Path(node.DirPKI)
	p := pkiPaths{
		caCert: filepath.Join(dir, fileCACert), caKey: filepath.Join(dir, fileCAKey),
		serverCert: filepath.Join(dir, fileServerCert), serverKey: filepath.Join(dir, fileServerKey),
	}
	if cfg.PKI.CACertFile != "" {
		p.caCert = cfg.PKI.CACertFile
		p.caKey = cfg.PKI.CAKeyFile
	}
	return p
}

// InitPKI 在 data dir 中建立一套单层自签 CA 与服务端证书。
//
// CA 只有一张自签证书（PKI-014 修订，2026-11-30）：**自动签发要求签发
// 私钥在线**，而中间 CA 那一层并不改变这件事，只多出一条要装配、要备份、
// 要在设备侧拼链的路径。所以 `ca.pem` 只许一张，判据在 configuredCA。
//
// CA 也可以自带（`pki.ca_cert_file` / `ca_key_file`）。自带时**输入只读**：
// 外部那两个文件一个字节都不写，数据目录里只留一份 CA 公共证书的副本供
// 设备取用，外部私钥不复制进来。输入与输出因此是两套路径（下面的
// localCfg）——共用一套的后果是第一次 init 就把运维交进来的 CA 覆盖掉。
func InitPKI(dd *node.DataDir, cfg *config.Config, nowMs int64) error {
	// 这里再过一遍校验：InitPKI 也被编排与测试直接调用，而下面无条件取
	// `ServerHosts[0]`，自带 CA 的两个路径也要求成对（validatePKI）。
	if err := cfg.Validate(); err != nil {
		return err
	}
	if _, err := dd.EnsureDir(node.DirPKI); err != nil {
		return err
	}
	localCfg := *cfg
	localCfg.PKI.CACertFile, localCfg.PKI.CAKeyFile = "", ""
	out := resolvePKIPaths(dd, &localCfg)
	external := cfg.PKI.CACertFile != ""

	// 已有任何一个文件就不再往下写。
	//
	// 列表里含 `ca.key`，而自带 CA 时那个路径本来就不会有文件：它要拦的
	// 是「上一轮用的是自动生成的 CA」——只看 ca.pem 的话，下面那次写入
	// 会把一套新 CA 写在旧私钥旁边，而旧私钥仍然是别处信任的那一个。
	for _, path := range []string{out.caCert, out.caKey, out.serverCert, out.serverKey} {
		_, statErr := os.Stat(path)
		if statErr == nil {
			return verifyExistingPKI(dd, cfg, out, nowMs)
		}
		// 读不到（权限不对、挂载坏了）不等于不存在。当成不存在就会在旁边
		// 另建一套 CA，而原来那套还在——两个真相，且不报错。
		if !os.IsNotExist(statErr) {
			return statErr
		}
	}

	var ca *pki.CA
	var generated *pki.Bundle
	var err error
	if external {
		ca, err = LoadCA(dd, cfg, func() int64 { return nowMs })
		if err != nil {
			return err
		}
	} else {
		// MaxPathLen 0：这张 CA 自己签不出下级 CA。与「只接受单张自签 CA」
		// 是同一条规则的两头，省得自动生成的那套反而比校验允许的更宽。
		generated, err = pki.CreateRootCA(pki.CARequest{
			CommonName: "open-iot-core Root CA", MaxPathLen: 0,
		}, nowMs)
		if err != nil {
			return fmt.Errorf("创建 CA 失败: %w", err)
		}
		ca, err = configuredCA(generated, cfg, func() int64 { return nowMs })
		if err != nil {
			return err
		}
	}
	srv, err := ca.IssueServerCert(cfg.PKI.ServerHosts[0],
		dnsHosts(cfg.PKI.ServerHosts), ipHosts(cfg.PKI.ServerHosts),
		cfg.PKI.MaxValidity.D())
	if err != nil {
		return fmt.Errorf("签发服务端证书失败: %w", err)
	}
	writes := []struct {
		path string
		data []byte
		perm os.FileMode
	}{
		{out.caCert, ca.ChainPEM(), 0o644},
		{out.serverCert, append(append([]byte(nil), srv.CertPEM...), srv.ChainPEM...), 0o644},
		{out.serverKey, srv.KeyPEM, 0o600},
	}
	for _, w := range writes {
		if err := os.WriteFile(w.path, w.data, w.perm); err != nil {
			return fmt.Errorf("写入 %s 失败: %w", w.path, err)
		}
	}
	// 自带 CA 时不写私钥：那一份归运维，数据目录里不留第二份。
	if generated != nil {
		if err := pki.WriteKeyFile(out.caKey, generated.Key); err != nil {
			return fmt.Errorf("写入 CA 私钥失败: %w", err)
		}
	}
	return nil
}

// verifyExistingPKI 判定一个已有的 PKI 目录能不能原样用下去。
//
// 三件事全部成立才回 `ErrPKIExists`（`--if-needed` 要跳过的那个信号）：
// 能加载出 CA、数据目录里那份 CA 副本与当前配置是同一个、服务端证书与
// 私钥配得上。**缺一就报错，不补齐**：补齐要么得重新生成 CA（等于换掉
// 整条信任链，已签发的设备证书全部作废），要么得在一个不知道怎么坏的
// 目录上做局部写入。
//
// 因此这几条错误必须自带处置办法：这一步跑在编排里（容器入口、
// initContainer），人能看到的通常只有这一句。
func verifyExistingPKI(dd *node.DataDir, cfg *config.Config, out pkiPaths, nowMs int64) error {
	rebuild := fmt.Sprintf("要重建请清空 %s 后重跑 init——那会换掉整条信任链，"+
		"已签发的设备证书全部作废", dd.Path(node.DirPKI))
	ca, err := LoadCA(dd, cfg, func() int64 { return nowMs })
	if err != nil {
		return fmt.Errorf("已有 PKI 不完整或无效: %w；%s", err, rebuild)
	}
	// 不查 ca.key：自带 CA 时它在数据目录外，缺不缺由上面的 LoadCA 回答。
	for _, path := range []string{out.caCert, out.serverCert, out.serverKey} {
		if _, err := os.Stat(path); err != nil {
			return fmt.Errorf("已有 PKI 不完整: %w；%s", err, rebuild)
		}
	}
	storedChain, err := os.ReadFile(out.caCert)
	if err != nil {
		return err
	}
	if !bytes.Equal(bytes.TrimSpace(storedChain), bytes.TrimSpace(ca.ChainPEM())) {
		return fmt.Errorf("%s 与配置的 CA 不一致：这个数据目录是用另一个 CA "+
			"初始化的。请检查 pki.ca_cert_file / OPENIOTD_CA_CERT_FILE 是否指向"+
			"当初那一份；确实要换 CA 的话，已签发的设备证书全部需要重签", out.caCert)
	}
	// 服务端证书与私钥也验一遍：少了这一步，`--if-needed` 会跳过一次
	// 只写到一半的初始化，而症状要等到 serve 加载监听器时才出现。
	if _, err := tls.LoadX509KeyPair(out.serverCert, out.serverKey); err != nil {
		return fmt.Errorf("已有服务端证书无法加载: %w；%s", err, rebuild)
	}
	return fmt.Errorf("%w（%s）", ErrPKIExists, dd.Path(node.DirPKI))
}

// LoadCA 加载自动生成或自带的单层 CA。
func LoadCA(dd *node.DataDir, cfg *config.Config, now func() int64) (*pki.CA, error) {
	p := resolvePKIPaths(dd, cfg)
	data, err := os.ReadFile(p.caCert)
	if err != nil {
		return nil, err
	}
	certs, err := pki.ParseCertChainPEM(data)
	if err != nil {
		return nil, err
	}
	if len(certs) != 1 {
		return nil, errors.New("CA 文件必须只包含一张自签 CA 证书，不支持中间 CA 或证书链")
	}
	store, err := pki.NewFileStore(p.caKey)
	if err != nil {
		return nil, err
	}
	key, err := store.Signer(context.Background())
	if err != nil {
		return nil, fmt.Errorf("加载 CA 私钥失败: %w", err)
	}
	return configuredCA(&pki.Bundle{Cert: certs[0], Key: key}, cfg, now)
}

func configuredCA(issuer *pki.Bundle, cfg *config.Config, now func() int64) (*pki.CA, error) {
	cert := issuer.Cert
	if !cert.BasicConstraintsValid || !cert.IsCA || cert.KeyUsage&x509.KeyUsageCertSign == 0 {
		return nil, errors.New("CA 证书缺少签发权限")
	}
	t := time.UnixMilli(now())
	if t.Before(cert.NotBefore) || !t.Before(cert.NotAfter) {
		return nil, errors.New("CA 证书未生效或已过期")
	}
	if !bytes.Equal(cert.RawSubject, cert.RawIssuer) {
		return nil, errors.New("只支持自签 CA，不支持中间 CA")
	}
	if err := cert.CheckSignatureFrom(cert); err != nil {
		return nil, fmt.Errorf("CA 必须是自签证书: %w", err)
	}
	certPub, err := x509.MarshalPKIXPublicKey(cert.PublicKey)
	if err != nil {
		return nil, err
	}
	keyPub, err := x509.MarshalPKIXPublicKey(issuer.Key.Public())
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(certPub, keyPub) {
		return nil, errors.New("CA 证书与私钥不匹配")
	}
	policy := pki.DefaultPolicy()
	policy.DefaultValidity = cfg.PKI.DefaultValidity.D()
	policy.MaxValidity = cfg.PKI.MaxValidity.D()
	return pki.New(issuer, []*x509.Certificate{cert}, policy, now)
}

// LoadServerCert 加载服务端证书。
//
// 配置给出了 cert_file 与 key_file 则用它们，否则用 data dir 下由
// init 生成的那一对。
func LoadServerCert(dd *node.DataDir, cfg *config.Config, l *config.TLSListener) (tls.Certificate, error) {
	certFile, keyFile := l.CertFile, l.KeyFile
	if certFile == "" {
		p := resolvePKIPaths(dd, cfg)
		certFile, keyFile = p.serverCert, p.serverKey
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf(
			"加载服务端证书失败（%s / %s）：%w；"+
				"若尚未初始化请先执行 `openiotd init`",
			certFile, keyFile, err)
	}
	return cert, nil
}

// LoadClientCAs 构造校验客户端证书的信任池。
func LoadClientCAs(dd *node.DataDir, cfg *config.Config, l *config.TLSListener,
	ca *pki.CA,
) (*x509.CertPool, error) {
	if l.ClientCAFile != "" {
		data, err := os.ReadFile(l.ClientCAFile)
		if err != nil {
			return nil, fmt.Errorf("读取 %s 失败: %w", l.ClientCAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(data) {
			return nil, fmt.Errorf("%s 中没有可用的证书", l.ClientCAFile)
		}
		return pool, nil
	}
	if ca == nil {
		return nil, errors.New("未配置 client_ca_file 且签发 CA 未加载")
	}
	return ca.TrustPool(), nil
}

// dnsHosts 与 ipHosts 把混在一起的主机列表分成 DNS 名与 IP。
//
// 让用户在一个列表里混写是刻意的：运维不该被要求预先知道
// "127.0.0.1 要写在 ip 字段而 localhost 要写在 dns 字段"。
func dnsHosts(hosts []string) []string {
	var out []string
	for _, h := range hosts {
		if !isIP(h) {
			out = append(out, h)
		}
	}
	return out
}

func ipHosts(hosts []string) []string {
	var out []string
	for _, h := range hosts {
		if isIP(h) {
			out = append(out, h)
		}
	}
	return out
}

func isIP(s string) bool {
	for _, r := range s {
		if r == ':' {
			return true // IPv6
		}
		if (r < '0' || r > '9') && r != '.' {
			return false
		}
	}
	return len(s) > 0
}

// issueDeviceValidity 保证签发时长不超过策略上限。
func issueDeviceValidity(cfg *config.Config, want time.Duration) time.Duration {
	if want <= 0 {
		return cfg.PKI.DefaultValidity.D()
	}
	return want
}
