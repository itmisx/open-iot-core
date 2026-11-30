package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/pki"
)

// TestCustomCAConfigCLI 走一遍「自带 CA」在命令行上的完整路径。
//
// 钉三件事，每一件都有过踩空的形状：
//
//  1. `init` 用外部 CA 签服务端证书，而**外部那两个文件一个字节都不动**。
//     输入与输出共用一套路径的话，第一次 init 就把运维交进来的 CA 覆盖掉，
//     而那是不可逆的——签过的设备证书全部作废。
//  2. 第二次 `init --if-needed` 要跳过而不是报错，否则编排（容器入口、
//     initContainer）每次起容器都失败。
//  3. `cert issue` 签出的证书确实由那张外部 CA 签发，导出的 `ca.pem`
//     就是它。少了这一条，「配了自带 CA」与「配了但没生效」在命令行上
//     看起来一模一样。
//
// 另外验 init 的「下一步」提示带上了 `--config`：自带 CA 的决定全在配置
// 文件里，提示里漏掉它，照着敲的第二条命令就回到默认 CA 上去了。
func TestCustomCAConfigCLI(t *testing.T) {
	isolateFromLocalNode(t)
	dir := t.TempDir()
	ca, err := pki.CreateRootCA(pki.CARequest{CommonName: "External CA"}, time.Now().UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	// 外部 CA 单独一个目录：与签发输出目录混在一起的话，`cert issue` 写出的
	// `ca.pem` 正好盖在输入的 `ca.pem` 上，于是「不覆盖输入」这条就验不出来了。
	caDir := filepath.Join(dir, "device-ca")
	if err := os.MkdirAll(caDir, 0o700); err != nil {
		t.Fatal(err)
	}
	certPath, keyPath := filepath.Join(caDir, "ca.pem"), filepath.Join(caDir, "ca.key")
	certPEM := pki.EncodeCertPEM(ca.Cert.Raw)
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := pki.WriteKeyFile(keyPath, ca.Key); err != nil {
		t.Fatal(err)
	}
	keyBefore, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatal(err)
	}

	cfgPath := filepath.Join(dir, "config.yaml")
	cfg := fmt.Sprintf("node:\n  data_dir: %q\npki:\n  ca_cert_file: %q\n  ca_key_file: %q\n",
		filepath.Join(dir, "data"), certPath, keyPath)
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}

	out := filepath.Join(dir, "devices")
	for _, args := range [][]string{
		{"init", "--config", cfgPath},
		{"init", "--config", cfgPath, "--if-needed"},
		{"cert", "issue", "--config", cfgPath, "--thing", "external-device",
			"--policy", "device-scoped", "--out", out},
	} {
		var stdout, stderr strings.Builder
		if code := run(args, &stdout, &stderr); code != 0 {
			t.Fatalf("%v: %s", args, stderr.String())
		}
		if args[0] == "init" && len(args) == 3 &&
			!strings.Contains(stdout.String(), "--config "+fmt.Sprintf("%q", cfgPath)) {
			t.Fatalf("init 的下一步提示没带上 --config:\n%s", stdout.String())
		}
	}

	// 外部材料原样未动。
	if after, err := os.ReadFile(certPath); err != nil || !bytes.Equal(after, certPEM) {
		t.Fatalf("外部 CA 证书被改写了: %v", err)
	}
	if after, err := os.ReadFile(keyPath); err != nil || !bytes.Equal(after, keyBefore) {
		t.Fatalf("外部 CA 私钥被改写了: %v", err)
	}
	// 外部私钥不进数据目录：那里只留一份 CA 公共证书的副本。
	if _, err := os.Stat(filepath.Join(dir, "data", "pki", "ca.key")); !os.IsNotExist(err) {
		t.Fatalf("外部 CA 私钥被复制进了数据目录: %v", err)
	}

	data, err := os.ReadFile(filepath.Join(out, "external-device.pem"))
	if err != nil {
		t.Fatal(err)
	}
	cert, err := pki.ParseCertPEM(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := cert.CheckSignatureFrom(ca.Cert); err != nil {
		t.Fatalf("设备证书不是那张外部 CA 签的: %v", err)
	}
	data, err = os.ReadFile(filepath.Join(out, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, certPEM) {
		t.Fatal("导出给设备的 CA 不是配置的那一张")
	}
}
