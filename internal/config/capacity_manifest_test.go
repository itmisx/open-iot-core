package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	yaml "go.yaml.in/yaml/v3"
)

func clusterK8sPath(t *testing.T, name string) string {
	t.Helper()
	p, err := filepath.Abs(filepath.Join("..", "..", "deploy", "k8s", name))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func benchScriptPath(t *testing.T, name string) string {
	t.Helper()
	p, err := filepath.Abs(filepath.Join("..", "..", "tests", "bench", name))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestConnectStageMTLSUsesCertificateAuth 防止归因脚本只在传输层要求客户端
// 证书，却在MQTT CONNECT阶段使用insecure-none。后者能量TLS密码学成本，但会
// 跳过证书状态、吊销、Thing与策略检查，不能叫完整mTLS建连结果。
func TestConnectStageMTLSUsesCertificateAuth(t *testing.T) {
	raw, err := os.ReadFile(benchScriptPath(t, "connect-stage-ab.sh"))
	if err != nil {
		t.Fatal(err)
	}
	script := string(raw)
	for _, want := range []string{
		`if [ "$MQTT_TLS" = 1 ] || [ "$MQTT_PROXY" = 1 ]; then`,
		"auth_mode=cert",
		"mode: $auth_mode",
		"transport=mtls-cert-auth",
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("mTLS归因脚本可能绕过证书认证: 缺少 %q", want)
		}
	}
	if strings.Contains(script,
		`mode: $([ "$MQTT_PROXY" = 1 ] && echo cert || echo insecure-none)`) {
		t.Fatal("mTLS归因脚本仍只为PROXY启用证书认证")
	}
}

// TestClusterK8sSharesTLSTicketKeys 锁住跨节点TLS恢复的部署链：prepare
// 生成一把集群共享key放进Secret，initContainer再把同一Secret复制到每个PVC。
// 任一环断掉都不影响正确性，只会让经LoadBalancer切换节点的重连静默退化成
// 全握手；单节点mTLS测试无法发现这种容量回退。
func TestClusterK8sSharesTLSTicketKeys(t *testing.T) {
	raw, err := os.ReadFile(clusterK8sPath(t, "10-config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw),
		"session_ticket_keys_file: /var/lib/openiotd/pki/session-ticket.keys") {
		t.Fatal("Kubernetes配置没有读取PVC中的共享TLS ticket key")
	}

	prepare, err := os.ReadFile(clusterK8sPath(t, "prepare.sh"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"openssl rand -hex 32", `--from-file="${OUT}/pki/session-ticket.keys"`,
		"create secret generic openiotd-device-ca",
	} {
		if !strings.Contains(string(prepare), want) {
			t.Fatalf("prepare.sh没有把共享ticket key写入Secret: 缺少 %q", want)
		}
	}

	stateful, err := os.ReadFile(clusterK8sPath(t, "30-statefulset.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	// 比对的是「整份 Secret 被复制进 PVC」这件事，而不是某一条 cp 的字面。
	// 种子那几行要原子（先拷到 pki.seeding 再 mv），所以路径名会变；
	// 要钉住的是 Secret 挂进来了、整个目录被拷走了、落点是 pki。
	for _, want := range []string{
		"cp -L /etc/openiotd/device-ca/*",
		"mv /var/lib/openiotd/pki.seeding /var/lib/openiotd/pki",
		"secretName: openiotd-device-ca",
		"mountPath: /etc/openiotd/device-ca",
	} {
		if !strings.Contains(string(stateful), want) {
			t.Fatalf("StatefulSet没有把共享ticket key复制到每个节点: 缺少 %q", want)
		}
	}
}

// TestClusterK8sConfigIsLoadable 让清单里那份内嵌配置过一遍真正的解析与
// 语义校验。
//
// 它拦两类错，都只在真集群上才会显形，而且都不是"YAML 语法错"：
// 一是键写错或已退场（严格模式只报 field not found，而清单是手写的）；
// 二是**只剩注释的小节**——`pki:` 下面若一行配置都不剩，那个键的值是
// null，而 null 与"没写这个键"在解析器那里不是一回事。节点 ID 与 mode
// 由 StatefulSet 经环境变量注入，这里补齐后再校验，否则证明的只是
// 字段拼写对。
func TestClusterK8sConfigIsLoadable(t *testing.T) {
	raw, err := os.ReadFile(clusterK8sPath(t, "10-config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var cm struct {
		Data map[string]string `yaml:"data"`
	}
	if err := yaml.Unmarshal(raw, &cm); err != nil {
		t.Fatal(err)
	}
	embedded := cm.Data["openiotd.yaml"]
	if embedded == "" {
		t.Fatal("ConfigMap 里没有 openiotd.yaml")
	}
	cfg, err := Decode(strings.NewReader(embedded))
	if err != nil {
		t.Fatalf("清单里的配置 openiotd 解析不了: %v", err)
	}
	cfg.Node.ID = "openiotd-0"
	cfg.Node.Mode = ModeBootstrap
	if err := cfg.Validate(); err != nil {
		t.Fatalf("清单里的配置过不了语义校验: %v", err)
	}
	// 只剩注释的小节不得把默认值抹掉：server_hosts 在 k8s 下不生效
	// （SAN 由 prepare.sh 定死），但它仍须保持默认值，否则校验就红在
	// 一个与部署无关的地方。
	if len(cfg.PKI.ServerHosts) == 0 {
		t.Error("pki 段只剩注释之后 server_hosts 被抹成了空")
	}
	rep := cfg.Cluster.Replication
	if cfg.Cluster.Voters != 3 || len(rep.Peers) != 3 || len(rep.Replicas) != 3 {
		t.Fatalf("拓扑不是三节点: voters=%d peers=%d replicas=%d",
			cfg.Cluster.Voters, len(rep.Peers), len(rep.Replicas))
	}
}
