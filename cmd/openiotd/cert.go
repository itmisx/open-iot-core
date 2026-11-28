package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/node"
	"github.com/itmisx/open-iot-core/internal/server"
)

const certUsage = `用法：
  openiotd cert issue  --thing <名字> --policy <策略名> [参数]
  openiotd cert revoke --fingerprint <指纹> [--reason <原因>] [--offline]

节点在运行时，两条命令都经管理面生效（即时，PKI-030）；节点没起时 issue 退回
写文件化注册表，随下一次启动导入，而 revoke 必须显式 --offline。
`

func runCert(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, certUsage)
		return fmt.Errorf("须给出子命令 issue 或 revoke")
	}
	switch args[0] {
	case "issue":
		return runCertIssue(args[1:], stdout)
	case "revoke":
		return runCertRevoke(args[1:], stdout)
	default:
		fmt.Fprint(os.Stderr, certUsage)
		return fmt.Errorf("未知的 cert 子命令 %q", args[0])
	}
}

func runCertIssue(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("openiotd cert issue", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	thing := fs.String("thing", "", "设备名（必填）")
	cn := fs.String("cn", "", "证书通用名，默认取设备名")
	policy := fs.String("policy", "", "策略文档名（必填）")
	validity := fs.Duration("validity", 0, "有效期，默认取 pki.default_validity")
	outDir := fs.String("out", ".", "证书与私钥的输出目录")
	dataDir := fs.String("data-dir", "", "数据目录（默认 ./data，可用 OPENIOTD_DATA_DIR 覆盖）")
	cfgFile := fs.String("config", "", "配置文件")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, dd, reg, nodeID, err := prepare(*cfgFile, *dataDir)
	if err != nil {
		return err
	}

	// 节点在运行就走管理面（PKI-114）：那样签出来的证书**立即可用**。
	// 离线签发只登记到文件化注册表，而运行中的节点不会去看它——设备拿着
	// 新证书连不上，而命令报的是成功。
	res, via, err := issueViaAdmin(&cfg, dd, server.IssueDeviceRequest{
		Thing: *thing, CommonName: *cn, Policy: *policy,
		Validity: *validity, OutDir: *outDir,
	})
	switch {
	case err == nil:
	case errors.Is(err, errNodeNotRunning) || errors.Is(err, errAdminUnavailable):
		// 回落到离线签发：这是预置阶段的正常情形（`openiotd init` 之后、
		// 第一次 serve 之前，验收脚本与 make demo 都这么用）。只有"拨不通"
		// 与"本机没有管理面入口"才回落；HTTP 层的失败一律直接报错，见
		// adminclient 里那段关于两套来源的说明。
		via = "文件化注册表（节点未运行，随下一次启动导入）"
		ca, lerr := server.LoadCA(dd, &cfg, nowMs)
		if lerr != nil {
			return lerr
		}
		res, err = server.IssueDevice(&cfg, ca, reg, server.IssueDeviceRequest{
			Thing: *thing, CommonName: *cn, Policy: *policy,
			Validity: *validity, OutDir: *outDir,
		})
		if err != nil {
			return err
		}
		// 审计只在这条路径上由 CLI 追加：经管理面那条由服务端记
		// （adminServer.audit），两边都记会在 audit.log 里留下两条同一动作。
		if err := server.AppendAudit(dd.Root(), nowMs(), nodeID, "cert issue",
			"IssueCertificate", res.Fingerprint+" thing="+*thing); err != nil {
			return fmt.Errorf("证书已签发，但审计日志写入失败: %w", err)
		}
	default:
		return err
	}

	fmt.Fprintf(stdout, `已签发设备证书

  设备名   %s
  策略     %s
  指纹     %s
  到期     %s
  登记于   %s

  证书     %s
  私钥     %s（权限 600）
  CA 链    %s

私钥只在此处出现一次，服务端不留存（PRD PKI-010）——请立即交给设备并妥善保管。
`, *thing, *policy, res.Fingerprint, res.NotAfter.Format(time.RFC3339), via,
		res.CertPath, res.KeyPath, res.ChainPath)
	return nil
}

// issueViaAdmin 经管理面签发并把三份材料落盘。
//
// 文件名与权限走 server.WriteDeviceFiles，与离线签发是同一处定义——不一致的
// 后果不是报错，而是同一条命令按走哪条路径给出不同的文件名，而教程与验收脚本
// 按名字找文件。
func issueViaAdmin(cfg *config.Config, dd *node.DataDir, req server.IssueDeviceRequest) (
	server.IssueDeviceResult, string, error,
) {
	var res server.IssueDeviceResult
	if req.Thing == "" {
		return res, "", fmt.Errorf("须给出设备名（--thing）")
	}
	if req.Policy == "" {
		return res, "", fmt.Errorf("须给出策略名（--policy）")
	}
	cli, err := newAdminClient(cfg, dd)
	if err != nil {
		return res, "", err
	}
	in := map[string]any{"thing": req.Thing, "policyName": req.Policy}
	if req.CommonName != "" {
		in["commonName"] = req.CommonName
	}
	if req.Validity > 0 {
		in["validitySeconds"] = int64(req.Validity / time.Second)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 证书绑定的设备须先存在于控制面，不存在就补一条。
	//
	// 这不是新规矩，而是**与离线路径对齐**：文件化注册表没有独立的设备记录，
	// 设备是随证书隐含创建的，启动时的导入（importFileRegistry）因此也会
	// 「设备不存在就补上」。少了这一步，同一条命令在节点起着时报
	// 「设备 X 不存在」而节点没起时成功——而那种不一致正是这一轮要消掉的东西。
	//
	// 只在不存在时 PUT：已存在的设备有自己的属性与策略，无条件 PUT 会把它们
	// 按命令行参数覆盖掉。
	if err := cli.do(ctx, http.MethodGet, "/things/"+req.Thing, nil, nil); err != nil {
		if !errors.Is(err, errAdminNotFound) {
			return res, "", err
		}
		if err := cli.do(ctx, http.MethodPut, "/things/"+req.Thing,
			map[string]any{"policyName": req.Policy}, nil); err != nil {
			return res, "", fmt.Errorf("补建设备 %s 失败: %w", req.Thing, err)
		}
	}

	var out struct {
		Fingerprint    string `json:"fingerprint"`
		CertificatePem string `json:"certificatePem"`
		ChainPem       string `json:"chainPem"`
		PrivateKeyPem  string `json:"privateKeyPem"`
		NotAfter       int64  `json:"notAfter"`
	}
	if err := cli.do(ctx, http.MethodPost, "/certificates/issue", in, &out); err != nil {
		return res, "", err
	}
	if out.PrivateKeyPem == "" {
		// 没有私钥就没有可交给设备的东西。这一步失败要当场说清，否则
		// 下面写出的是一个只有证书、设备用不了的目录。
		return res, "", fmt.Errorf(
			"管理面没有返回私钥：该端点在管理面绑非回环地址时拒绝明文回传，" +
				"见 listeners.admin.acknowledge_plaintext_key_export")
	}
	res, err = server.WriteDeviceFiles(req.OutDir, req.Thing,
		[]byte(out.CertificatePem), []byte(out.PrivateKeyPem), []byte(out.ChainPem))
	if err != nil {
		return res, "", err
	}
	res.Fingerprint = out.Fingerprint
	res.NotAfter = time.UnixMilli(out.NotAfter)
	return res, "运行中的节点（经管理面 " + cli.addr + "，立即生效）", nil
}

func runCertRevoke(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("openiotd cert revoke", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fp := fs.String("fingerprint", "", "证书指纹（必填）")
	reason := fs.String("reason", "", "吊销原因，进入审计")
	dataDir := fs.String("data-dir", "", "数据目录（默认 ./data，可用 OPENIOTD_DATA_DIR 覆盖）")
	cfgFile := fs.String("config", "", "配置文件")
	offline := fs.Bool("offline", false,
		"只在文件化注册表里标记，不经管理面（仅在节点从未启动过时有意义）")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *fp == "" {
		return fmt.Errorf("须给出 --fingerprint")
	}
	cfg, dd, reg, nodeID, err := prepare(*cfgFile, *dataDir)
	if err != nil {
		return err
	}
	if *offline {
		return revokeOffline(stdout, dd, reg, nodeID, *fp, *reason)
	}

	// 默认经管理面（PKI-114）。吊销必须即时生效（PKI-030），而文件化注册表
	// 做不到这件事：启动时的导入只补"控制面里还没有的指纹"，所以对一张已经
	// 进了控制面的证书，写文件**永远不生效，重启也不生效**。此前这条命令就是
	// 在做那件事，只好用十二行提示让人再去调一次管理 API。
	cli, cerr := newAdminClient(&cfg, dd)
	if cerr == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cerr = cli.do(ctx, http.MethodPut, "/certificates/"+*fp+"/status",
			map[string]string{"status": "REVOKED", "reason": *reason}, nil)
	}
	if cerr != nil {
		if errors.Is(cerr, errNodeNotRunning) || errors.Is(cerr, errAdminUnavailable) {
			// 不悄悄回落。节点没在运行时写文件注册表**只在证书还没进控制面时**
			// 有意义，而这条命令无从判断是不是那种情形——判断要读运行中进程
			// 独占的那份存储。所以把选择交回使用者，并说清两种情形。
			return fmt.Errorf(`吊销未生效：%w

吊销要即时断连（PKI-030），只有运行中的节点能做到。请先把节点起来再执行本命令，
它会经管理面应用，证书在用的连接随即被踢掉。

只有一种情形该用 --offline：这个节点**从未启动过**，证书还没进控制面，于是
标记会随第一次启动一起导入。节点起过之后 --offline 不会生效，重启也不会`, cerr)
		}
		return cerr
	}
	// 审计由服务端记（adminServer.audit 的 SetCertificateStatus），这里不再
	// 追加：两边都记会在 audit.log 里留下两条同一动作，而其中一条的发起者
	// 字段是错的。
	fmt.Fprintf(stdout, `已吊销证书 %s

经管理面 %s 应用，立即生效（PKI-030）：该证书在用的连接已被踢掉，之后的握手
一律被拒。审计由节点记入 audit.log。
`, *fp, cli.addr)
	return nil
}

// revokeOffline 是 --offline 那条路径：只改文件化注册表。
//
// 它保留下来是为了「节点从未启动过」这一种情形（预置阶段），其余情况下它做的
// 事不生效——所以提示必须把这一条说死，而不是说"重启就会生效"。原先那句写的
// 正是后者，而按它做完会以为吊销了。
func revokeOffline(stdout io.Writer, dd *node.DataDir, reg *server.Registry,
	nodeID, fp, reason string,
) error {
	if err := reg.SetCertStatus(fp, "REVOKED", reason); err != nil {
		return err
	}
	target := fp
	if reason != "" {
		target += " reason=" + reason
	}
	if err := server.AppendAudit(dd.Root(), nowMs(), nodeID, "cert revoke",
		"RevokeCertificate", target); err != nil {
		return fmt.Errorf("标记已写入，但审计日志写入失败: %w", err)
	}
	fmt.Fprintf(stdout, `已在文件化注册表里把证书 %s 标记为 REVOKED

这**只在本节点从未启动过**时有意义：标记会随第一次启动一起导入。证书若已经
进了控制面（节点起过一次就进了），这个标记永远不会被采纳，重启也不会——那种
情况请起着节点执行不带 --offline 的同一条命令。
`, fp)
	return nil
}

// prepare 载入配置与数据目录。
func prepare(cfgFile, dataDir string) (config.Config, *node.DataDir, *server.Registry, string, error) {
	f := config.NewFlags("openiotd", os.Stderr)
	// 只在用户真的给了 --data-dir 时才传下去。
	//
	// 以前这里无条件传一个默认值 "./data"，而命令行的优先级高于环境
	// 变量——于是 OPENIOTD_DATA_DIR 对 cert 子命令永远不生效。容器里
	// 这条尤其致命：数据目录靠环境变量指向卷，而 cert issue 会去动
	// ./data，要么因没有权限而失败，要么**另建一套 CA**，签出来的证书
	// 连不上正在跑的那个节点，而两边都不会报错。
	var args []string
	if dataDir != "" {
		args = append(args, "--data-dir", dataDir)
	}
	if cfgFile != "" {
		args = append(args, "--config", cfgFile)
	}
	if err := f.Parse(args); err != nil {
		return config.Config{}, nil, nil, "", err
	}
	cfg, err := config.Load(f, os.LookupEnv)
	if err != nil {
		return config.Config{}, nil, nil, "", err
	}
	dd, err := node.Open(cfg.Node.DataDir)
	if err != nil {
		return cfg, nil, nil, "", err
	}
	mf, err := node.Identify(dd, node.IdentityRequest{
		NodeID: cfg.Node.ID, ShardCount: cfg.Cluster.ShardCount,
	})
	if err != nil {
		return cfg, dd, nil, "", err
	}
	return cfg, dd, server.NewRegistry(dd.Root()), mf.NodeID, nil
}

func nowMs() int64 { return time.Now().UnixMilli() }
