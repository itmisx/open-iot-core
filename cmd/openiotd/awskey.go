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

	"github.com/itmisx/open-iot-core/internal/awsapi"
)

// 兼容面 access key 的命令行发放（AUTH-086 至 AUTH-089、API-131）。
//
// 它单独成一个命令组而不是挂在 `admin` 下面：`admin token` 管的是**控制台用户**
// 那一类凭据，而 access key 是**兼容面客户端**那一类——三类主体互不相通
// （CLAUDE.md 第 7 节那张表），凭据不可互换。挂在一起会让「admin 的那把钥匙」
// 这句话同时指两样东西，而其中一样拿去调另一个平面一律 401。
//
// 与 `cert issue` 的关键差别：**这条命令没有离线路径**。证书可以先写文件化注册表
// 再随启动导入（预置阶段的正常情形，PKI-114），而 access key 只存在复制的控制面
// 里——`aws_api.keys_file` 已经退场、配了会被配置层拒绝（AUTH-086）。所以节点没起
// 的时候这条命令只能报错，不能回落：回落到哪儿都是第二个真相。

const awskeyUsage = `用法：
  openiotd awskey create --role <reader|operator|admin> [参数]

参数：
  --role      角色，决定可调用的 action 集合（必填）
  --note      备注，进入列表与审计
  --validity  有效期，如 720h；默认永不过期
  --data-dir  数据目录（默认 ./data，可用 OPENIOTD_DATA_DIR 覆盖）
  --config    配置文件

本命令要求节点正在运行：access key 只存在复制的控制面里，没有「写文件、下次启动
导入」那条路。停用、删除与列表在控制台的「访问控制」页，或管理面 /awskeys。
`

// runAWSKey 分发子命令。用法打到传进来的 stderr（与 runAdmin 一致）而不是
// os.Stderr：run() 把两个流都接了过来，用例才断言得到用法里有没有这条命令。
func runAWSKey(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(stderr, awskeyUsage)
		return fmt.Errorf("须给出子命令 create")
	}
	switch args[0] {
	case "create":
		return runAWSKeyCreate(args[1:], stdout, stderr)
	default:
		fmt.Fprint(stderr, awskeyUsage)
		return fmt.Errorf("未知的 awskey 子命令 %q", args[0])
	}
}

func runAWSKeyCreate(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("openiotd awskey create", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	role := fs.String("role", "", "角色：reader、operator 或 admin（必填）")
	note := fs.String("note", "", "备注，进入列表与审计")
	validity := fs.Duration("validity", 0, "有效期，如 720h；默认永不过期")
	dataDir := fs.String("data-dir", "", "数据目录（默认 ./data，可用 OPENIOTD_DATA_DIR 覆盖）")
	cfgFile := fs.String("config", "", "配置文件")
	if err := fs.Parse(args); err != nil {
		return err
	}
	// 角色没有默认值：发一把 admin 的钥匙等于把整个控制面交出去，而默认值
	// 会让这件事在某次复制粘贴里悄悄发生。校验用的是服务端同一个
	// awsapi.ValidRole——自己再抄一份名字，抄错了不会编译失败，只会变成
	// 「配的是 operator 却按别的判」（role.go 那段注释说的正是这件事）。
	if *role == "" {
		fmt.Fprint(stderr, awskeyUsage)
		return fmt.Errorf("须给出 --role：reader（只读）、operator（日常写）或 admin（含发凭证）")
	}
	if !awsapi.ValidRole(*role) {
		return fmt.Errorf("角色 %q 不是 reader、operator 或 admin", *role)
	}

	cfg, dd, _, _, err := prepare(*cfgFile, *dataDir)
	if err != nil {
		return err
	}
	cli, err := newAdminClient(&cfg, dd)
	if err != nil {
		return awskeyNeedsRunningNode(err)
	}

	in := map[string]any{"role": *role}
	if *note != "" {
		in["note"] = *note
	}
	expires := "永不过期"
	if *validity > 0 {
		at := time.UnixMilli(nowMs() + validity.Milliseconds())
		// expires 是 Unix 毫秒，不是 RFC3339 字符串：管理面那个字段是 int64，
		// 传字符串会被 decodeBody 判成「请求体不是合法 JSON」而回 400。
		in["expires"] = at.UnixMilli()
		expires = at.Format(time.RFC3339)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out struct {
		ID     string `json:"id"`
		Secret string `json:"secret"`
		Role   string `json:"role"`
	}
	if err := cli.do(ctx, http.MethodPost, "/awskeys", in, &out); err != nil {
		return awskeyNeedsRunningNode(err)
	}
	if out.Secret == "" {
		// 没有 secret 就没有可交给使用者的东西，而 id 单独一个毫无用处。
		// 这一步必须当场失败，否则输出看起来像成功。
		return fmt.Errorf("管理面没有返回 secret（响应里只有 id=%q）", out.ID)
	}

	// 审计由服务端记（adminServer.audit 的 CreateAWSKey），这里不再追加：
	// 两边都记会在 audit.log 里留下两条同一动作，而其中一条的发起者是错的
	// （PKI-114 在证书那两条命令上踩过同一个坑）。
	fmt.Fprintf(stdout, `已发放兼容面 access key

  角色     %s
  备注     %s
  到期     %s
  登记于   运行中的节点（经管理面 %s，立即生效）

  AWS_ACCESS_KEY_ID      %s
  AWS_SECRET_ACCESS_KEY  %s

secret 只在此处出现一次，没有任何接口能把它读回来（AUTH-089）——丢了只能删掉重发。
它在服务端以明文随复制日志存放（AUTH-092），所以一份备份泄露等于全部钥匙泄露。
用它调 /api/aws 时 region 任意、endpoint 指向本节点的 HTTP 端口。
`, *role, noteOrDash(*note), expires, cli.addr, out.ID, out.Secret)
	return nil
}

func noteOrDash(s string) string {
	if s == "" {
		return "（无）"
	}
	return s
}

// awskeyNeedsRunningNode 把「拨不通 / 没有管理面入口」换成一条说得清的错误。
//
// 不回落、也不提供 --offline：access key 没有「预置阶段」可言，它的唯一权威是
// 复制的控制面。这与 `cert revoke` 的理由同形（那条也不回落），区别只在证书还有
// 一个真有意义的离线情形，而这里一个都没有。
func awskeyNeedsRunningNode(err error) error {
	if errors.Is(err, errNodeNotRunning) || errors.Is(err, errAdminUnavailable) {
		return fmt.Errorf(`发放未完成：%w

access key 只存在复制的控制面里（AUTH-086），没有「写文件、下次启动导入」那条路
——aws_api.keys_file 已经退场，配置了会被拒绝。请先把节点起来（openiotd serve），
再执行本命令；集群下在任一节点上发放即可，其余节点随复制日志承认同一把钥匙`, err)
	}
	return err
}
