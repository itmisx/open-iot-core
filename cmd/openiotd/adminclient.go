package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/node"
	"github.com/itmisx/open-iot-core/internal/server"
)

// 命令行到管理面的最小客户端（PKI-114）。
//
// 它存在的理由是收敛「两套数据来源」：此前 `cert issue` / `cert revoke` 改的是
// 文件化注册表，而运行中的节点看的是复制的控制面，启动时的导入只补"控制面里
// 还没有的指纹"。于是 `cert revoke` 对一张已经进了控制面的证书**永远不生效，
// 重启也不生效**，命令只好用十二行提示让用户再去调一次管理 API。
// 现在运行期一律走管理面，文件化注册表退回「节点从未启动过时的一次性预置」。
//
// 为什么不是让 CLI 直接写控制面的存储：那份存储归运行中的进程独占（bbolt 有
// 文件锁），而集群下它是复制的——在一个节点上离线写入等于绕过共识，另外两个
// 节点永远看不到这条记录。

// errNodeNotRunning 表示管理面拨不通。
//
// 它与「HTTP 层失败」必须分开：拨不通说明节点没起（预置阶段的正常情形，
// `cert issue` 可以据此回落到离线路径），而 HTTP 层失败说明节点就在那儿、
// 只是拒绝了这次请求——那种情况**一律直接报错**。回落会把令牌配错、权限不足
// 之类的问题变成"悄悄写进了文件注册表而节点不知道"，也就是又一次两套来源。
var errNodeNotRunning = errors.New("管理面拨不通")

// errAdminUnavailable 表示本机配置下没有可用的管理面入口（没启用或没有令牌）。
var errAdminUnavailable = errors.New("管理面不可用")

// errAdminNotFound 是 404。
//
// 单列一个哨兵是因为**有一处要据它分支**：签发之前要确认设备已存在，不存在
// 就补一条（见 issueViaAdmin）。按错误文本里有没有 "404" 去判是脆的。
var errAdminNotFound = errors.New("管理面返回 404")

type adminClient struct {
	base string
	// addr 是拨的那个地址，只为了能在输出里说出来。
	//
	// 必须说出来：命令只给 --data-dir 时配置取默认值，于是管理面地址也是默认的
	// 127.0.0.1:9090——而那可能是**另一个节点**（本机同时跑着 demo 的那种情形）。
	// 令牌来自本 data dir，所以打错对象会得到 401 而不是静默写错数据，但那条
	// 401 必须让人看出「我拨的是哪儿」，否则它看起来像令牌过期。
	addr  string
	token string
	hc    *http.Client
}

// newAdminClient 按配置与数据目录拼出管理面入口。
//
// 令牌走 server.ResolveAdminToken，与服务端**同一个函数**：优先级（环境变量 >
// 配置的文件 > data dir 下的默认文件）只该有一处定义，两处迟早会在某个部署上
// 不一致，而现象是 401——而 401 的字面含义指向"令牌不对"，不指向"两边找的不是
// 同一个文件"。
func newAdminClient(cfg *config.Config, dd *node.DataDir) (*adminClient, error) {
	if !cfg.Listeners.Admin.Enabled {
		return nil, fmt.Errorf("%w：listeners.admin.enabled 是 false", errAdminUnavailable)
	}
	host, port, err := net.SplitHostPort(cfg.Listeners.Admin.Addr)
	if err != nil {
		return nil, fmt.Errorf("%w：listeners.admin.addr=%q 解析失败: %v",
			errAdminUnavailable, cfg.Listeners.Admin.Addr, err)
	}
	// 通配地址不能直接拨。0.0.0.0 在多数系统上拨得通（落到回环），但不是所有
	// 系统都如此，而 :: 更不可靠——这里显式换成回环，因为 CLI 与节点总在同一台
	// 机器上（它要读同一个 data dir）。
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		host = "127.0.0.1"
	}
	root := ""
	if dd != nil {
		root = dd.Root()
	}
	tok, err := server.ResolveAdminToken(cfg, root, os.LookupEnv)
	if err != nil {
		return nil, fmt.Errorf("%w：%v", errAdminUnavailable, err)
	}
	addr := net.JoinHostPort(host, port)
	return &adminClient{
		base:  "http://" + addr + "/api/admin/v1",
		addr:  addr,
		token: tok,
		// 超时不能没有：管理面卡住时没有超时的 CLI 会永久挂着，而运维看到的
		// 是"命令没反应"，分不清是卡住还是在重试。
		hc: &http.Client{Timeout: 15 * time.Second},
	}, nil
}

// do 发一条管理面请求。in 为 nil 时不带请求体，out 为 nil 时丢弃响应体。
func (c *adminClient) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		enc, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("编码请求失败: %w", err)
		}
		body = bytes.NewReader(enc)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		if isDialFailure(err) {
			return fmt.Errorf("%w：%v", errNodeNotRunning, err)
		}
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusMultipleChoices {
		return c.statusError(resp)
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("解析管理面响应失败: %w", err)
	}
	return nil
}

// statusError 把非 2xx 的响应做成一条看得懂的错误。
//
// 带上响应体：管理面的错误体里有 message 与 hint 两段（adminapi 的
// writeAPIError），而把它们吃掉只留一个状态码，等于让使用者去猜。
func (c *adminClient) statusError(resp *http.Response) error {
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	detail := strings.TrimSpace(string(snippet))
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return fmt.Errorf("管理面 %s 拒绝了这个令牌（401）。"+
			"令牌来自环境变量 %s、listeners.admin.auth_token_file，"+
			"或 data dir 下的 %s——轮换之后须重启节点才生效。"+
			"地址来自 listeners.admin.addr，只给 --data-dir 时它取默认值，"+
			"所以先确认拨的是本 data dir 对应的那个节点。响应：%s",
			c.addr, server.EnvAdminToken, server.AdminTokenFileName, detail)
	case http.StatusNotFound:
		return fmt.Errorf("%w：%s", errAdminNotFound, detail)
	default:
		return fmt.Errorf("管理面返回 %s：%s", resp.Status, detail)
	}
}

// isDialFailure 判断错误是不是"连不上"。
//
// 按 net.OpError 的 Op == "dial" 判，而不是比对 ECONNREFUSED 一类的 errno：
// errno 的常量在各平台上不一样（本项目要交叉编译），而"拨号阶段就失败"这个
// 语义恰好是 Op 字段表达的那一件事。拨号之后的失败（读写超时、HTTP 层错误）
// 一律不算——那些说明节点在那儿。
func isDialFailure(err error) bool {
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return opErr.Op == "dial"
	}
	return false
}
