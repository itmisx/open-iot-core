package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/itmisx/open-iot-core/internal/registry"
)

// 控制台的角色不复用 IoT Policy（UI-024）。
//
// 设备策略回答「这台设备能不能发这个主题」。控制台回答的是另一个问题：
// 这个人能不能吊销证书、能不能抓包。混用同一份文档会让一份写给设备的 Allow
// 变成控制台的权限，或者相反。

const (
	roleAdmin    = "admin"
	roleOperator = "operator"
	roleReader   = "reader"
)

// seedUsersFileName 是控制台用户的**一次性预置**来源。
//
// 运行期的写操作一律经复制的控制面（AUTH-093、API-130），这份文件只在
// 启动时被导入一次，之后不再读也不再写——与文件化注册表退成「首次启动前
// 的预置」是同一条规矩（PKI-114）。留着它是为了让已经升级上来的部署不
// 丢用户，以及让「起服务之前先放两个账号」这件事仍然做得到。
const seedUsersFileName = "users.json"

type principal struct {
	Name string
	Role string
}

type principalCtx struct{}

func withPrincipal(ctx context.Context, p principal) context.Context {
	return context.WithValue(ctx, principalCtx{}, p)
}

func principalFrom(ctx context.Context) (principal, bool) {
	p, ok := ctx.Value(principalCtx{}).(principal)
	return p, ok
}

type userRecord struct {
	Name string `json:"name"`
	Role string `json:"role"`
	Hash string `json:"hash"`
}

type userFile struct {
	V     int          `json:"v"`
	Users []userRecord `json:"users"`
}

// userView 是 `/users` 列表里的一行。**不含令牌哈希。**
//
// 与 registry.ConsoleUser 分开一个类型，是因为那边是存储的视图、这边是
// 接口的形状；合用一个的话，哪天存储里多一个字段就会跟着出现在响应里。
type userView struct {
	Name string `json:"name"`
	Role string `json:"role"`
}

// access 是控制台额外用户的读写入口。
//
// **记录在复制的元数据冷层里**（AUTH-093）。此前它是一份节点本地的
// users.json，而管理端口由负载均衡分到各节点，于是在 a 上建的用户打到 b
// 是 401、在 a 上删的用户在 b、c 上继续可用——**也就是吊销不生效**。
// 兼容面的 access key 早就在冷层里（AUTH-086），三进程验收里也有「a 上
// 发、b/c 上用、a 上停用两边都不认」那一条；用户这一侧此前没有对应的
// 任何一条，所以这个缺口一直没人撞上。
//
// 引导令牌不在这里。它仍然是角色 admin，名字 admin——它是**节点本地**的
// （环境变量或令牌文件），这是有意的：复制层起不来的时候，还得有一条进得
// 去的门。
//
// 身份只有一种来源：令牌。此前还有一条 OIDC 登录会签发内存里的会话
// cookie，那条路径连同会话机制一起拿掉了（AUTH-080）——没有界面入口
// 的鉴权路径只会在升级时被忘记，而它照样能换到一个 admin 身份。
type access struct {
	reg *registry.Registry
	// seedDir 是一次性预置来源所在的目录（data dir）。
	seedDir string
}

func newAccess(reg *registry.Registry, seedDir string) *access {
	return &access{reg: reg, seedDir: seedDir}
}

func tokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// UserByToken 用令牌找出用户。
//
// 比较覆盖全部用户（API-119），由 registry.ConsoleUserByTokenHash 保证
// ——「找到就返回」会用响应时间泄露这个令牌排在第几位。
func (a *access) UserByToken(token string) (principal, bool) {
	u, ok := a.reg.ConsoleUserByTokenHash(tokenHash(token))
	if !ok {
		return principal{}, false
	}
	return principal{Name: u.Name, Role: u.Role}, true
}

// PutUser 新建或替换一个用户，返回只出现一次的令牌。
func (a *access) PutUser(ctx context.Context, name, role string) (string, error) {
	if !validRole(role) || role == "" {
		return "", errors.New("角色只接受 reader、operator 或 admin")
	}
	// 名字的形状由 registry 校验，但 "admin" 这一条要在这里挡：它是引导
	// 令牌的名字，而引导令牌不在这张表里——重名之后审计里的操作者就分不清
	// 是谁了。registry 不知道引导令牌这件事。
	if name == "admin" {
		return "", errors.New("用户名不可用")
	}
	tok, err := GenerateAdminToken()
	if err != nil {
		return "", err
	}
	if _, err := a.reg.PutConsoleUser(ctx, name, role, tokenHash(tok)); err != nil {
		return "", err
	}
	return tok, nil
}

// DeleteUser 删掉一个额外用户。引导用的 admin 不在这份名单里。
func (a *access) DeleteUser(ctx context.Context, name string) error {
	if err := a.reg.DeleteConsoleUser(ctx, name); err != nil {
		if errors.Is(err, registry.ErrNotFound) {
			return os.ErrNotExist
		}
		return err
	}
	return nil
}

// Users 返回名字和角色，不含令牌哈希。
//
// 读失败要报出来，**不能吞成空表**：空表与「真的没有用户」在界面上一模一样，
// 而访问控制页恰好有一个「还没有用户」的空状态（UI-067）——于是一次存储故障
// 会显示成「这里本来就没人」，而那几个令牌还好好地能用。
func (a *access) Users() ([]userView, error) {
	users, err := a.reg.ListConsoleUsers()
	if err != nil {
		return nil, err
	}
	out := make([]userView, len(users))
	for i, u := range users {
		out[i] = userView{Name: u.Name, Role: u.Role}
	}
	return out, nil
}

// importSeedUsers 把预置文件里的用户导入控制面，返回新导入的条数。
//
// 导入**只发生一次**，由控制面里的一个标记保证（registry.SeedConsoleUsers）。
// 不能按「这个名字还不存在」来判：那样删掉一个预置用户之后，下次重启它就
// 回来了，而删号的全部意思就是那个令牌从此无效。
//
// 导入的是文件里那份**哈希**，不是重新发一个令牌：手里拿着旧令牌的人
// 升级之后应当还能登进来。
//
// 文件读不出来（损坏、权限不对）一律报错而不是当成「没有预置」：静默跳过
// 的后果是节点起来了而该在的账号一个都没有，而那时唯一进得去的是引导令牌
// ——人会以为自己的用户被删了。
func (a *access) importSeedUsers(ctx context.Context) (int, error) {
	if a.reg.ConsoleUsersSeeded() {
		return 0, nil
	}
	raw, err := os.ReadFile(filepath.Join(a.seedDir, seedUsersFileName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	var f userFile
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return 0, fmt.Errorf("server: 解析 %s 失败: %w", seedUsersFileName, err)
	}
	seeds := make([]registry.ConsoleUserSeed, 0, len(f.Users))
	for _, u := range f.Users {
		if u.Name == "" {
			continue
		}
		// "admin" 是引导令牌的名字，而引导令牌不在这张表里。放一个同名
		// 用户进来，审计里的操作者就分不清是谁了——PutUser 挡的是同一件事，
		// 导入这条路径也得挡（只有手工编辑过的文件才可能出现它）。
		if u.Name == "admin" {
			return 0, fmt.Errorf("server: %s 里不得出现名为 admin 的用户："+
				"那是引导令牌的名字，审计里的操作者会分不清", seedUsersFileName)
		}
		if !validRole(u.Role) {
			return 0, fmt.Errorf("server: %s 里用户 %s 的角色 %q 不是 reader、operator 或 admin",
				seedUsersFileName, u.Name, u.Role)
		}
		seeds = append(seeds, registry.ConsoleUserSeed{
			Name: u.Name, Role: u.Role, Hash: u.Hash,
		})
	}
	n, err := a.reg.SeedConsoleUsers(ctx, seeds)
	if err != nil {
		return 0, fmt.Errorf("server: 导入 %s 失败: %w", seedUsersFileName, err)
	}
	return n, nil
}

func validRole(role string) bool {
	return role == roleReader || role == roleOperator || role == roleAdmin
}

// permit 决定这个角色能不能碰这条管理面路径。
//
// 抓包、用户管理与兼容面的 access key 只给 admin。只读角色只能 GET，
// 外加策略干跑（它不改任何东西）。运维可以做日常写操作。
//
// access key 连「列出来」都不给 operator：列表本身不含密钥材料，但它
// 说出了有哪些钥匙、各是什么角色、谁还没过期——那是一张攻击面地图。
// 发钥匙更不用说：发一把 admin 的 access key 等于把整个控制面交出去。
func permit(p principal, method, path string) bool {
	if method == "POST" && strings.HasSuffix(path, "/cluster/fences") {
		return p.Role == roleAdmin
	}
	if strings.HasSuffix(path, "/capture") ||
		strings.Contains(path, "/users") || strings.Contains(path, "/awskeys") {
		return p.Role == roleAdmin
	}
	if p.Role == roleAdmin || p.Role == roleOperator {
		return true
	}
	if method == "GET" || method == "HEAD" {
		return true
	}
	return method == "POST" && strings.HasSuffix(path, "/authz/simulate")
}
