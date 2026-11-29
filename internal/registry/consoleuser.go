package registry

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"strings"

	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/store"
)

// 控制台用户（AUTH-093）。
//
// 与 access key 同一个形状、同一条理由：只进冷层、不进热视图，因为令牌
// 比对发生在控制面的 HTTP 请求上，而热视图的位置留给「每条消息都要查」
// 的那几样。
//
// 它此前是一份节点本地的 `users.json`，而那是一次**第二个真相**：管理
// 端口由负载均衡分到各节点（`deploy/cluster/k8s/20-service.yaml`），于是
// 在 a 上建的用户打到 b 是 401——表现为「登录时好时坏」；更要紧的是
// `DELETE /users/{name}` 也只在一个节点生效，另两个节点上那个令牌继续
// 可用，**也就是吊销不生效**。同一个形状在本仓库出现过两次（CLU-072 的
// 策略名内存映射、PKI-114 的 `cert revoke`），处置都是「让唯一的权威是
// 复制日志」。
//
// 存的是令牌的 SHA-256，不是令牌本身——这一点与 access key 不同，也是
// 这里能存哈希的原因：登录是「客户端送上完整令牌」，服务端只需比对，
// 不需要还原。SigV4 要拿 secret 原文做 HMAC，所以那一侧只能存明文
// （AUTH-092）。
//
// 角色的合法值由 server 层校验（`validRole`）。本包只校验形状，与
// access key 的理由相同：registry 不能引用上层。
type consoleUserRecord struct {
	V    int    `json:"v"`
	Name string `json:"name"`
	Role string `json:"role"`
	// Hash 是令牌的 SHA-256，十六进制小写。本包不解释它，只管它跟着
	// 同一条复制日志走。
	Hash    string `json:"hash"`
	Created int64  `json:"created"`
}

// ConsoleUser 是一个控制台用户对外的样子。**不含令牌哈希。**
//
// 哈希单独由 ConsoleUserByTokenHash 比对，不给任何读接口。分开是为了让
// 「把列表直接序列化成响应」这种最自然的写法不可能泄露它——哈希虽然不是
// 令牌，但它足以离线暴破一个弱令牌，而令牌长度下限只约束我们自己生成的
// 那些。
type ConsoleUser struct {
	Name    string
	Role    string
	Created int64
}

const (
	consoleUserNameMax = 64
	consoleUserRoleMax = 32
	consoleUserHashLen = 64 // SHA-256 的十六进制长度
)

// PutConsoleUser 新建或替换一个控制台用户。
//
// 替换而不是拒绝：PUT 的语义是「这个名字的用户应当是这样」，而界面上
// 重新发一次令牌正是靠它（UI-067：令牌只显示一次，丢了只能重发）。
func (r *Registry) PutConsoleUser(ctx context.Context, name, role, hash string) (*ConsoleUser, error) {
	if err := validateConsoleUserName(name); err != nil {
		return nil, err
	}
	if role == "" || len(role) > consoleUserRoleMax {
		return nil, fmt.Errorf("registry: 角色须为 1 到 %d 个字符", consoleUserRoleMax)
	}
	if len(hash) != consoleUserHashLen {
		return nil, fmt.Errorf("registry: 令牌哈希须为 %d 个字符", consoleUserHashLen)
	}
	for i := 0; i < len(hash); i++ {
		c := hash[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return nil, errors.New("registry: 令牌哈希须为小写十六进制")
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	created := r.now()
	if cur, err := r.getConsoleUserLocked(name); err == nil {
		// 创建时刻沿用旧记录：换一次令牌不该让这个用户看起来是新建的。
		created = cur.Created
	} else if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	rec := &consoleUserRecord{V: 1, Name: name, Role: role, Hash: hash, Created: created}
	op, err := setOp(store.Key(store.PrefixConsoleUser, name), rec)
	if err != nil {
		return nil, err
	}
	if err := r.commitRecordsLocked(ctx, op); err != nil {
		return nil, err
	}
	return rec.view(), nil
}

// DeleteConsoleUser 删掉一个控制台用户。
func (r *Registry) DeleteConsoleUser(ctx context.Context, name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, err := r.getConsoleUserLocked(name); err != nil {
		return err
	}
	return r.commitRecordsLocked(ctx, deleteOp(store.Key(store.PrefixConsoleUser, name)))
}

// ConsoleUserByTokenHash 按令牌哈希找出用户。
//
// **比对覆盖全部记录**（API-119）：找到就返回会让响应时间随「这个令牌排在
// 第几位」变化，而那个位次是按名字排的，也就是可枚举的。逐条用
// subtle.ConstantTimeCompare，并且不提前退出。
//
// 用户数是人手工建的号，量级个位到两位，整表扫一遍的代价与一次 KV 读
// 同量级；它只发生在管理面请求上，不在连接路径上。
func (r *Registry) ConsoleUserByTokenHash(hash string) (ConsoleUser, bool) {
	if len(hash) != consoleUserHashLen {
		return ConsoleUser{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var found ConsoleUser
	ok := false
	err := store.ScanPrefix(r.kv, store.PrefixConsoleUser, "", func(_ []string, value []byte) bool {
		var rec consoleUserRecord
		if derr := decodeJSON(value, &rec); derr != nil {
			return true
		}
		if subtle.ConstantTimeCompare([]byte(rec.Hash), []byte(hash)) == 1 {
			found = *rec.view()
			ok = true
		}
		return true
	})
	if err != nil {
		return ConsoleUser{}, false
	}
	return found, ok
}

// ListConsoleUsers 按名字升序列出全部控制台用户。
//
// 不分页，与 ListAWSKeys 同一条理由：这张表的规模是人手工建的号。
func (r *Registry) ListConsoleUsers() ([]ConsoleUser, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := []ConsoleUser{}
	err := store.ScanPrefix(r.kv, store.PrefixConsoleUser, "", func(parts []string, value []byte) bool {
		var rec consoleUserRecord
		if derr := decodeJSON(value, &rec); derr != nil {
			// 坏掉的单条记录不该让整张表读不出来：那会让「删掉它」这个
			// 唯一的修法也做不了（与 ListAWSKeys 同一处理）。
			out = append(out, ConsoleUser{Name: parts[0], Role: "记录损坏"})
			return true
		}
		out = append(out, *rec.view())
		return true
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// HasConsoleUser 报告这个名字是否已有记录。
func (r *Registry) HasConsoleUser(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, err := r.getConsoleUserLocked(name)
	return err == nil
}

// ConsoleUserSeed 是一条一次性预置的用户记录。
//
// 带的是令牌**哈希**而不是令牌：预置的全部意思是「把已有的那份搬进来」，
// 重新发一个令牌会让升级之前拿到令牌的人登不进来。
type ConsoleUserSeed struct {
	Name string
	Role string
	Hash string
}

// consoleUserSeedKey 是「预置已经导入过」的标记。
//
// 放在复制的冷层里而不是节点本地：标记必须和它守护的那批记录在同一个
// 真相里，否则换一个节点读就又是「没导入过」。
func consoleUserSeedKey() []byte {
	return store.Key(store.PrefixSystem, "console-users-seeded")
}

type consoleUserSeedMark struct {
	V  int   `json:"v"`
	At int64 `json:"at"`
}

// ConsoleUsersSeeded 报告一次性预置是否已经导入过。
func (r *Registry) ConsoleUsersSeeded() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, err := r.kv.Get(consoleUserSeedKey())
	return err == nil
}

// SeedConsoleUsers 把预置的用户**一次性**导入控制面，返回新导入的条数。
//
// 「一次性」靠一个标记，而不是靠「这个名字还不存在」。差别是致命的：按
// 名字判的话，**删掉一个预置用户之后，下次重启它就回来了**——而删号的全部
// 意思就是那个令牌从此无效。这一条是写完实现之后由
// TestConsoleUsersLiveInControlPlane 抓出来的，第一版正是按名字判的。
//
// 标记与那批记录在**同一条命令**里提交，于是不存在「导入成功、标记丢了」
// 这个中间态——那个中间态下一次启动又会把删掉的用户导回来，也就是上面那个
// 缺陷的窄窗口版本。
//
// 已存在的名字仍然跳过：首次导入时控制面里可能已经有同名用户（例如有人
// 在预置文件写好之前就从界面上建了一个），用文件里那份盖掉它等于悄悄换了
// 那个人的令牌。
func (r *Registry) SeedConsoleUsers(ctx context.Context, seeds []ConsoleUserSeed) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, err := r.kv.Get(consoleUserSeedKey()); err == nil {
		return 0, nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return 0, err
	}
	ops := make([]meta.RecordOp, 0, len(seeds)+1)
	n := 0
	for _, sd := range seeds {
		if err := validateConsoleUserName(sd.Name); err != nil {
			return 0, err
		}
		if sd.Role == "" || len(sd.Role) > consoleUserRoleMax {
			return 0, fmt.Errorf("registry: 用户 %s 的角色须为 1 到 %d 个字符",
				sd.Name, consoleUserRoleMax)
		}
		if len(sd.Hash) != consoleUserHashLen {
			return 0, fmt.Errorf("registry: 用户 %s 的令牌哈希须为 %d 个字符",
				sd.Name, consoleUserHashLen)
		}
		if _, err := r.getConsoleUserLocked(sd.Name); err == nil {
			continue
		} else if !errors.Is(err, ErrNotFound) {
			return 0, err
		}
		op, err := setOp(store.Key(store.PrefixConsoleUser, sd.Name), &consoleUserRecord{
			V: 1, Name: sd.Name, Role: sd.Role, Hash: sd.Hash, Created: r.now(),
		})
		if err != nil {
			return 0, err
		}
		ops = append(ops, op)
		n++
	}
	mark, err := setOp(consoleUserSeedKey(), consoleUserSeedMark{V: 1, At: r.now()})
	if err != nil {
		return 0, err
	}
	ops = append(ops, mark)
	if err := r.commitRecordsLocked(ctx, ops...); err != nil {
		return 0, err
	}
	return n, nil
}

func (r *Registry) getConsoleUserLocked(name string) (*consoleUserRecord, error) {
	raw, err := r.kv.Get(store.Key(store.PrefixConsoleUser, name))
	if errors.Is(err, store.ErrNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var rec consoleUserRecord
	if derr := decodeJSON(raw, &rec); derr != nil {
		return nil, fmt.Errorf("registry: 控制台用户记录损坏 %s: %w", name, derr)
	}
	return &rec, nil
}

func (rec *consoleUserRecord) view() *ConsoleUser {
	return &ConsoleUser{Name: rec.Name, Role: rec.Role, Created: rec.Created}
}

// validateConsoleUserName 校验用户名的形状。
//
// 名字会进键、进审计日志、进错误信息。允许任意字节的话，一个带换行的
// 名字就能在 audit.log 里伪造出一整行（与 validateAWSKeyID 同一条理由）。
// 这里比 access key 宽一点：允许 `-`、`_` 与 `.`，因为人名/账号常带它们。
func validateConsoleUserName(name string) error {
	if name == "" || len(name) > consoleUserNameMax {
		return fmt.Errorf("registry: 用户名须为 1 到 %d 个字符", consoleUserNameMax)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		ok := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.'
		if !ok {
			return errors.New("registry: 用户名只能是 ASCII 字母、数字与 - _ .")
		}
	}
	if strings.TrimSpace(name) != name {
		return errors.New("registry: 用户名不得有空白")
	}
	return nil
}
