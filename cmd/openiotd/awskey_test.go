package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// 命令行发放兼容面 access key 的用例（API-131）。
//
// 判据与 PKI-114 那组同形：**请求真的打到了 /awskeys**，而且**拨不通与 HTTP 层
// 失败分得开**——前者要给出「先把节点起来」，后者一律报错。这条命令没有离线
// 路径，所以这里额外钉住「失败时什么都没有留下」：它不该像 cert issue 那样去碰
// 文件化注册表，否则就又多了一份 access key 的来源。

// TestAWSKeyCreateGoesThroughAdminAPI 发放走管理面，并把 id 与 secret 打出来。
func TestAWSKeyCreateGoesThroughAdminAPI(t *testing.T) {
	admin := newFakeAdmin(t, "")
	admin.awskey = func() any {
		return map[string]any{
			"id": "AKIAEXAMPLE0000000AB", "secret": "s3cr3t-example", "role": "operator",
		}
	}
	dir, cfgPath := prepareNode(t, admin)
	admin.token = adminToken(t, dir)

	var out, errb strings.Builder
	if code := run([]string{"awskey", "create", "--config", cfgPath,
		"--role", "operator", "--note", "ci", "--validity", "720h"},
		&out, &errb); code != 0 {
		t.Fatalf("发放失败: %s", errb.String())
	}
	want := "POST /api/admin/v1/awskeys"
	if len(admin.calls) != 1 || admin.calls[0] != want {
		t.Fatalf("打到管理面的请求是 %v，期望 %q", admin.calls, want)
	}

	// expires 必须是数字（Unix 毫秒）。教程里曾写成 RFC3339 字符串，而管理面
	// 那个字段是 int64，传字符串会被 decodeBody 判成 400——这条断言钉的就是
	// 「命令发出去的形状与服务端收的那个形状一致」。
	var body struct {
		Role    string          `json:"role"`
		Note    string          `json:"note"`
		Expires json.RawMessage `json:"expires"`
	}
	if err := json.Unmarshal([]byte(admin.bodies[0]), &body); err != nil {
		t.Fatalf("请求体不是合法 JSON: %v（%s）", err, admin.bodies[0])
	}
	if body.Role != "operator" || body.Note != "ci" {
		t.Errorf("请求体 = %s", admin.bodies[0])
	}
	if len(body.Expires) == 0 || body.Expires[0] == '"' {
		t.Errorf("expires 应是 Unix 毫秒数字，实际是 %s", body.Expires)
	}

	// 两个环境变量名要出现在输出里：使用者接下来要把它们贴进 SDK 的配置，
	// 而「id 对应哪个变量」是这条命令唯一需要回答的映射问题。
	for _, want := range []string{
		"AWS_ACCESS_KEY_ID", "AKIAEXAMPLE0000000AB",
		"AWS_SECRET_ACCESS_KEY", "s3cr3t-example", "只在此处出现一次",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("输出里没有 %q:\n%s", want, out.String())
		}
	}
}

// TestAWSKeyCreateRequiresRunningNode 节点没起时报错，并说清没有离线路径。
//
// 不回落是这条命令的要点：access key 的唯一权威是复制的控制面（AUTH-086），
// 回落到任何本地文件都是第二个真相，而 `aws_api.keys_file` 正是为此退场的。
func TestAWSKeyCreateRequiresRunningNode(t *testing.T) {
	admin := newFakeAdmin(t, "")
	dir, cfgPath := prepareNode(t, admin)
	admin.token = adminToken(t, dir)
	admin.srv.Close() // 关掉假服务端：拨号失败

	var out, errb strings.Builder
	if code := run([]string{"awskey", "create", "--config", cfgPath,
		"--role", "reader"}, &out, &errb); code == 0 {
		t.Fatal("拨不通时不应成功")
	}
	for _, want := range []string{"openiotd serve", "没有"} {
		if !strings.Contains(errb.String(), want) {
			t.Errorf("错误信息里没有 %q:\n%s", want, errb.String())
		}
	}
	// 什么都不该留下：文件化注册表里不存在 access key 这种记录，而要是哪天
	// 有人给它加了一条回落路径，这条断言会在那时失败。
	if entries, err := os.ReadDir(filepath.Join(dir, "registry")); err == nil {
		for _, e := range entries {
			if strings.Contains(strings.ToLower(e.Name()), "key") {
				t.Errorf("registry 下出现了 %s：access key 不该有本地来源", e.Name())
			}
		}
	}
}

// TestAWSKeyCreateDoesNotFallBackOnHTTPError 401 一类的失败一律报错。
func TestAWSKeyCreateDoesNotFallBackOnHTTPError(t *testing.T) {
	admin := newFakeAdmin(t, "正确的令牌")
	_, cfgPath := prepareNode(t, admin) // 故意不同步令牌：假服务端回 401
	var out, errb strings.Builder
	if code := run([]string{"awskey", "create", "--config", cfgPath,
		"--role", "admin"}, &out, &errb); code == 0 {
		t.Fatal("401 之后不应成功")
	}
	if !strings.Contains(errb.String(), "401") {
		t.Errorf("错误信息没有点出 401:\n%s", errb.String())
	}
	if strings.Contains(out.String(), "AWS_SECRET_ACCESS_KEY") {
		t.Error("失败路径打出了凭据模板")
	}
}

// TestAWSKeyCreateRejectsBadRole 角色必填且必须是三者之一，且在发请求之前就挡下。
//
// 在本地挡而不是让服务端报，是为了不把一次无效请求写进审计；而「必填」没有默认值
// 是因为默认成 admin 等于把控制面交出去，默认成 reader 又会让人以为自己发的是
// 可写的那把。
func TestAWSKeyCreateRejectsBadRole(t *testing.T) {
	admin := newFakeAdmin(t, "")
	dir, cfgPath := prepareNode(t, admin)
	admin.token = adminToken(t, dir)

	for _, tc := range []struct{ name, role string }{
		{"缺少角色", ""},
		{"角色拼错", "root"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"awskey", "create", "--config", cfgPath}
			if tc.role != "" {
				args = append(args, "--role", tc.role)
			}
			var out, errb strings.Builder
			if code := run(args, &out, &errb); code == 0 {
				t.Fatal("应当失败")
			}
			if len(admin.calls) != 0 {
				t.Errorf("不该发出请求，实际发了 %v", admin.calls)
			}
			if !strings.Contains(errb.String(), "reader") {
				t.Errorf("错误信息没有列出可用角色:\n%s", errb.String())
			}
		})
	}
}

// TestAWSKeyUsageListsCreate 未知子命令要打出用法。
func TestAWSKeyUsageListsCreate(t *testing.T) {
	var out, errb strings.Builder
	if code := run([]string{"awskey", "frobnicate"}, &out, &errb); code == 0 {
		t.Fatal("未知子命令应失败")
	}
	if !strings.Contains(errb.String(), "awskey create") {
		t.Errorf("用法里没有 create:\n%s", errb.String())
	}
}
