package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// 命令行经管理面生效的用例（PKI-114）。
//
// 它们拦的是这一轮收敛掉的那个形状：运行期 CLI 改文件化注册表，而运行中的
// 节点看控制面，于是「成功」与「生效」是两件事。判据因此不是"命令退出 0"，
// 而是**请求真的打到了管理面的那个端点上**，以及**HTTP 层失败不许退回离线**
// ——悄悄回落会把令牌配错之类的问题变成"写进了文件而节点不知道"。

// fakeAdmin 起一个假的管理面，记下收到的请求。
type fakeAdmin struct {
	srv    *httptest.Server
	token  string
	calls  []string
	bodies []string
	status int // 非 0 时一律用它作为响应码
	issue  func() any
	// awskey 为非 nil 时，POST /awskeys 回它的返回值。假服务端默认回 204
	// 无体，而那会让 CLI 以「管理面没有返回 secret」失败——那条分支也要测，
	// 所以这里按钩子区分，不给默认响应。
	awskey func() any
	// thingMissing 为真时 GET /things/{name} 回 404，用来覆盖「设备不存在就
	// 补一条」那一步（它要与离线路径对齐，见 PKI-114）。
	thingMissing bool
}

func newFakeAdmin(t *testing.T, token string) *fakeAdmin {
	t.Helper()
	f := &fakeAdmin{token: token}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.calls = append(f.calls, r.Method+" "+r.URL.Path)
		f.bodies = append(f.bodies, string(body))
		if got := r.Header.Get("Authorization"); got != "Bearer "+f.token {
			// 令牌不对时按真实服务端的行为回 401，好让用例覆盖
			// 「HTTP 层失败不许退回离线」这一条。
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if f.status != 0 {
			w.WriteHeader(f.status)
			return
		}
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/things/") &&
			f.thingMissing {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/awskeys") && f.awskey != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(f.awskey())
			return
		}
		if strings.HasSuffix(r.URL.Path, "/certificates/issue") && f.issue != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(f.issue())
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

// prepareNode 跑一次 init，并写一份把管理面指向假服务端的配置。
func prepareNode(t *testing.T, admin *fakeAdmin) (dir, cfgPath string) {
	t.Helper()
	dir = t.TempDir()
	var out, errb strings.Builder
	if code := run([]string{"init", "--data-dir", dir, "--log-level", "error"},
		&out, &errb); code != 0 {
		t.Fatalf("init 失败: %s", errb.String())
	}
	u, err := url.Parse(admin.srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	cfgPath = filepath.Join(dir, "openiotd.yaml")
	cfg := fmt.Sprintf(`node:
  data_dir: %s
listeners:
  admin:
    enabled: true
    addr: %s
`, dir, u.Host)
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir, cfgPath
}

func adminToken(t *testing.T, dir string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, server_AdminTokenFileName))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimRight(string(data), "\r\n")
}

// server_AdminTokenFileName 单列一个常量而不是 import server：这个用例文件
// 只需要这一个名字，而它是 data dir 的对外契约（init 写它、admin token 读它）。
const server_AdminTokenFileName = "admin-token"

// TestRevokeGoesThroughAdminAPI 吊销默认走管理面，而且走的是 PKI-030 那个端点。
func TestRevokeGoesThroughAdminAPI(t *testing.T) {
	dir := ""
	admin := newFakeAdmin(t, "")
	dir, cfgPath := prepareNode(t, admin)
	admin.token = adminToken(t, dir)

	const fp = "aa" + "bb"
	var out, errb strings.Builder
	if code := run([]string{"cert", "revoke", "--config", cfgPath,
		"--fingerprint", fp, "--reason", "测试"}, &out, &errb); code != 0 {
		t.Fatalf("吊销失败: %s", errb.String())
	}
	want := "PUT /api/admin/v1/certificates/" + fp + "/status"
	if len(admin.calls) != 1 || admin.calls[0] != want {
		t.Fatalf("打到管理面的请求是 %v，期望 %q", admin.calls, want)
	}
	if !strings.Contains(admin.bodies[0], `"status":"REVOKED"`) ||
		!strings.Contains(admin.bodies[0], "测试") {
		t.Fatalf("请求体 = %s", admin.bodies[0])
	}
	// 生效这件事必须说出来：此前的提示说的是"标记已写入但未生效"。
	if !strings.Contains(out.String(), "立即生效") {
		t.Errorf("输出没有说明已生效:\n%s", out.String())
	}
}

// TestRevokeDoesNotFallBackOnHTTPError HTTP 层失败时**不许**退回写文件。
//
// 这一条是这轮收敛的要点：回落会让"令牌不对"变成"悄悄写进了文件注册表而节点
// 不知道"，也就是又一次两套数据来源，而命令还报成功。
func TestRevokeDoesNotFallBackOnHTTPError(t *testing.T) {
	admin := newFakeAdmin(t, "正确的令牌")
	dir, cfgPath := prepareNode(t, admin)
	// 故意不同步令牌：假服务端会回 401。
	var out, errb strings.Builder
	code := run([]string{"cert", "revoke", "--config", cfgPath,
		"--fingerprint", "ccdd"}, &out, &errb)
	if code == 0 {
		t.Fatal("401 之后不应成功")
	}
	if !strings.Contains(errb.String(), "401") {
		t.Errorf("错误信息没有点出 401:\n%s", errb.String())
	}
	// 文件化注册表不得被动过。
	data, err := os.ReadFile(filepath.Join(dir, "registry", "certificates.json"))
	if err == nil && strings.Contains(string(data), "ccdd") {
		t.Error("HTTP 失败之后还是写进了文件化注册表")
	}
}

// TestIssueGoesThroughAdminAPI 节点在运行时签发走管理面，三份材料照样落盘。
func TestIssueGoesThroughAdminAPI(t *testing.T) {
	admin := newFakeAdmin(t, "")
	admin.issue = func() any {
		return map[string]any{
			"fingerprint":    "deadbeef",
			"certificatePem": "CERT",
			"chainPem":       "CHAIN",
			"privateKeyPem":  "KEY",
			"notAfter":       int64(1800000000000),
		}
	}
	dir, cfgPath := prepareNode(t, admin)
	admin.token = adminToken(t, dir)

	outDir := t.TempDir()
	var out, errb strings.Builder
	if code := run([]string{"cert", "issue", "--config", cfgPath,
		"--thing", "dev-1", "--policy", "device-scoped", "--out", outDir},
		&out, &errb); code != 0 {
		t.Fatalf("签发失败: %s", errb.String())
	}
	// 先确认设备存在，再签发。这里设备已存在（假服务端回 204），所以没有 PUT。
	want := []string{
		"GET /api/admin/v1/things/dev-1",
		"POST /api/admin/v1/certificates/issue",
	}
	if strings.Join(admin.calls, "|") != strings.Join(want, "|") {
		t.Fatalf("打到管理面的请求是 %v，期望 %v", admin.calls, want)
	}
	for name, want := range map[string]string{
		"dev-1.pem": "CERT",
		"dev-1.key": "KEY",
		"ca.pem":    "CHAIN",
	} {
		got, err := os.ReadFile(filepath.Join(outDir, name))
		if err != nil {
			t.Fatalf("没有写出 %s: %v", name, err)
		}
		if string(got) != want {
			t.Errorf("%s 的内容是 %q，期望 %q", name, got, want)
		}
	}
	// 私钥 600：它是唯一不能被同机其他用户读到的那份。
	st, err := os.Stat(filepath.Join(outDir, "dev-1.key"))
	if err != nil {
		t.Fatal(err)
	}
	if perm := st.Mode().Perm(); perm != 0o600 {
		t.Errorf("私钥权限是 %o，期望 600", perm)
	}
	_ = dir
}

// TestIssueFallsBackWhenNodeDown 节点没起时签发退回离线路径。
//
// 这是预置阶段的正常情形（init 之后、第一次 serve 之前），五个验收脚本与
// make demo 都这么用，所以这条回落不能撤。
func TestIssueFallsBackWhenNodeDown(t *testing.T) {
	admin := newFakeAdmin(t, "")
	dir, cfgPath := prepareNode(t, admin)
	admin.srv.Close() // 拨不通

	outDir := t.TempDir()
	var out, errb strings.Builder
	if code := run([]string{"cert", "issue", "--config", cfgPath,
		"--thing", "dev-2", "--policy", "device-scoped", "--out", outDir},
		&out, &errb); code != 0 {
		t.Fatalf("离线签发失败: %s", errb.String())
	}
	if !strings.Contains(out.String(), "文件化注册表") {
		t.Errorf("输出没有说明走的是哪条路径:\n%s", out.String())
	}
	if _, err := os.Stat(filepath.Join(outDir, "dev-2.key")); err != nil {
		t.Fatalf("离线路径没有写出私钥: %v", err)
	}
	_ = dir
}

// TestIssueCreatesMissingThing 设备不存在时先补一条再签发。
//
// 这一步是**与离线路径对齐**，不是新规矩：文件化注册表没有独立的设备记录，
// 设备随证书隐含创建，启动时的导入（importFileRegistry）也会「设备不存在就
// 补上」。少了它，同一条命令在节点起着时报「设备 X 不存在」而节点没起时成功
// ——而那种不一致正是 PKI-114 要消掉的东西。这条缺口是真机跑出来的，
// 假服务端的第一版用例没覆盖到。
func TestIssueCreatesMissingThing(t *testing.T) {
	admin := newFakeAdmin(t, "")
	admin.thingMissing = true
	admin.issue = func() any {
		return map[string]any{
			"fingerprint":    "cafe",
			"certificatePem": "C",
			"chainPem":       "H",
			"privateKeyPem":  "K",
		}
	}
	dir, cfgPath := prepareNode(t, admin)
	admin.token = adminToken(t, dir)

	var out, errb strings.Builder
	if code := run([]string{"cert", "issue", "--config", cfgPath,
		"--thing", "dev-new", "--policy", "device-scoped", "--out", t.TempDir()},
		&out, &errb); code != 0 {
		t.Fatalf("签发失败: %s", errb.String())
	}
	want := []string{
		"GET /api/admin/v1/things/dev-new",
		"PUT /api/admin/v1/things/dev-new",
		"POST /api/admin/v1/certificates/issue",
	}
	if strings.Join(admin.calls, "|") != strings.Join(want, "|") {
		t.Fatalf("打到管理面的请求是 %v，期望 %v", admin.calls, want)
	}
	// 补建时要把策略带上，否则设备没有策略，证书签出来也连不上。
	if !strings.Contains(admin.bodies[1], "device-scoped") {
		t.Errorf("补建设备的请求体 = %s", admin.bodies[1])
	}
}
