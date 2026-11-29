package server

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/awsapi"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/sigv4"
)

// TestAuditLogRecordsAdminWrite 验证管理面写操作进独立审计文件。
//
// 请求体里放了一段私钥形状的文字，令牌也是已知的。文件里出现其中
// 任何一个，说明审计把请求原文或凭证写进去了。去掉 emit，则等不到 PutThing。
func TestAuditLogRecordsAdminWrite(t *testing.T) {
	r := newAdminRig(t, nil)
	r.start()
	code, raw := r.adminReq(t, http.MethodPut, adminAPIPrefix+"/things/lamp", map[string]any{
		"attributes": map[string]string{"note": "-----BEGIN PRIVATE KEY-----\nnot-a-real-key"},
	})
	if code != http.StatusNoContent {
		t.Fatalf("写入 = %d %s", code, raw)
	}
	body := waitAudit(t, filepath.Join(r.dd.Root(), auditLogName), `"action":"PutThing"`)
	if !strings.Contains(body, `"actor":"admin"`) || !strings.Contains(body, `"target":"lamp"`) {
		t.Fatalf("审计 = %s", body)
	}
	if strings.Contains(body, testAdminToken) || strings.Contains(body, "PRIVATE KEY") {
		t.Fatalf("审计带上了令牌或私钥: %s", body)
	}
}

// TestAuditLogSkipsFailedAWSWrite 验证兼容面只记已经生效的写操作，且不记密钥。
//
// 第二次创建同一台设备会失败。若失败也被记下来，文件里会有两行 CreateThing。
func TestAuditLogSkipsFailedAWSWrite(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) {
		c.AWSAPI.Enabled = true
		c.AWSAPI.Region = "us-east-1"
		c.AWSAPI.EndpointAddress = "127.0.0.1:8883"
	})
	r.start()
	cred := r.newAWSKey("admin")

	payload := []byte(`{"attributePayload":{"attributes":{"note":"-----BEGIN PRIVATE KEY-----\nabc"}}}`)
	call := func() (int, []byte) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost,
			"http://"+r.s.AdminAddr()+awsapi.Prefix+"/things/bulb", strings.NewReader(string(payload)))
		if err != nil {
			t.Fatal(err)
		}
		signAWS(t, req, payload, sigv4.ServiceIoT, cred)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, raw
	}
	code, raw := call()
	if code != http.StatusOK {
		t.Fatalf("创建 = %d %s", code, raw)
	}
	code, raw = call()
	if code != http.StatusConflict {
		t.Fatalf("重复创建 = %d %s", code, raw)
	}

	body := waitAudit(t, filepath.Join(r.dd.Root(), auditLogName), `"action":"CreateThing"`)
	time.Sleep(100 * time.Millisecond)
	again, err := os.ReadFile(filepath.Join(r.dd.Root(), auditLogName))
	if err != nil {
		t.Fatal(err)
	}
	body = string(again)
	if strings.Count(body, `"action":"CreateThing"`) != 1 {
		t.Fatalf("CreateThing 出现 %d 次: %s", strings.Count(body, `"action":"CreateThing"`), body)
	}
	if !strings.Contains(body, `"actor":"ak:`+cred.id+`"`) || !strings.Contains(body, `"target":"bulb"`) {
		t.Fatalf("审计 = %s", body)
	}
	if strings.Contains(body, cred.secret) || strings.Contains(body, "PRIVATE KEY") {
		t.Fatalf("审计带上了密钥或私钥: %s", body)
	}
	var line auditLine
	if err := json.Unmarshal([]byte(strings.TrimSpace(strings.Split(body, "\n")[0])), &line); err != nil {
		t.Fatal(err)
	}
}

// TestAppendAuditIsOneJSONLine 钉住命令行追加的那一行：时间用调用方给的，
// 文件权限 600，两次调用是两行而不是互相覆盖。
func TestAppendAuditIsOneJSONLine(t *testing.T) {
	dir := t.TempDir()
	if err := AppendAudit(dir, 1_700_000_000_000, "node-a", "cert issue",
		"IssueCertificate", "abcd thing=lamp"); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(dir, auditLogName))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("权限 = %o，期望 600", fi.Mode().Perm())
	}
	if err := AppendAudit(dir, 1_700_000_000_001, "node-a", "cert revoke",
		"RevokeCertificate", "abcd"); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(dir, auditLogName))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(body)), "\n")
	if len(lines) != 2 {
		t.Fatalf("应有 2 行，得到 %q", body)
	}
	var line auditLine
	if err := json.Unmarshal([]byte(lines[0]), &line); err != nil {
		t.Fatal(err)
	}
	if line.At != 1_700_000_000_000 || line.Node != "node-a" || line.Actor != "cli" ||
		line.Action != "IssueCertificate" || line.Target != "abcd thing=lamp" || line.Seq != 0 {
		t.Fatalf("首行 = %+v", line)
	}
}

func waitAudit(t *testing.T, path, needle string) string {
	t.Helper()
	deadline := time.Now().Add(testPatience)
	var last string
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(path)
		if err == nil && strings.Contains(string(b), needle) {
			return string(b)
		}
		if err == nil {
			last = string(b)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("审计日志里没有 %q，内容 = %q", needle, last)
	return ""
}

// TestAuditLogRotates 钉住审计日志有上限（OBS-161）。
//
// 此前它不轮转：只 O_APPEND 加逐行 fsync，一直长到把盘写满——而它和 raft 的
// WAL、bbolt 的库在同一个卷上，所以终局不是「审计写不下去」而是**复制层写
// 不下去、节点下线**。事件日志那一侧早就有轮转，审计这边漏了，而「文件在长」
// 这件事要几个月才看得见。
//
// 同时钉住上限真的是上限：最老的那一代要被删掉。只往后加编号的实现也会
// 「轮转」，但盘照样满，而那种实现看起来是对的。
func TestAuditLogRotates(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, auditLogName)
	const maxBytes = 64

	open := func() *os.File {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	f := open()
	t.Cleanup(func() { _ = f.Close() })

	// 没超限时不动：返回 nil 句柄，调用方继续用原来那个。
	if _, err := f.Write([]byte("short\n")); err != nil {
		t.Fatal(err)
	}
	nf, err := rotateAuditLog(f, path, maxBytes)
	if err != nil || nf != nil {
		t.Fatalf("未超限却轮转了：nf=%v err=%v", nf, err)
	}

	// 轮转 auditLogKeep+2 次，每次写够字节。第 i 代的内容里带着代号，
	// 于是能验「.1 是最新的那一份」而不只是「有 N 个文件」。
	for gen := 1; gen <= auditLogKeep+2; gen++ {
		if _, err := f.Write([]byte(strings.Repeat("x", maxBytes) +
			"\ngen=" + strconv.Itoa(gen) + "\n")); err != nil {
			t.Fatal(err)
		}
		nf, err := rotateAuditLog(f, path, maxBytes)
		if err != nil {
			t.Fatalf("第 %d 次轮转失败: %v", gen, err)
		}
		if nf == nil {
			t.Fatalf("第 %d 次应当轮转", gen)
		}
		f = nf
	}
	t.Cleanup(func() { _ = f.Close() })

	// 上限成立：当前文件加归档一共不超过 keep+1 份。
	//
	// 判据是**数文件**，不是「第 keep+1 代不存在」。后者是个进不去的断言：
	// 代次后移的循环本来就只写到 .keep，所以那个编号永远不会出现，哪怕把
	// 「删最老一代」整句去掉它也照旧绿（第一版正是这样，反向验证时发现的）。
	// 数文件则真的能红——换成「往后加新编号」那种实现时它立刻失败，而那种
	// 实现看起来也在轮转，只是盘照样满。
	entries, err := filepath.Glob(path + "*")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) > auditLogKeep+1 {
		t.Fatalf("审计日志共 %d 份，超过上限 %d：%v",
			len(entries), auditLogKeep+1, entries)
	}
	// .1 是最新归档。
	b, err := os.ReadFile(path + ".1")
	if err != nil {
		t.Fatal(err)
	}
	if want := "gen=" + strconv.Itoa(auditLogKeep+2); !strings.Contains(string(b), want) {
		t.Fatalf(".1 不是最新的那一份，期望含 %q", want)
	}
	// 当前文件是新开的，空的。
	st, err := os.Stat(path)
	if err != nil || st.Size() != 0 {
		t.Fatalf("轮转后当前文件应为空：%v %v", st, err)
	}
}
