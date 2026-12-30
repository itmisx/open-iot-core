package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestConsoleCriticalFlows 把控制台的四条关键流程串在同一次启动里：
// 登录、设备列表、策略调试、MQTT 测试客户端。
//
// 拆开测时，每一条都可能还在，整页走不通却全绿。拿掉其中任一处理函数，
// 本测试在对应的一步失败。页面本身没有在浏览器里点过。
func TestConsoleCriticalFlows(t *testing.T) {
	r := newAdminRig(t, nil)
	r.start()

	code, body := r.adminReq(t, "GET", adminAPIPrefix+"/session", nil)
	if code != 200 {
		t.Fatalf("登录 = %d: %s", code, body)
	}
	var who struct {
		Name string `json:"name"`
		Role string `json:"role"`
	}
	if err := json.Unmarshal(body, &who); err != nil {
		t.Fatal(err)
	}
	if who.Name != "admin" || who.Role != "admin" {
		t.Fatalf("会话 = %+v", who)
	}

	code, body = r.adminReq(t, "PUT", adminAPIPrefix+"/things/lamp", map[string]any{})
	if code != 204 && code != 200 {
		t.Fatalf("登记设备 = %d: %s", code, body)
	}
	code, body = r.adminReq(t, "GET", adminAPIPrefix+"/things", nil)
	if code != 200 {
		t.Fatalf("设备列表 = %d: %s", code, body)
	}
	var page struct {
		Things []struct {
			Name string `json:"name"`
		} `json:"things"`
	}
	if err := json.Unmarshal(body, &page); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, th := range page.Things {
		if th.Name == "lamp" {
			found = true
		}
	}
	if !found {
		t.Fatalf("设备列表没有 lamp: %s", body)
	}

	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iot:*","Resource":"*"}]}`
	code, body = r.adminReq(t, "PUT", adminAPIPrefix+"/policies/flow", doc)
	if code != 204 {
		t.Fatalf("写策略 = %d: %s", code, body)
	}
	code, body = r.adminReq(t, "POST", adminAPIPrefix+"/authz/simulate", map[string]any{
		"policyNames": []string{"flow"},
		"action":      "iot:Publish",
		"resource":    "floor/temp",
	})
	if code != 200 {
		t.Fatalf("策略调试 = %d: %s", code, body)
	}
	var sim struct {
		Allowed bool `json:"allowed"`
	}
	if err := json.Unmarshal(body, &sim); err != nil {
		t.Fatal(err)
	}
	if !sim.Allowed {
		t.Fatalf("应放行: %s", body)
	}

	ws := dialConsoleMQTT(t, r.s.AdminAddr(), testAdminToken)
	defer ws.Close()
	ready := ws.readJSON(t)
	if ready["op"] != "ready" {
		t.Fatalf("MQTT 客户端首帧 = %v", ready)
	}
	ws.sendJSON(t, map[string]any{"op": "subscribe", "filter": "floor/#", "qos": 0})
	if ack := ws.readJSON(t); ack["op"] != "suback" {
		t.Fatalf("订阅 = %v", ack)
	}
	ws.sendJSON(t, map[string]any{
		"op": "publish", "topic": "floor/temp", "qos": 0,
		"payload": "aGk=",
	})
	var published, echoed bool
	for i := 0; i < 6 && !(published && echoed); i++ {
		frame := ws.readJSON(t)
		switch frame["op"] {
		case "published":
			published = true
		case "message":
			echoed = frame["topic"] == "floor/temp"
		default:
			t.Fatalf("意外的帧: %v", frame)
		}
	}
	if !published || !echoed {
		t.Fatal("MQTT 测试客户端没有把消息送回")
	}
}

// TestEventConsumersDoNotSubscribeThemselves 钉住「订阅在启动消费者的协程
// 之前建立」（OBS-162）。
//
// 判据是**源码**而不是时序，因为时序判不出来：订阅晚了只是让那段窗口里的
// 事件被丢掉，而 Emit 是非阻塞分发——丢掉不报错、不重试、不进任何一条可见
// 的路径。一次「启动之后立刻写」的用例是否红，取决于那个新协程有没有赶在
// 请求之前被调度到，而那在 11 核开发机上几乎总是赶上。
//
// 这条检查的由来是一次真实的回归：审计消费者的订阅原先留在 watchAudit 里，
// 而 `go s.watchAudit(...)` 一返回 Run 就继续往下走、监听端口已经在听。把
// 审计队列从 256 加深到 8192（OBS-161）之后，那次约 6 MB 的通道分配就足以
// 让协程在订阅之前被抢占——CI 上 `TestAuditLogRecordsAdminWrite` 等满 30 秒
// 拿到一个**空文件**，而本机同一份代码全绿。缓冲大小只是把概率推过了阈值，
// 真正的缺陷是「在接受流量之前订阅」这件事当时只是概率上成立。
//
// 所以要守的是两件：
//
//  1. 每个消费者的实现文件里**不得出现 `bus.Subscribe`**——它们必须收下
//     调用方给的通道。
//  2. Run 里那几次 Subscribe 必须排在全部 `go s.watchXxx(` **之前**。
//
// 少任何一件，这一层就退回「看调度运气」，而它失手时的现象是日志里少几行，
// 没有任何报错。
func TestEventConsumersDoNotSubscribeThemselves(t *testing.T) {
	for _, f := range []string{"audit.go", "connlog.go", "timeline.go", "presence.go"} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("读 %s: %v", f, err)
		}
		if strings.Contains(string(b), "bus.Subscribe") {
			t.Errorf("%s 里出现了 bus.Subscribe：订阅必须由 Run 在启动这个"+
				"消费者的协程**之前**建立，否则那段窗口里的事件被静默丢掉"+
				"（OBS-162）", f)
		}
	}

	b, err := os.ReadFile("server.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)

	// 三次订阅都要在三个 go 之前。取**最后**一次 Subscribe 与**第一个**
	// go 比，这样顺序错一个也会红。
	lastSub := strings.LastIndex(src, "s.bus.Subscribe(")
	if lastSub < 0 {
		// 锚点找不到一律 Fatal，不要当成「没问题」：Run 改写之后这条
		// 检查会变成一条永远通过的空断言（§6.3）。
		t.Fatal("server.go 里找不到 s.bus.Subscribe(：这条检查的锚点没了")
	}
	firstGo := -1
	for _, name := range []string{
		"go s.watchAudit(", "go s.watchRejections(", "go s.watchEvents(",
		// presence 也在这张表里（§6.5：标准一旦立下对全部同类生效）。
		// 它比另外三个更不能容忍那段窗口：丢掉的不是一行日志，而是
		// 「某台设备上线了」这件事本身，而订阅方（后端应用）无从察觉
		// 自己少收了一条（OBS-168）。
		"go s.watchPresence(",
	} {
		i := strings.Index(src, name)
		if i < 0 {
			t.Fatalf("server.go 里找不到 %q：这条检查的锚点没了", name)
		}
		if firstGo < 0 || i < firstGo {
			firstGo = i
		}
	}
	if lastSub > firstGo {
		t.Errorf("server.go 里有一次 s.bus.Subscribe 排在第一个 "+
			"go s.watchXxx( 之后（偏移 %d > %d）：订阅必须全部先建立，"+
			"否则监听端口已经在听而订阅还没有（OBS-162）", lastSub, firstGo)
	}
}

func writeKeys(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadDeviceKeys(t *testing.T) {
	dir := t.TempDir()
	path := writeKeys(t, dir, "keys.json", `[
		{"id":"AKID","secret":"s3cret","thing":"lamp"},
		{"id":"OTHER","secret":"s2","thing":"meter"}
	]`)
	got, err := loadDeviceKeys(path)
	if err != nil {
		t.Fatal(err)
	}
	if got["AKID"].Thing != "lamp" || got["AKID"].Secret != "s3cret" {
		t.Fatalf("钥匙 = %+v", got["AKID"])
	}
	if len(got) != 2 {
		t.Fatalf("钥匙数 = %d", len(got))
	}
}

func TestLoadDeviceKeysRejectsBadFiles(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name string
		body string
		// want 是错误信息里必须出现的片段。只断言"报错了"不够：
		// 这几条的价值全在于**报的是哪个错**——"缺 thing" 与
		// "多了 role" 指向两种完全不同的改法。
		want string
	}{
		{"重复", `[{"id":"A","secret":"s","thing":"t"},{"id":"A","secret":"s","thing":"t"}]`, "重复"},
		{"缺设备", `[{"id":"A","secret":"s","thing":""}]`, "缺少 thing"},
		{"缺密钥", `[{"id":"A","secret":"","thing":"t"}]`, "缺少 id 或 secret"},
		// 带 role 的是控制面的钥匙填错了地方（AUTH-086）。
		{"带角色", `[{"id":"A","secret":"s","thing":"t","role":"admin"}]`, "不该有 role"},
		{"空数组", `[]`, "没有 access key"},
		{"未知字段", `[{"id":"A","secret":"s","thing":"t","extra":1}]`, "解析"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeKeys(t, dir, tc.name+".json", tc.body)
			_, err := loadDeviceKeys(path)
			if err == nil {
				t.Fatal("应拒绝这份密钥文件")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("错误是 %q，里面应含 %q", err, tc.want)
			}
		})
	}
}
