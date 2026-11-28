package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSearchWiring 钉住两样「搜」的接线方式（TST-239、TST-242）。
//
// 这条用例改过名，而每次改名都是因为规矩本身变了，不是因为不好听：最早叫
// TestNightlyFuzzIsScheduled，断言「ci.yml 里有 cron 的长时 fuzz 任务」；
// 2026-11-28 长时 fuzz 撤出 CI（TST-239），改叫 TestFuzzWiring；同日确定性模拟的
// 深扫也撤出 CI（TST-242），于是「CI 里不该有搜索」变成一条对两者都成立的规矩，
// 名字跟着变成现在这个。
//
// 搜索（fuzz、模拟深扫）与检查（门禁）的区别是：搜索不保证跑一遍能发现什么，
// 而且**失败不一定指向刚推的那个提交**。模拟深扫的失败取决于协程调度，同一批
// 种子换台机器结论就不同——MQTT-136 那次就红在一个与它毫无关系的提交上。顶着
// 构建状态的红会被当成抖动（这个仓库为此付过代价，见 TST-234、TST-238），所以
// 两样都只在本机手动跑。
//
// 两者**刻意不合成一条命令**（TST-242）：触发条件不同——fuzz-long 是改
// internal/mqtt、internal/authz、internal/shadow 之后跑，sim 是改 broker 之后跑
// ——合起来就得起一个盖不住两样的名字，而那个名字会把「什么时候该跑哪个」
// 一起遮掉。所以这里分别钉两个目标，不钉任何合集。
//
// 要守的是四件，少任何一件都会让这一层静默失效：
//
//  1. **门禁必须跑 `make fuzz-short`。** 它是现在唯一的自动检查，而它最重要的
//     作用不是搜索，是**重放已入库的崩溃语料**（`go test` 对 `testdata/fuzz`
//     下的种子一律重放，不需要 `-fuzz`）。它掉了，仓库里那两份靠 fuzz 抓到的
//     输入就再也没人验。
//  2. **四个包都要在 `fuzz-short` 里。** 少一个，那个包的崩溃语料就不再被重放
//     ——而缺的那一个不会有任何现象，正因为它检查的是「不要再出现」。
//  3. **这两条命令不得回到 CI**：ci.yml 的非注释行里不许出现 `make fuzz-long`
//     或 `make sim`。禁的是命令而不是触发器——它们不在 CI 里，挂什么触发器都
//     不会跑它们，所以与搜索无关的定时任务（依赖扫描一类）不受这条约束。
//  4. **`fuzz-long` 与 `sim` 两个目标都要留着**，前者四个包一个不少。它们是
//     TST-239 与 TST-242 的全部补偿办法；目标被删或被改名之后，文档里那两条
//     「手动跑一次」的规矩就指向不存在的命令，而这种缺失没有任何现象。
func TestSearchWiring(t *testing.T) {
	root := filepath.Dir(filepath.Dir(prdDir(t)))
	readFile := func(parts ...string) string {
		b, err := os.ReadFile(filepath.Join(append([]string{root}, parts...)...))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}

	ci := readFile(".github", "workflows", "ci.yml")
	// 第 1 条：门禁里那一档。
	if !strings.Contains(ci, "make fuzz-short") {
		t.Error(`ci.yml 缺少 "make fuzz-short"：已入库的崩溃语料从此没有任何地方重放`)
	}
	// 第 3 条：这两条命令不得回到 CI。
	//
	// 禁的是**命令**，不是触发器。第一版还禁了裸 `schedule:`，那是把一次流程
	// 决定当成架构约束：将来加一个与搜索无关的定时任务（依赖扫描、镜像重建）
	// 会被这条莫名挡下，而失败信息指向的是 TST-242——一条跟它毫无关系的需求。
	// 而且禁触发器本来就是多余的：这两条命令只要不在 CI 里，挂什么触发器都不
	// 会跑它们。门禁应当钉准确的不变量，不钉当前的文件布局。
	//
	// 只看**非注释行**：ci.yml 里那几段注释刻意写着为什么撤掉、以及手动怎么跑
	// （句子里就带着这几个命令名），那是给人看的说明，不是接线。按整篇文本
	// 匹配会把说明判成违规——第一版就是这样，而那种失败最误导人：它报
	// 「又出现了」，而其实谁都没加回来。
	wiring := stripYAMLComments(ci)
	for _, banned := range []struct{ needle, why string }{
		{"make fuzz-long", "长时 fuzz 是 11 个目标串行，买到的只是重复摇同一把骰子（TST-239）"},
		{"make sim", "模拟深扫的红不指向刚推的提交，顶着构建状态会被当成抖动（TST-242）"},
	} {
		if strings.Contains(wiring, banned.needle) {
			t.Errorf("ci.yml 又出现了 %q：%s。要改回去请先修订对应需求，"+
				"而不是直接加回来", banned.needle, banned.why)
		}
	}

	mk := readFile("Makefile")
	shortBody, ok := makeTargetBody(mk, "fuzz-short:")
	if !ok {
		t.Fatal("Makefile 里找不到 fuzz-short 目标：门禁那一档的唯一来源")
	}
	// 第 2 条：四个包都要在 fuzz-short 里。按 Makefile 变量名检查而不是按
	// 路径，因为包路径是用变量拼的。
	for _, pkg := range []string{"$(PACKET_PKG)", "$(TOPIC_PKG)", "$(AUTHZ_PKG)", "$(SHADOW_PKG)"} {
		if !strings.Contains(shortBody, pkg) {
			t.Errorf("fuzz-short 不再覆盖 %s：那个包已入库的崩溃语料从此不再被重放", pkg)
		}
	}
	longBody, ok := makeTargetBody(mk, "fuzz-long:")
	if !ok {
		t.Fatal("Makefile 里找不到 fuzz-long 目标：TST-239 的补偿办法就是手动跑它")
	}
	for _, pkg := range []string{"$(PACKET_PKG)", "$(TOPIC_PKG)", "$(AUTHZ_PKG)", "$(SHADOW_PKG)"} {
		if !strings.Contains(longBody, pkg) {
			t.Errorf("fuzz-long 不再覆盖 %s：手动深搜时会漏掉这个包", pkg)
		}
	}
	// 第 4 条的后一半：sim 这个目标要留着。
	//
	// 它撤出 CI 之后是模拟深扫唯一的入口，而 CLAUDE.md 第 10 条与 TST-242 写的
	// 「改动 broker 之后手动跑一次」指的就是它。
	if _, ok := makeTargetBody(mk, "sim:"); !ok {
		t.Fatal("Makefile 里找不到 sim 目标：模拟深扫撤出 CI 之后它是唯一的入口")
	}
}

// makeTargetBody 取一个 make 目标的配方（到下一个空行为止）。
//
// 锚点找不到时返回 false 而不是空串：空串会让上面每一条 Contains 都失败并
// 报成「四个包全都缺」，而真因是目标被改名了——这正是第 6 节第 3 条说的
// 「锚点找不到一律 Fatal，不返回空串」。
func makeTargetBody(mk, target string) (string, bool) {
	i := strings.Index(mk, "\n"+target)
	if i < 0 {
		return "", false
	}
	rest := mk[i+1:]
	if body, _, ok := strings.Cut(rest, "\n\n"); ok {
		return body, true
	}
	return rest, true
}

// stripYAMLComments 去掉整行注释，保留其余行。
//
// 只处理整行注释（trim 后以 # 开头）：行尾注释在这份 workflow 里没有出现，
// 而「# 在引号里」这种情况一旦要处理就得真的解析 YAML，那是另一回事。
func stripYAMLComments(s string) string {
	lines := strings.Split(s, "\n")
	out := lines[:0]
	for _, ln := range lines {
		if strings.HasPrefix(strings.TrimSpace(ln), "#") {
			continue
		}
		out = append(out, ln)
	}
	return strings.Join(out, "\n")
}
