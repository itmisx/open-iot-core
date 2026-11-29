package main

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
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

// TestEveryFuzzTargetIsRun 钉住「每个 Fuzz 目标都被两档各跑一次」（TST-254）。
//
// 一个没有任何命令跑的 fuzz 目标是**死的**：`go test` 只会重放它
// `testdata/fuzz/` 下的种子语料，覆盖引导的搜索一次也不发生。而它看起来是
// 活的——文件在、函数在、`go test` 绿着。审查时实测到的就是这一形状：
// `FuzzParseProxyV2TLVs` 不在 fuzz-short、不在 fuzz-long、也不在 CI，而它解的
// 是上游代理送来的字节；同一轮还发现 fuzz-long 比 fuzz-short **少**两个目标
// （FuzzClassify、FuzzGlobMatch），也就是「深搜」搜得比「短档」还少。
//
// 两档都要覆盖，理由不同：短档是每次 push 的重放集（已入库的崩溃输入从此有人
// 验），长档是真正的搜索。所以这里不接受「在其中一档里就算过」。
//
// 按函数名逐个比对，不按包：包在不在覆盖范围由上面那条用例管，而「包在、
// 这个目标没加进去」正是最容易漏的那种——新写一个 Fuzz 函数时，想起要去改
// Makefile 的概率远低于想起要写那个函数。
func TestEveryFuzzTargetIsRun(t *testing.T) {
	root := filepath.Dir(filepath.Dir(prdDir(t)))
	mk, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	shortBody, ok := makeTargetBody(string(mk), "fuzz-short:")
	if !ok {
		t.Fatal("Makefile 里找不到 fuzz-short 目标")
	}
	longBody, ok := makeTargetBody(string(mk), "fuzz-long:")
	if !ok {
		t.Fatal("Makefile 里找不到 fuzz-long 目标")
	}

	targets := fuzzTargets(t, root)
	if len(targets) == 0 {
		// 一个都找不到说明扫描写坏了，而那会让这条用例永远绿——
		// 第 6 节第 3 条那句「锚点找不到一律 Fatal，不返回空串」。
		t.Fatal("全仓库一个 Fuzz 目标都没扫到：扫描逻辑坏了")
	}
	for _, fn := range targets {
		// 比对带 `-fuzz=` 前缀：裸名字会被注释里的同名提及蹭过去，而注释
		// 不会跑任何东西。
		needle := "-fuzz=" + fn
		if !strings.Contains(shortBody, needle) {
			t.Errorf("%s 不在 fuzz-short 里：它入库的崩溃语料每次 push 都不会被重放", fn)
		}
		if !strings.Contains(longBody, needle) {
			t.Errorf("%s 不在 fuzz-long 里：这个目标从来没有被真正搜索过", fn)
		}
	}
}

// fuzzTargets 扫出全仓库的 Fuzz 函数名。
func fuzzTargets(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "node_modules", "testdata", "web", "deploy", "docs":
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		for _, ln := range strings.Split(string(b), "\n") {
			if !strings.HasPrefix(ln, "func Fuzz") {
				continue
			}
			name, _, ok := strings.Cut(strings.TrimPrefix(ln, "func "), "(")
			if ok && name != "" {
				out = append(out, name)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestSimDeepScanDefaults 钉住「`make sim` 的默认档就是注释里说的那一档」
// （TST-255）。
//
// 这一条拦的是一次真实发生过的分叉：默认值是 50 × 3000，而紧挨着的注释、
// CLAUDE.md 第 10 条与第 24 条、以及几份评审记录都把 `make sim` 说成深扫
// （200 × 5000）。于是「深扫跑过了」在记录上成立而实际没有——两档的实际
// 用时是 28 秒对 169 秒，而两者都打印 ok，差别只在搜了多少。
//
// 所以这里不写死 200 与 5000：那样就有了第三份数字，改档时又多一处要同步。
// 判据是**注释里的数字与默认值相等**，哪一边改了另一边都得跟上。
func TestSimDeepScanDefaults(t *testing.T) {
	root := filepath.Dir(filepath.Dir(prdDir(t)))
	b, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	mk := string(b)

	seeds := makeVarInt(t, mk, "SIM_SEEDS")
	ops := makeVarInt(t, mk, "SIM_OPS")

	// 注释里那句「N 个种子 × M 步」。
	m := regexp.MustCompile(`(\d+)\s*个种子\s*×\s*(\d+)\s*步`).FindStringSubmatch(mk)
	if m == nil {
		t.Fatal("Makefile 的 sim 注释里找不到「N 个种子 × M 步」：" +
			"那句话是这条用例的另一半，改措辞时请把这里一起改")
	}
	wantSeeds, _ := strconv.Atoi(m[1])
	wantOps, _ := strconv.Atoi(m[2])
	if seeds != wantSeeds || ops != wantOps {
		t.Fatalf("sim 的默认档 %d × %d 与注释说的 %d × %d 不符："+
			"文档把 `make sim` 当成深扫，默认值小于它就会让"+
			"「深扫跑过了」在记录上成立而实际没跑",
			seeds, ops, wantSeeds, wantOps)
	}
}

// makeVarInt 取一个 `NAME ?= 整数` 的值。
func makeVarInt(t *testing.T, mk, name string) int {
	t.Helper()
	m := regexp.MustCompile(`(?m)^` + name + `\s*\?=\s*(\d+)\s*$`).FindStringSubmatch(mk)
	if m == nil {
		t.Fatalf("Makefile 里找不到 %s 的默认值", name)
	}
	v, err := strconv.Atoi(m[1])
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// TestDockerfileCrossCompiles 钉住镜像的构建阶段**不跑在模拟器里**（CLU-198）。
//
// `FROM golang:... AS build` 不带 `--platform=$BUILDPLATFORM` 时，buildx 会按
// **目标**平台实例化这个阶段：构建 linux/arm64 时那个 golang 镜像本身是
// arm64 的，于是 Go 编译器跑在 QEMU 里，而紧跟着那行 `GOOS=/GOARCH=` 就成了
// 「交叉编译到自己」——什么也没省下。
//
// 这条检查的由来是一次实测：release.yml 顶上写着「二进制是交叉编译出来的
// （Go 自带，不需要模拟器），QEMU 只用于执行 arm64 基础镜像里的 apk」，而
// Dockerfile 缺了那个 flag，于是那句话不成立——CI 上多架构构建 7 分 48 秒，
// 本机 A/B 里跨架构那一半 110 秒对 53 秒。**注释描述的是意图，而没有任何
// 机制保证它**，这与「订阅先于接受流量」「make sim 的默认档」是同一个形状。
//
// 判据取「build 阶段那一行带 --platform=$BUILDPLATFORM」而不是去解析整个
// Dockerfile：要守的就是这一个 flag，而它一掉就只剩「构建变慢了」这个没人
// 会归因到它的现象。
func TestDockerfileCrossCompiles(t *testing.T) {
	root := filepath.Dir(filepath.Dir(prdDir(t)))
	b, err := os.ReadFile(filepath.Join(root, "deploy", "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	var buildStage string
	for _, ln := range strings.Split(string(b), "\n") {
		s := strings.TrimSpace(ln)
		if strings.HasPrefix(s, "FROM ") && strings.HasSuffix(s, "AS build") {
			buildStage = s
			break
		}
	}
	if buildStage == "" {
		// 锚点找不到一律 Fatal：阶段改名之后这条检查会变成永远通过的空断言。
		t.Fatal("deploy/Dockerfile 里找不到 `FROM ... AS build` 那一行")
	}
	if !strings.Contains(buildStage, "--platform=$BUILDPLATFORM") {
		t.Errorf("构建阶段缺少 --platform=$BUILDPLATFORM：%q\n"+
			"不带它，buildx 按目标平台实例化这个阶段，于是 Go 编译器跑在 QEMU 里"+
			"（CLU-198；实测 CI 上多架构构建 7 分 48 秒）", buildStage)
	}
}
