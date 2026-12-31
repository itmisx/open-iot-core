package main

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestReleaseWorkflowWiring 钉住「workflow 里引用的东西在仓库里真的存在」
// （TST-262）。
//
// 这一层拦的是一类只在**打 tag 时**才显形的失败，而那是本仓库最贵的发现
// 时机：release 的 image 任务是先推镜像再冒烟，所以镜像已经带着这个版本号
// 公开出去了，二进制与 Release 页也已经建好，只有最后那一步红——回滚要删
// tag、删 Release、覆盖一个已经推上去的标签。
//
// 2026-11-30 的 v0.0.8 就是这么挂的：PKI 那一轮把 `init` 的日志从
// 「PKI 已生成」改成「PKI 已初始化」（单层自签 CA，PKI-115 至 PKI-119），
// 而冒烟测试那条 `grep -q` 还写着旧的那句。**门禁全绿、main 上的 ci 全绿**
// ——那个字面量不在任何 Go 代码里，没有任何编译期或测试期的东西认得它。
//
// 四条按同一个形状比对，它们都是「workflow 单方面记着一个名字」：
//
//  1. **`grep -q` 的字面量必须在仓库的 Go 代码或 shell 脚本里找得到。**
//     冒烟测试全靠它判断那条路径真的走到了；字面量一旦对不上，grep 必然
//     失败，而失败的时刻是发布而不是合并。反过来的那一半（日志改了但
//     grep 跟着改）这条用例管不了，也不需要管：它要的只是**两边同时存在**。
//  2. **`-v $PWD/<路径>` 挂载的宿主路径必须存在。** 同一个提交里
//     `deploy/standalone/` 改成了 `deploy/docker/`，三处挂载跟着改对了，
//     而那只是因为改的人记得。路径不存在时 docker 会**建一个同名的空目录**
//     挂进去（不报错），于是容器里那份配置是空的，症状落在后面某一步。
//  3. **`file:` 指的 Dockerfile 必须存在。** 它是构建镜像的唯一输入。
//  4. **`make <目标>` 必须是 Makefile 里真有的目标**，`./cmd/...` 必须是
//     真有的包。前者挪一次名字（gate 曾等于另外一串目标）就会让发布在
//     第一步失败。
//
// 刻意**不**检查 `files:` 列的那些产物（`dist/openiotd-*`）：它们是上一步
// 生成的，在源码树里本来就不存在，断言它们存在就是断言一件错的事。
func TestReleaseWorkflowWiring(t *testing.T) {
	root := filepath.Dir(filepath.Dir(prdDir(t)))
	wfDir := filepath.Join(root, ".github", "workflows")
	ents, err := os.ReadDir(wfDir)
	if err != nil {
		t.Fatal(err)
	}
	// 一个 workflow 都没读到说明目录挪了位置，而那会让这条用例永远绿
	// ——CLAUDE.md 第 6 节第 3 条那句「锚点找不到一律 Fatal」。
	if len(ents) == 0 {
		t.Fatal(".github/workflows 下一个文件都没有：这条用例从此什么都不检查")
	}

	sources := repoLiteralSources(t, root)
	targets := makefileTargets(t, root)

	var checkedGreps int
	for _, e := range ents {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".yml") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(wfDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		// 只看非注释行：这两份 workflow 的注释里大量引用命令名与路径
		// （为什么撤掉某个任务、手动怎么跑），按整篇文本匹配会把说明
		// 判成接线——searchwiring_test.go 的第一版踩过这个坑。
		wiring := stripYAMLComments(string(b))

		// 第 1 条：grep 的字面量。
		for _, m := range reGrepLiteral.FindAllStringSubmatch(wiring, -1) {
			lit := m[1]
			if lit == "" {
				lit = m[2]
			}
			if lit == "" {
				continue
			}
			checkedGreps++
			if !literalExists(sources, lit) {
				t.Errorf("%s 的 `grep -q %q` 在仓库里找不到这句话："+
					"产出它的代码改了措辞而这里没跟上，冒烟测试必然失败，"+
					"而失败时镜像已经推出去了（v0.0.8 就是这么挂的）", e.Name(), lit)
			}
		}

		// 第 2 条：挂载的宿主路径。
		for _, m := range reMountPath.FindAllStringSubmatch(wiring, -1) {
			requirePath(t, root, e.Name(), m[1],
				"docker 会建一个同名空目录挂进去而不报错，症状落在后面某一步")
		}

		// 第 3 条：Dockerfile。
		for _, m := range reDockerfile.FindAllStringSubmatch(wiring, -1) {
			requirePath(t, root, e.Name(), m[1], "它是构建镜像的唯一输入")
		}

		// 调用的本仓库 workflow 要存在且允许被调用。
		for _, m := range reLocalWorkflow.FindAllStringSubmatch(wiring, -1) {
			called, err := os.ReadFile(filepath.Join(root, m[1]))
			if err != nil || !reWorkflowCall.MatchString(stripYAMLComments(string(called))) {
				t.Errorf("%s 调用了 %s，而它不存在或没有声明 workflow_call：打 tag 时整个流程起不来", e.Name(), m[1])
			}
		}

		// 第 4 条：make 目标与 go 包。
		for _, m := range reMakeTarget.FindAllStringSubmatch(wiring, -1) {
			if !targets[m[1]] {
				t.Errorf("%s 调用了 `make %s`，而 Makefile 里没有这个目标："+
					"发布会在第一步失败", e.Name(), m[1])
			}
		}
		for _, m := range reGoPkgPath.FindAllStringSubmatch(wiring, -1) {
			requirePath(t, root, e.Name(), strings.TrimPrefix(m[0], "./"),
				"交叉编译那一步会直接报 no such package")
		}
	}

	// 冒烟测试至少有一条 grep 判据。它为零说明判据被删了，而那种删除没有
	// 任何现象：冒烟测试照样绿，只是不再证明任何东西。
	if checkedGreps == 0 {
		t.Error("workflow 里一条 `grep -q` 判据都没有：" +
			"冒烟测试只剩「容器起来了」，而 /readyz 在 PKI 没生成时也会返回 ready")
	}
}

// 发布必须等完整门禁（TST-414）。少一个 needs 没有任何现象：镜像照样推出去，只是
// 不再有人保证它过了门禁。
func TestReleaseWaitsForGate(t *testing.T) {
	root := filepath.Dir(filepath.Dir(prdDir(t)))
	read := func(name string) map[string]string {
		b, err := os.ReadFile(filepath.Join(root, ".github", "workflows", name))
		if err != nil {
			t.Fatal(err)
		}
		_, jobs, ok := strings.Cut(stripYAMLComments(string(b)), "\njobs:\n")
		if !ok {
			t.Fatalf("%s 里找不到 jobs", name)
		}
		out := map[string]string{}
		at := reJobName.FindAllStringSubmatchIndex(jobs, -1)
		for i, m := range at {
			end := len(jobs)
			if i+1 < len(at) {
				end = at[i+1][0]
			}
			out[jobs[m[2]:m[3]]] = jobs[m[1]:end]
		}
		return out
	}
	release := read("release.yml")
	if !strings.Contains(release["gate"], "\n    uses: ./.github/workflows/ci.yml\n") {
		t.Error("release.yml 的 gate 没有调用 ci.yml：发布前跑的不再是合并时那份检查")
	}
	if len(release) < 3 {
		t.Fatalf("release.yml 只解析出 %d 个任务", len(release))
	}
	for name, body := range release {
		if name != "gate" && !strings.Contains(body, "\n    needs: gate\n") {
			t.Errorf("release.yml 的 %s 不等 gate：没过门禁的版本会被发出去", name)
		}
		if strings.Contains(body, "\n    if:") {
			t.Errorf("release.yml 的 %s 带了任务级 if：它会取代「gate 成功才开始」这个默认条件", name)
		}
	}
	ci := read("ci.yml")
	for _, name := range []string{"checks", "tests", "gate", "vuln"} {
		if ci[name] == "" {
			t.Errorf("ci.yml 没有 %s：发布前少了这一项检查", name)
		}
	}
}

var (
	reJobName       = regexp.MustCompile(`(?m)^  ([a-z][a-z0-9_-]*):[ \t]*$`)
	reLocalWorkflow = regexp.MustCompile(`(?m)^\s*uses:\s*\./(\S+\.yml)\s*$`)
	reWorkflowCall  = regexp.MustCompile(`(?m)^  workflow_call:`)
	// `grep -q "…"` 或 `grep -q '…'`，容忍 -qi 一类的组合短选项。
	reGrepLiteral = regexp.MustCompile(`grep\s+-[a-zA-Z]*q[a-zA-Z]*\s+(?:"([^"]*)"|'([^']*)')`)
	// `-v "$PWD/deploy/docker/openiotd.yaml:/etc/…"` 里的宿主路径部分。
	reMountPath = regexp.MustCompile(`\$PWD/([A-Za-z0-9._/-]+)`)
	// docker/build-push-action 的 `file:` 键（单数；复数的 `files:` 列的是产物）。
	reDockerfile = regexp.MustCompile(`(?m)^\s*file:\s*(\S+)\s*$`)
	reMakeTarget = regexp.MustCompile(`\bmake\s+([a-z][a-z0-9-]*)`)
	reGoPkgPath  = regexp.MustCompile(`\./cmd/[A-Za-z0-9._/-]+`)
)

// requirePath 断言 workflow 引用的路径在仓库里存在。
func requirePath(t *testing.T, root, wf, rel, why string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(root, rel)); err != nil {
		t.Errorf("%s 引用了 %s，而仓库里没有这个路径：%s", wf, rel, why)
	}
}

// literalExists 在仓库的 Go 代码与 shell 脚本里找一句字面量。
func literalExists(sources []string, lit string) bool {
	for _, s := range sources {
		if strings.Contains(s, lit) {
			return true
		}
	}
	return false
}

// repoLiteralSources 读出仓库里可能产出日志的那些文件（Go 与 shell）。
//
// 只收这两类：冒烟测试 grep 的是容器的 stdout，而那只可能来自 Go 代码里的
// 日志或镜像里那个入口脚本。把范围放到「所有文本文件」会让一句写在文档里的
// 旧措辞替一处真实的失配背书——而文档正是最容易留着旧措辞的地方。
//
// `_test.go` 同样排除，理由是同一条：**这个文件自己的注释里就写着那句旧
// 措辞**（它是这条用例的由来），于是第一版反向验证时把 grep 改回
// 「PKI 已生成」竟然还是绿的——用例替自己的注释背了书。而真正产出那行日志
// 的代码一定不在测试里。
func repoLiteralSources(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "node_modules", "dist", ".demo", "docs", "web":
				return fs.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, "_test.go") {
			return nil
		}
		if !strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, ".sh") {
			return nil
		}
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		out = append(out, string(b))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) == 0 {
		t.Fatal("一个 Go/shell 源文件都没扫到：扫描逻辑坏了")
	}
	return out
}

// makefileTargets 取 Makefile 里所有行首目标。
func makefileTargets(t *testing.T, root string) map[string]bool {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	re := regexp.MustCompile(`(?m)^([a-zA-Z][a-zA-Z0-9_.-]*):`)
	for _, m := range re.FindAllStringSubmatch(string(b), -1) {
		out[m[1]] = true
	}
	if len(out) == 0 {
		t.Fatal("Makefile 里一个目标都没解析出来：扫描逻辑坏了")
	}
	return out
}
