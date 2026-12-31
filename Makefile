# open-iot-core 构建与门禁
#
# PRD docs/prd/19-testing.md 的 TST-070 至 TST-076 定义了合并门禁，
# 本文件是其可执行形式。CI 与本地执行同一套目标。

GO        ?= go
# 真实集群、生产许可及九节点场景都在 server 包里，顺序执行累计超过30分钟
# （TST-341）；整包预算不改变任何单场景期限。门禁把它拆到多个进程并行
# （TST-383），这个预算在那里按单条用例生效，其余目标仍是整包。
TEST_PACKAGE_TIMEOUT ?= 60m
PKGS      := ./...
# 整体覆盖率的分母是**随二进制发布的**包（TST-166）。
#
# tools/ 下的两样东西（契约检查器与压测器）不进二进制：把一个没有行覆盖的
# 开发工具算进分母，等于用门禁的余量去抵一件与产品行为无关的事——压测器
# 一加进来，整体覆盖率从 85.2% 掉到 82.2%，而产品代码一行没改。
# 它们该有的那种验证是另一类：vet、fmt 与「量出来的数对不对」的用例
# （tools/mqttbench/main_test.go 盯的是算错了也没有现象的那几处）。
COVER_PKGS := ./cmd/... ./internal/...
# server 与 cluster 两个包单独由 scripts/test-parallel.sh 跑，其余的照常 go test。
# 用 = 而不是 :=，免得每个无关目标也付一次 go list。
PARALLEL_RE = github.com/itmisx/open-iot-core/internal/(server|cluster)
RACE_REST  = $(shell $(GO) list $(PKGS) | grep -vxE '$(PARALLEL_RE)')
COVER_REST = $(shell $(GO) list $(COVER_PKGS) | grep -vxE '$(PARALLEL_RE)')
PARALLEL   = GO='$(GO)' TEST_PACKAGE_TIMEOUT=$(TEST_PACKAGE_TIMEOUT) scripts/test-parallel.sh
MQTT_PKGS  := ./internal/mqtt/...
# TST-010 要求 95% 覆盖率的包：协议层与策略层
# 严格档：语义保真度直接决定兼容性的包。
# shadow 在列是因为 PRD SHDW-021 明说元数据语义是最易做错的一处，
# 而做错的表现是文档对设备撒谎——没有任何操作会报错。
STRICT_PKGS := ./internal/mqtt/... ./internal/authz/... ./internal/shadow/...
# fuzz 的 -fuzz 标志只接受单个包，故按包逐一列出
PACKET_PKG := ./internal/mqtt/packet/
TOPIC_PKG  := ./internal/mqtt/topic/
AUTHZ_PKG  := ./internal/authz/
SHADOW_PKG := ./internal/shadow
# BROKER_PKG 只为 fuzz 两档而存在：PROXY v2 的 TLV 解析在这个包里，而它
# 解的是上游代理送来的字节（TST-254）。
BROKER_PKG := ./internal/broker/
BENCH_PKGS := $(PACKET_PKG) $(TOPIC_PKG) $(AUTHZ_PKG) ./internal/router/ ./internal/meta/
FUZZTIME  ?= 30s
# demo 的产物目录。与 scripts/demo.sh 的同名变量是同一个旋钮，
# export 是必要的：Makefile 里 ?= 定义的变量不会自动进到 recipe 的环境里，
# 不 export 则 `make demo DEMO_DIR=x` 只改了 clean 这一半，脚本仍用 .demo。
DEMO_DIR  ?= .demo
export DEMO_DIR
COVERFILE := coverage.out

.PHONY: all
all: gate

# ---------- 门禁：合并前必须全绿 ----------
.PHONY: gate
gate: fmt-check vet contract test-race cover-check cross fuzz-short

.PHONY: fmt-check
fmt-check:
	@out=$$(gofmt -l .); \
	if [ -n "$$out" ]; then echo "格式不规范:"; echo "$$out"; exit 1; fi
	@echo "fmt: 通过"

# 可选的本地整理，使用比 gofmt 更严的 gofumpt。不进门禁，
# 以免 CI 依赖网络下载与工具链切换。
.PHONY: fmt
fmt:
	@$(GO) run mvdan.cc/gofumpt@v0.7.0 -w .

.PHONY: vet
vet:
	@$(GO) vet $(PKGS)
	@echo "vet: 通过"
# ARCH-052 至 ARCH-058：架构契约的机械检查。
# 规则表在 tools/contractcheck/main.go，新增契约时在那里登记。
.PHONY: contract
contract:
	@$(GO) run ./tools/contractcheck

# 全部用例，不带竞态检测与覆盖率。server 与 cluster 同样走多进程并行（TST-391）：
# 留在 go test ./... 里就是几百条在一个进程里排队，比门禁那一遍还慢。
.PHONY: test
test:
	@$(GO) test -timeout=$(TEST_PACKAGE_TIMEOUT) $(RACE_REST)
	@$(PARALLEL) cluster
	@$(PARALLEL) server

# 日常改完就跑的一档：只少 server 里起多节点集群的那几十条（TST-393）。
# 它不替代 gate；改到成员变更、放置、围栏时，另外点名跑对应的那几条。
.PHONY: test-quick
test-quick:
	@$(GO) test -timeout=$(TEST_PACKAGE_TIMEOUT) $(RACE_REST)
	@$(PARALLEL) cluster
	@TEST_QUICK=1 $(PARALLEL) server

# TST-074：竞态检测下全部测试通过。
#
# server 与 cluster 单列成 test-server、test-cluster，由 test-race 与 cover-check 共同
# 依赖：它们占整个门禁的大头，竞态与覆盖率在同一遍里取（TST-387）。同一条 make 命令里各跑一次，
# 所以两个目标要写在一条命令里（`make test-race cover-check`），分成两条就是两遍。
# 其余包仍各跑一遍：内存基线在竞态插桩下量不准，而它们合起来只要几分钟。
.PHONY: test-race
test-race: test-race-rest test-cluster test-server
	@echo "race: 通过"

.PHONY: test-race-rest
test-race-rest:
	@$(GO) test -timeout=$(TEST_PACKAGE_TIMEOUT) -race $(RACE_REST)

.PHONY: test-server
test-server:
	@$(PARALLEL) server $(COVERFILE).server

.PHONY: test-cluster
test-cluster:
	@$(PARALLEL) cluster $(COVERFILE).cluster

.PHONY: cover
cover:
	@$(GO) test -timeout=$(TEST_PACKAGE_TIMEOUT) -coverprofile=$(COVERFILE) -coverpkg=$(PKGS) $(PKGS)
	@$(GO) tool cover -func=$(COVERFILE) | tail -1

# TST-010：协议层与策略层不低于 95%，整体不低于 85%
.PHONY: cover-check
# 整体覆盖率那一步的输出先收进临时文件，失败时再打出来。
#
# 原先它是 >/dev/null：成功时挡掉了几十行 ok 噪声，失败时也把**唯一的线索**
# 一起挡掉了——整个 gate 里最容易失败的就是这一步（它紧跟在 test-race 之后，
# 整包再跑一遍而资源还没回落），而失败现场只剩一行
# 「make: *** [cover-check] Error 1」，连哪个包哪条用例都看不到。
#
# 打印的正则也踩过一次：原先是 `^(FAIL|--- FAIL|panic)`，锚在行首，而 Go 把
# **子用例的 --- FAIL 与断言消息都缩进输出**。于是 2026-11-28 的两轮门禁只留下
# 一行「--- FAIL: TestOfflineQueueDeliversAcrossSessions (30.00s)」——连那条
# 用例自己打的服务端状态（rig.diag）都被吃掉了，而那正是定位的全部线索。
# 所以这里连 `_test.go:NN:` 的消息行一起打，上限也从 20 行提到 40 行。
cover-check: test-cluster test-server
	@$(MAKE) --no-print-directory cover-rest
	@$(MAKE) --no-print-directory cover-total
	@echo "cover: 通过"

# cover-check 拆成两步，是为了让 CI 在不同机器上跑（TST-407）；本机照旧用 cover-check。
.PHONY: cover-rest
cover-rest:
	@for pkg in $(STRICT_PKGS); do \
		$(GO) test -timeout=$(TEST_PACKAGE_TIMEOUT) -coverprofile=$(COVERFILE).strict -coverpkg=$$pkg $$pkg >/dev/null || exit 1; \
		pct=$$($(GO) tool cover -func=$(COVERFILE).strict | tail -1 | awk '{gsub("%","",$$3); print $$3}'); \
		printf "%-24s 覆盖率: %s%%（门槛 95%%）\n" "$$pkg" "$$pct"; \
		awk -v p=$$pct -v n=$$pkg 'BEGIN { if (p+0 < 95) { print n" 低于门槛 95%"; exit 1 } }' || exit 1; \
	done
	@out=$$(mktemp); \
	if ! $(GO) test -timeout=$(TEST_PACKAGE_TIMEOUT) -coverprofile=$(COVERFILE) \
		-coverpkg=$$(echo $(COVER_PKGS) | tr ' ' ,) $(COVER_REST) >$$out 2>&1; then \
		grep -E "^(FAIL|panic)|(--- FAIL)|_test\.go:[0-9]+:" $$out | head -40; \
		echo "（完整输出：$$out）"; \
		exit 1; \
	fi; \
	rm -f $$out

.PHONY: cover-total
cover-total:
# 三份 profile 的分母相同（同一个 -coverpkg），cover 会把重复的块并起来，
# 所以接在后面就行；只去掉后两份的 mode 行。
	@for part in cluster server; do \
		tail -n +2 $(COVERFILE).$$part >>$(COVERFILE) || exit 1; rm -f $(COVERFILE).$$part; \
	done
	@pct=$$($(GO) tool cover -func=$(COVERFILE) | tail -1 | awk '{gsub("%","",$$3); print $$3}'); \
	echo "整体覆盖率:        $$pct%（门槛 85%）"; \
	awk -v p=$$pct 'BEGIN { if (p+0 < 85) { print "低于门槛 85%"; exit 1 } }'

# CI 上一台机器跑的那一份：make test-shard SHARD_PKG=server SHARD=2/4
.PHONY: test-shard
test-shard:
	@TEST_SHARD=$(SHARD) $(PARALLEL) $(SHARD_PKG) $(COVERFILE).$(SHARD_PKG).$(subst /,of,$(SHARD))

# CI 上最后汇总：核对各份合起来一条不少，再判整体覆盖率。
.PHONY: ci-merge
ci-merge:
	@scripts/merge-shards.sh cluster $(COVERFILE).cluster
	@scripts/merge-shards.sh server $(COVERFILE).server
	@$(MAKE) --no-print-directory cover-total

.PHONY: cover-html
cover-html: cover
	@$(GO) tool cover -html=$(COVERFILE) -o coverage.html
	@echo "已生成 coverage.html"

# TST-073：三平台交叉编译，且不依赖 CGO（NFR-050）
.PHONY: cross
cross:
	@for t in linux/amd64 linux/arm64 darwin/arm64; do \
		os=$${t%/*}; arch=$${t#*/}; \
		GOOS=$$os GOARCH=$$arch CGO_ENABLED=0 $(GO) build -o /dev/null $(PKGS) || exit 1; \
		echo "cross $$t: 通过"; \
	done

# TST-012：每次运行短时 fuzz；长时 fuzz 见 fuzz-long（按需手动，不在 CI 里，TST-239）
#
# **预算按迭代数而不是墙钟**（TST-258）。`-fuzztime=5s` 这种墙钟预算把这一步
# 变成了跟时钟赛跑：Go 在开始搜索之前要先把 `$GOCACHE/fuzz` 里的整份缓存语料
# 跑一遍（"gathering baseline coverage"），而那一步也算在预算里——机器一慢就
# 可能在做任何有效搜索之前先到期，报的是 `context deadline exceeded`。那不是
# 一个崩溃输入，是基建超时，而它顶着的是「门禁红了」这个信号。v0.0.2 的 release
# 就是这么挂的（`FuzzValidateFilter`），而本机 GOMAXPROCS=2 连跑 3 次全绿。
#
# 换成 `Nx` 之后这一步做的是**确定的工作量**，没有时间预算也就不存在那个超时。
# 两档迭代数按本机实测速率定（11 核，execs/秒）：解析器那几个 35 万到 56 万，
# 而 FuzzGlobMatch 只有 2.5 万、shadow 的合并 4.4 万。用同一个数会让最慢那个
# 拖到几十秒，所以分两档——取值让 CI（4 核，约为本机三分之一）上每个目标
# 落在几秒量级，总时长与改之前相当。
FUZZ_SHORT_FAST ?= 1000000x
FUZZ_SHORT_SLOW ?= 50000x
.PHONY: fuzz-short
fuzz-short:
	@$(GO) test $(PACKET_PKG) -run=XXX -fuzz=FuzzDecode -fuzztime=$(FUZZ_SHORT_FAST)
	@$(GO) test $(PACKET_PKG) -run=XXX -fuzz=FuzzReadFixedHeader -fuzztime=$(FUZZ_SHORT_FAST)
	@$(GO) test $(PACKET_PKG) -run=XXX -fuzz=FuzzValidateUTF8 -fuzztime=$(FUZZ_SHORT_FAST)
	@$(GO) test $(TOPIC_PKG) -run=XXX -fuzz=FuzzTrieAgreesWithPairwise -fuzztime=$(FUZZ_SHORT_FAST)
	@$(GO) test $(TOPIC_PKG) -run=XXX -fuzz=FuzzValidateFilter -fuzztime=$(FUZZ_SHORT_FAST)
	@$(GO) test $(TOPIC_PKG) -run=XXX -fuzz=FuzzValidateName -fuzztime=$(FUZZ_SHORT_FAST)
	@$(GO) test $(TOPIC_PKG) -run=XXX -fuzz=FuzzMatch -fuzztime=$(FUZZ_SHORT_FAST)
	@$(GO) test $(TOPIC_PKG) -run=XXX -fuzz=FuzzClassify -fuzztime=$(FUZZ_SHORT_FAST)
	@$(GO) test $(AUTHZ_PKG) -run=XXX -fuzz=FuzzParseDocument -fuzztime=$(FUZZ_SHORT_SLOW)
	@$(GO) test $(AUTHZ_PKG) -run=XXX -fuzz=FuzzGlobMatch -fuzztime=$(FUZZ_SHORT_SLOW)
	@$(GO) test $(AUTHZ_PKG) -run=XXX -fuzz=FuzzEvalNeverPanics -fuzztime=$(FUZZ_SHORT_FAST)
	@$(GO) test $(SHADOW_PKG) -run=XXX -fuzz=FuzzMergeKeepsInvariants -fuzztime=$(FUZZ_SHORT_SLOW)
	@$(GO) test $(SHADOW_PKG) -run=XXX -fuzz=FuzzDecodeNeverPanics -fuzztime=$(FUZZ_SHORT_SLOW)
	@$(GO) test $(SHADOW_PKG) -run=XXX -fuzz=FuzzParseRequestNeverPanics -fuzztime=$(FUZZ_SHORT_SLOW)
	@$(GO) test $(BROKER_PKG) -run=XXX -fuzz=FuzzParseProxyV2TLVs -fuzztime=$(FUZZ_SHORT_SLOW)
	@echo "fuzz-short: 通过"

# fuzz-long 不在任何流水线里（TST-239、TST-242）：它是 15 个目标 × FUZZTIME
# 串行，默认 30s 约 7 分半，FUZZTIME=5m 约 75 分钟。**改动 internal/mqtt、
# internal/authz、internal/shadow、以及 internal/broker 的 PROXY v2 解析之后
# 手动跑一次**；抓到的输入手工入库到对应包的 testdata/fuzz/，入库之后它就进了
# fuzz-short 的重放集。
#
# **它必须是 fuzz-short 的超集**（TST-254）。此前它反而少两个目标
# （FuzzClassify、FuzzGlobMatch、FuzzValidateName 只在短档里），而
# FuzzParseProxyV2TLVs 两档都
# 没有——也就是说那个解析器**从来没有被真正搜索过**，只有 `go test` 重放过它的
# 种子语料。"长档比短档搜得少"这种事没有任何现象，所以由门禁逐个目标比对。
#
# 它与 sim 刻意**不合成一条命令**（TST-242）：两者的触发条件不同——这条是改
# 解析那几个包之后跑，sim 是改 broker 之后跑——合起来就得起一个盖不住两样的
# 名字，而那个名字会把「什么时候该跑哪个」一起遮掉。
.PHONY: fuzz-long
fuzz-long:
	@$(GO) test $(PACKET_PKG) -run=XXX -fuzz=FuzzDecode -fuzztime=$(FUZZTIME)
	@$(GO) test $(PACKET_PKG) -run=XXX -fuzz=FuzzReadFixedHeader -fuzztime=$(FUZZTIME)
	@$(GO) test $(PACKET_PKG) -run=XXX -fuzz=FuzzValidateUTF8 -fuzztime=$(FUZZTIME)
	@$(GO) test $(TOPIC_PKG) -run=XXX -fuzz=FuzzTrieAgreesWithPairwise -fuzztime=$(FUZZTIME)
	@$(GO) test $(TOPIC_PKG) -run=XXX -fuzz=FuzzValidateFilter -fuzztime=$(FUZZTIME)
	@$(GO) test $(TOPIC_PKG) -run=XXX -fuzz=FuzzValidateName -fuzztime=$(FUZZTIME)
	@$(GO) test $(TOPIC_PKG) -run=XXX -fuzz=FuzzMatch -fuzztime=$(FUZZTIME)
	@$(GO) test $(TOPIC_PKG) -run=XXX -fuzz=FuzzClassify -fuzztime=$(FUZZTIME)
	@$(GO) test $(AUTHZ_PKG) -run=XXX -fuzz=FuzzParseDocument -fuzztime=$(FUZZTIME)
	@$(GO) test $(AUTHZ_PKG) -run=XXX -fuzz=FuzzGlobMatch -fuzztime=$(FUZZTIME)
	@$(GO) test $(AUTHZ_PKG) -run=XXX -fuzz=FuzzEvalNeverPanics -fuzztime=$(FUZZTIME)
	@$(GO) test $(SHADOW_PKG) -run=XXX -fuzz=FuzzMergeKeepsInvariants -fuzztime=$(FUZZTIME)
	@$(GO) test $(SHADOW_PKG) -run=XXX -fuzz=FuzzDecodeNeverPanics -fuzztime=$(FUZZTIME)
	@$(GO) test $(SHADOW_PKG) -run=XXX -fuzz=FuzzParseRequestNeverPanics -fuzztime=$(FUZZTIME)
	@$(GO) test $(BROKER_PKG) -run=XXX -fuzz=FuzzParseProxyV2TLVs -fuzztime=$(FUZZTIME)

# TST-003、TST-017、TST-030 至 TST-034：确定性模拟
#
# 门禁跑的是固定种子集（见 simulation_test.go 的 defaultSimSeeds），
# 已包含在 test / test-race 里。这个目标是深扫：200 个种子 × 5000 步，
# 失败时日志里会打印可直接重放的命令。
#
# 「随机」只对操作序列成立，而且只在一次运行**之内**：种子取自固定基数
# （`0x5EED0000 + i*7919`），所以每次跑的是同一批场景。重复跑它仍然买得到
# 东西，因为不确定的是协程调度——MQTT-136 那一次就是同一批种子在一台机器上
# 全绿、在另一台上 6 个红。
#
# 它同样不在 CI、不挂定时任务（TST-242）：失败取决于协程调度，不指向刚推的那个
# 提交，顶着构建状态的红会被当成抖动。**改动 broker 之后手动跑一次**。
#
# 与 fuzz-long 刻意不合成一条命令，理由见那个目标的注释。
.PHONY: sim
sim:
	@$(GO) test ./internal/broker/ -run TestSimulation -count=1 \
		-timeout 30m -sim.random=$(SIM_SEEDS) -sim.ops=$(SIM_OPS)

# 深扫的默认档就是注释里写的那一档（TST-255）。
#
# 这两个值此前是 50 × 3000，而紧挨着的注释写的是 200 × 5000，CLAUDE.md 第 10
# 条、第 24 条与几份评审记录也都把 `make sim` 当成深扫。于是「深扫跑过了」在
# 记录上成立而实际没有：50 × 3000 跑完只要 28 秒，200 × 5000 是 169 秒。
# 注释与默认值分叉这件事本身没有现象，所以由门禁把两者绑在一起比对。
SIM_SEEDS ?= 200
SIM_OPS   ?= 5000

# TST-060 至 TST-064：性能基线
.PHONY: bench
bench:
	@$(GO) test $(BENCH_PKGS) -run=XXX -bench=. -benchmem

# TST-060、TST-061、TST-163：端到端基准测试。
#
# 与上面的 bench 不是一回事：bench 量的是函数（编解码、匹配、策略求值），
# 这个起真进程、按真 MQTT 连接压，量的是「一台机器上端到端能跑多少」。
# 不进 gate：要起进程、要 openssl（集群的复制证书）、要 python3，一轮几分钟。
#
# 参数与结果位置见 tests/bench/README.md；入库的那份在 docs/baseline/throughput/。
.PHONY: bench-e2e
bench-e2e:
	@bash tests/bench/run.sh

# 生产验收聚合器的确定性假证据测试；不启动broker，也不需要网络。
.PHONY: bench-verify-test
bench-verify-test:
	@bash tests/bench/verify-million-density-test.sh
	@bash tests/bench/shadow-production-verify-test.sh
	@bash tests/bench/connect-production-verify-test.sh
	@bash tests/bench/shadow-failover-verify-test.sh
	@bash tests/bench/shadow-host-evidence-verify-test.sh
	@bash tests/bench/shadow-recovery-verify-test.sh

# TST-072：依赖漏洞扫描。固定扫描器版本，并检查实际构建产物，
# 防止 go run 自动切换工具链后只扫描到较新标准库而漏掉发布二进制。
.PHONY: vuln
vuln:
	@$(GO) run golang.org/x/vuln/cmd/govulncheck@v1.10.0 $(PKGS)
	@artifact=$$(mktemp); \
	trap 'rm -f "$$artifact"' EXIT INT TERM; \
	$(GO) build -o "$$artifact" ./cmd/openiotd && \
	$(GO) run golang.org/x/vuln/cmd/govulncheck@v1.10.0 -mode=binary "$$artifact"

# clean 删掉可以再生的产物。
#
# 它刻意**不碰**三样东西：
#
#   - internal/server/consoleassets/dist 是故意入库的（UI-039：没有 Node
#     时 Go 侧构建不能被阻塞），删了就得装 Node 才能再起服务；
#   - node_modules 重装要几分钟还要联网，而它不占仓库；
#   - .demo/ 归 demo-clean，而且里面那个进程可能正跑着。
#
# 名单写全是有意义的：此前这里只清覆盖率文件，于是根目录一个 10 MB 的
# 旧二进制和一份前端中间产物一直躺着，而两者都在 .gitignore 里——也就是
# 说谁都不认为它们该留下，只是没人删。
# ---------- 容器 ----------

IMAGE ?= open-iot-core:dev

# 本地构建镜像。发布用的多架构镜像由 tag 触发的 release workflow 推到
# ghcr.io，这里只是让本地能试，不必等 CI。
.PHONY: image
image:
	@docker build -f deploy/Dockerfile -t $(IMAGE) .
	@echo "image: $(IMAGE)"

.PHONY: clean
clean:
	@rm -f $(COVERFILE) $(COVERFILE).strict coverage.html
	@rm -f openiotd openiotctl mqttbench
	@find . -name '*.test' -not -path '*/node_modules/*' -delete
	@rm -rf $(CONSOLE_DIR)/dist
	@find . -name .DS_Store -not -path '*/node_modules/*' -delete
	@rm -rf deploy/k8s/pki
	@echo "clean: 已清理可再生产物（入库的控制台产物、node_modules 与 .demo 不动）"

# ---------- 控制台 ----------

CONSOLE_DIR  := web/console
CONSOLE_DIST := internal/server/consoleassets/dist

# 重建前端产物。
#
# 教程正文（docs/tutorial/{zh,en}/ 的 markdown，UI-078）由 vite 以 ?raw
# 打进同一份产物，所以**改了教程也要跑这个**——门禁会拿已提交的产物比对
# 页标题（TST-142），忘了就会红。
.PHONY: console
console:
	@command -v npm >/dev/null 2>&1 || { \
		echo "console: 需要 Node 与 npm。产物已随仓库提交，常规构建无需本步骤（PRD UI-039）"; \
		exit 1; }
	@cd $(CONSOLE_DIR) && npm ci --silent 2>/dev/null || (cd $(CONSOLE_DIR) && npm install --silent)
	@cd $(CONSOLE_DIR) && npm run build
	@rm -rf $(CONSOLE_DIST)
	@mkdir -p $(CONSOLE_DIST)
	@cp -r $(CONSOLE_DIR)/dist/. $(CONSOLE_DIST)/
	@echo "console: 产物已更新到 $(CONSOLE_DIST)"
	@printf "console: gzip 合计 "
	@cat $(CONSOLE_DIST)/assets/* $(CONSOLE_DIST)/index.html | gzip -c | wc -c | tr -d ' '

# UI-059、UI-060、TST-131：在真实浏览器里把控制台点一遍。
# 不进 gate：门禁只依赖 Go 工具链，而这套要 Node 与 Chromium
# （与 tests/device-sdk 同一条理由）。改过 web/console/src 之后跑它。
.PHONY: console-e2e
console-e2e:
	@bash tests/console-e2e/run.sh

# TST-144：教程里三份 SDK 示例对一个临时节点真的跑一遍。
# 不进 gate：要 JDK、Maven、Python 与网络（各语言的 SDK 要现拉），
# 而门禁只依赖 Go 工具链。缺哪个语言的工具链就跳过那一份并明说。
.PHONY: examples-test
examples-test:
	@bash tests/examples/run.sh

# CLU-064 至 CLU-074：三个真进程组成元数据集群的验收。
# 不进 gate：要 openssl 并且要起三个进程等选举。
.PHONY: cluster-test
cluster-test:
	@bash tests/cluster/run.sh

.PHONY: console-check
console-check:
	@command -v npm >/dev/null 2>&1 || { echo "console-check: 跳过（无 Node）"; exit 0; }
	@cd $(CONSOLE_DIR) && npm run typecheck
	@echo "console-check: 类型检查通过"

.PHONY: help
help:
	@echo "常用目标："
	@echo "  make sim           模拟深扫，约 3 分钟（改 broker 后手动跑；门禁跑固定种子集）"
	@echo "  make fuzz-long     长时 fuzz，约 5 分半（改 mqtt/authz/shadow 后手动跑）"
	@echo "  make demo          一键启动演示环境（建 CA、签证书、预置数据、起服务）"
	@echo "  make demo-clean    删除演示数据目录 .demo/"
	@echo "  make clean         清理可再生产物（覆盖率、二进制、前端中间产物）"
	@echo "  make image         本地构建容器镜像（部署清单见 deploy/）"
	@echo "  make console       重建前端（需要 Node；产物已提交，常规构建无需此步）"
	@echo "  make console-check 前端类型检查"
	@echo "  make console-e2e   在真实浏览器里点一遍控制台（需要 Node 与 Chromium）"
	@echo "  make examples-test 教程里的 SDK 示例真跑一遍（需要 Python/JDK 与网络）"
	@echo "  make cluster-test  三个真进程组成元数据集群的验收（需要 openssl 与 python3）"
	@echo "  make bench         微基准（编解码、主题匹配、策略求值）"
	@echo "  make bench-e2e     端到端基准：单节点与三节点集群各跑一组场景"
	@echo "  make gate          完整门禁（fmt/vet/契约/竞态/覆盖率/交叉编译/fuzz）"
	@echo ""
	@echo "演示环境可用环境变量覆盖端口与产物目录："
	@echo "  MQTT_PORT=18883 ADMIN_PORT=19090 make demo"
	@echo "  DEMO_DIR=.demo2 make demo        # 与已有的那份并存"

.PHONY: demo
demo:
	@./scripts/demo.sh

.PHONY: demo-clean
demo-clean:
	@# 空值守卫。DEMO_DIR 被设成空串时下面那条 rm -rf 会退化成一条
	@# 没有目标的命令，而再加一个斜杠就是 rm -rf /——宁可直接拒绝。
	@test -n "$(DEMO_DIR)" || { echo "demo-clean: DEMO_DIR 不能为空"; exit 1; }
	@# 先停进程再删目录。反过来会把数据目录从一个正在运行的节点脚下
	@# 删掉，而它继续占着端口——下一次 make demo 于是撞上"端口被占用"，
	@# 而用户刚跑过的恰恰是那条名字听起来就该清掉这些的命令。
	@if pgrep -f '$(DEMO_DIR)/openiotd' >/dev/null 2>&1; then \
		pkill -f '$(DEMO_DIR)/openiotd' && echo "demo-clean: 已停止运行中的 demo"; \
		sleep 1; \
	fi
	@rm -rf $(DEMO_DIR)
	@echo "demo-clean: 已删除 $(DEMO_DIR)/"
