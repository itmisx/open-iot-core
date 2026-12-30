# CLAUDE.md：工程约定与交接说明

本文件面向两类读者：向本仓库提交改动的贡献者，以及在本仓库中工作的
Claude Code。

它的存在理由是：本项目有若干约定由门禁强制、却无法从代码本身读出
——前端产物提交进仓库、需求 ID 不可重用、哪些验收刻意不在 `make gate`
之内。第 6 节逐条列出这些约定。未读而改动相应区域，通常不是「风格不
一致」，而是门禁失败或静默回归。

## 1. 项目概览

`open-iot-core` 是自托管的 AWS IoT Core 等价实现：单一二进制的 MQTT
broker，内置设备注册表、证书 PKI、IoT Policy 授权、Device Shadow 与管理
控制台。

当前阶段为 **v0.1 可用内核**：可接入真实设备、签发与吊销证书、观测运行
状态。

## 2. 文档体系

先读文档，再读代码。四类文档的权威性不同：

| 位置 | 内容 | 权威性 |
| --- | --- | --- |
| `docs/prd/` | **需求基线**。18 份需求文档外加一份 README 索引，每条需求有稳定 ID（`UI-030`、`PKI-049` 等） | 最高。与代码冲突时，代码是缺陷 |
| `docs/TODO.md` | **对账表**，记录实现进度，每项指回需求 ID | 只反映已验证的事实，不构成基线 |
| `docs/blueprint.html` | 架构推导与竞品分析的原始稿 | 与 `docs/prd/` 冲突时以后者为准 |
| `docs/tutorial/{zh,en}/` | **控制台内使用教程**的正文（UI-076 至 UI-082），改动后须执行 `make console` | 面向使用者，不构成基线 |
| `README.md` / `README.en.md` 与 `docs/{capabilities,troubleshooting,development,limitations}{,.en}.md` | **面向使用者的文档**。README 只留定位、上手、索引；兼容性矩阵与差异在 `capabilities`，排错在 `troubleshooting`，架构概览与门禁在 `development`。两种语言的结构必须一致 | 面向使用者，不构成基线 |

### 2.1 需求 ID 规则

ID 的域前缀对应需求文档编号：`ARCH`→02、`CLU`→03、`MQTT`→05、`NET`→06、
`AUTH`→07、`PKI`→08、`SHDW`→10、`REG`→12、`API`→14、`UI`→15、`OBS`→16、
`QTA`→17、`NFR`→18、`TST`→19、`RMAP`→20。全表见 `docs/prd/README.md`。

需求 ID 一经分配不得重用。废弃时保留原行，并将状态标记为 `废弃`。

### 2.2 文档同步义务

**行为变更必须同步更新两处文档**：

- `docs/prd/`：落地阶段才确定的决定记入「实现期补充」小节，并同样分配
  正式 ID。
- `docs/TODO.md`：`[x]` 要求「已实现、有测试覆盖、门禁通过」三者同时
  成立；任一可观察行为缺失只能记 `[~]`，并写明缺什么。

## 3. 代码布局

```
cmd/openiotd/        CLI：init / serve / cert issue|revoke / awskey create / config /
                     admin token（运行期的写操作都经管理面生效，见第 6 节第 26 条；
                     awskey 连离线路径都没有，access key 只在复制的控制面里）
internal/mqtt/       协议编解码、主题匹配（严格档，覆盖率门槛 95%）
internal/authz/      IoT Policy 求值与策略变量（严格档）
internal/shadow/     Device Shadow 语义（严格档）
internal/broker/     连接与会话生命周期
internal/router/     订阅树与投递
internal/events/     单一事件源，四个消费者（契约 11）；指标在采样闸门之前累加
internal/server/     HTTP 管理面、Admin API、证书签发、控制台挂载
internal/pki/        CA、签发、吊销
internal/registry/   Thing / 证书 / 策略的文件化注册表（只做首次启动前的预置，
                     运行期的权威是复制冷层，见第 6 节第 26、27 条）
internal/metrics/    自实现的 Prometheus 文本暴露格式（零依赖）
internal/cluster/    复制组（dragonboat 的装配与自定义传输）、会话分区组、mesh、成员、围栏、扇出
internal/config/     YAML 配置与等价 flags、环境变量
internal/node/       data dir、manifest、节点身份、就绪度
internal/meta/ store/ session/ quota/  元数据视图、持久化、会话、配额
internal/sigv4/ awsapi/  SigV4 验签与 AWS 兼容面（判据见第 6 节第 13 条）
internal/trace/ baseline/  OTLP 导出、内存基线装置
web/console/         React 18 + TypeScript + Vite 控制台（教程正文在 docs/tutorial/）
examples/sdk/        教程引用的 SDK 示例：golang 独立 module、python、java
tools/contractcheck/ 架构契约的机械检查（ARCH-052 至 ARCH-058）
```

### 3.1 依赖纪律

主 module 只有三个直接依赖：`bbolt`、`yaml/v3` 与 `dragonboat/v4`。**新增依赖
前先读 PRD `LANG-019`**：依赖要以相称的收益换取自身体积——控制台刻意不引入
react-router 与 react-query（代价各约 40 行与 80 行手写代码），而共识算法的
正确性配得上 raft 的体积。

共识库只许出现在 `internal/cluster` 内（contractcheck 强制），
`github.com/hashicorp/` 哪里都不许用（规则留着防它回来）。复制日志的落盘归库
自己管，本项目不实现 `LogStore`。

## 4. 构建与验证

### 4.1 合并门禁

`make gate` 必须全绿，它等于
`fmt-check vet contract test-race cover-check cross fuzz-short`。

覆盖率门槛（TST-010）：`internal/mqtt`、`internal/authz`、
`internal/shadow` 三个包不低于 95%，整体不低于 85%。

`internal/server` 与 `internal/cluster` 的用例由 `make test-server`、`make test-cluster`
跑：一条用例一个进程、多路并行（TST-383、TST-393，`TEST_JOBS` 可调），竞态与覆盖率在同一遍里取（TST-387）。单独跑这两档时
写成一条命令 `make test-race cover-check`，分成两条会把它跑两遍。新增多节点用例前
先看能否并入已有的那条（TST-388）。新用例写进同主题的已有测试文件，
不要为一条用例新建文件；单个文件过千行再按主题拆。跑门禁时别让机器休眠，
合盖也算（`caffeinate` 拦不住），醒来后红的用例要重跑才作数。并行时超时、
单独跑正常的用例，加进 `scripts/test-parallel.sh` 的独占清单，**不要放宽
它的期限**。macOS 上用例数据放在临时内存盘里（TST-386，`TEST_RAMDISK=0` 关掉），
因为那里的 fsync 刷整块盘、各进程互相排队；真实磁盘由 Linux CI 覆盖。

**门禁只依赖 Go 工具链**，这是一条刻意的约束。需要 Node、Python、JDK、
openssl 或网络的验收一律置于门禁之外，由改动者按下表手动触发。

### 4.2 命令

| 命令 | 用途 | 何时执行 |
| --- | --- | --- |
| `make test-quick` | 快档：只少 server 里起多节点集群的那几十条（TST-393）。改到成员变更、放置、围栏时另外点名跑对应用例 | 日常，改完就跑 |
| `make test` | 全部用例，不带竞态检测与覆盖率（含确定性模拟的固定种子集；server 与 cluster 同样并行，TST-391） | 按需 |
| `make gate` | 完整合并门禁 | 提交前，必须 |
| `make contract` | 架构契约机械检查 | 调整跨包结构后 |
| `make console` | 重建前端并复制到 `internal/server/consoleassets/dist`（需 Node） | 改动 `web/console/src/` 或 `docs/tutorial/` 后，必须 |
| `make console-check` | 前端类型检查（`tsc --noEmit`） | 同上 |
| `make console-e2e` | 真实 Chromium 中执行控制台的 37 项用例（需 Node 与 Chromium） | 同上，且在重建之后 |
| `make cluster-test` | 三个真实进程的集群验收（需 openssl、python3）。含杀 leader、成员变更、**持久会话与离线队列跨三个节点**（TST-160） | 改动复制组或会话存储后，必须 |
| `make sim` | 确定性模拟的深扫（200 个种子 × 5000 步，约 3 分钟） | 改动 broker 后手动跑，**不在 CI 也没有定时任务**（TST-242） |
| `make fuzz-long` | 长时 fuzz（每个目标 × `FUZZTIME`，默认 30s） | 改动 `internal/mqtt`、`internal/authz`、`internal/shadow` 后手动跑，同样不在 CI（TST-239） |
| `make examples-test` | 教程引用的三份 SDK 示例对临时节点实跑（需 Python、JDK、网络） | 改动 `examples/sdk/` 后 |
| `make bench` | 微基准：编解码、主题匹配、策略求值（TST-060 至 TST-064） | 性能相关改动 |
| `make bench-e2e` | 端到端基准：起真进程，单节点与三节点集群各一组场景（需 openssl、python3，约 8 分钟） | 性能相关改动，尤其是接入层、路由与复制层 |
| `make vuln` | 依赖漏洞扫描（TST-072） | 升级依赖后 |
| `make image` | 本地构建容器镜像 | 部署相关改动 |
| `make demo` / `make demo-clean` | 一键演示环境（建 CA、签证书、预置数据、起服务）/ 删除 `.demo/` | 手工验证 |

另有两项验收不在 Makefile 内，但同样是必须项：
`tests/device-sdk/run.sh`（真实 AWS IoT Device SDK，改动接入层后，见第 6
节第 9 条）与 `tests/aws-sdk/run.sh`（真实 `boto3` 与 `aws` CLI，改动
`internal/sigv4` 后，见第 6 节第 13 条）。

## 5. 部署

`deploy/` 下 `docker/`（单机 Compose）与 `k8s/`（三节点）共用
`deploy/Dockerfile`；镜像由打 tag 的 `release.yml` 推到
`ghcr.io/itmisx/open-iot-core`，本地构建用 `make image`。

**共通内容只写一处，不要向叶子目录复制**：`deploy/README.md` 放 CA、初始化与
通用操作，两个子目录的 README 只放各自特有的部分。

**k8s 清单只在 Docker Desktop 单节点上实跑过**，跨故障域那一半未验证，README
里写明了验证到哪一步。那一轮的教训仍然有效：**改动复制链的证书装置时不要签入
拨号所用的名字**——证书装置当时恰好都签了 `DNS:localhost`，于是全部测试通过而
k8s 起不来；只有 SAN 与拨号名字不一致时，验的才真是「按 CommonName 认身份」。

## 6. 实现约束与易错点

**编号在仓库内被按号引用（67 处，22 处在代码注释里），新增请追加而不要重排。**
每条只写「要做什么 + 写错会怎样 + 判据」。为什么这么定、实测数、反向验证记录
都在 `docs/prd/` 与 `docs/TODO.md` 里，按关键词或 ID 搜得到，这里不复述。

1. **改 `web/console/src/` 或 `docs/tutorial/` 之后跑 `make console`，再跑
   `make console-e2e`。** 产物提交进仓库，教程 markdown 也打进同一份产物；不重建
   就跑的是旧界面，而白屏类错误在 Go 侧看不见。门禁会从产物反查页标题。

2. **`i18n.ts` 的 `zh` 与 `en` 键集合必须完全一致**（门禁逐键比对）。漏一边就是
   英文界面上冒出一句中文。

3. **有几条门禁测试直接读 TSX 源码**（`console_test.go`、`console_shell_test.go`）：
   SSE 逐类型监听、空状态、导航与图标、运行时依赖只有两个、`api.ts` 的方法都有
   调用方。改前端时它们红，通常是真漏了东西。写这类测试时：**锚点找不到一律
   `Fatal`，不返回空串**——空串会让后面每条断言都「通过」。

4. **注释写「为什么」，不写「是什么」**，讲清为什么不是另一种写法、写错会怎样。
   注释与界面文案用中文。

5. **标准一旦立下就对全部同类生效。** 留一处不补就是双标，看见要指出。

6. **元数据写入只走 `meta.Store.Apply`**，冷层记录放进 `Command.Records` 跟同一条
   日志走，不要自己 `kv.Set`——跟随者会永久缺这条记录。`registry` 不保留内存映射：
   保留就是第二个真相。

7. **埋点只加在事件总线一处**，指标在采样闸门**之前**由 `Emit` 累加，不要从事件流
   推导——事件流会采样会丢。

8. **部分包内禁用 `time.Now`**（contractcheck 管），用注入的时钟。broker 测试用
   冻结时钟，涉及重连的用例要 `r.clk.advance(...)`，否则撞连接速率限制。

9. **改接入层之后跑 `tests/device-sdk/run.sh`**（真实 Device SDK）。「真实设备能否
   连上」是 Go 测试回答不了的那一类。

10. **改 broker 之后跑 `make sim`**（深扫；门禁只跑固定种子集）。新增不变量时先把
    实现改坏，确认它真会红。**带收敛窗口的不变量，窗口到期还不符就当真分叉查**
    ——在报错处再等几秒复查，收敛的是瞬态，不收敛的是缺陷。

11. **外部协程不得代连接做事**：缓冲与会话状态归连接自己的读协程，别的协程只能
    发信号，写入一律走 `sendForeign`。注意 `conn.deliver` 跑在**发布者**的协程上。
    判据是 `internal/broker/concurrency_test.go` 那三条 `-race` 用例，模拟盖不到。

12. **改复制组之后跑 `make cluster-test`，而且必须杀过 leader。** 三条跟着
    dragonboat 来的：复制地址跨重启必须稳定；每节点一个显式副本号，不要从节点 ID
    推导；加成员要带新节点的 `replicaId`。`internal/cluster` 内禁用 `time.Now`，
    超时由调用方传 Duration。

13. **「须由对端复现」的规则，自对自的用例没有证明力。** SigV4 曾两边用同一套错
    规则，全仓库绿而 `boto3` 一律 401。改 `internal/sigv4` 之后跑
    `tests/aws-sdk/run.sh`。

14. **教程里的代码从 `examples/sdk/` 按锚点注入**，不要写在 markdown 里（写进去就
    会腐坏，且没有机制发现）。`examples/sdk/golang` 是独立 module。

15. **数据目录里的密钥是明文的**（CA 私钥、access key 的 secret），保护只有目录
    0700 与文件 0600。这是定下来的，**不要当成漏实现补回来**；要加强走 `KeyStore`
    的 pkcs11/kms 后端或卷加密。有一条用例**正面断言** secret 在磁盘上找得到。

16. **保留消息的覆盖判据是逻辑时钟 `(Counter, Node)`**，不要换墙上时钟（节点间不
    可比）或 Raft 序号（它在消息热路径上）。**清除留墓碑**，否则已清除的 retained
    会被迟到的旧负载复活；收敛不变量盖不住这个，判据是那条 tombstone 用例。
    发布路径用 `Set`（会复制），恢复与应用远端更新用 `Apply`。

17. **会话与离线队列只经会话分区组的复制日志写**，读仍是本地读（连接路径不发
    RPC）。四条只在多节点加故障才显形：入队序号在 **apply 时**定，不由提案方分配
    （撞号是静默覆盖）；epoch 围栏也在 **apply 时**判，结果经状态机返回值交回；
    一个分片只许改自己拥有的键（跨分片删不会报错，会**复活**）；补发命令带「删到
    第 N 条」而不是「清空」。`session_shards` 一经初始化不得更改，它不是
    `cluster.shard_count`。

18. **启动路径上不要为「等别人」而退出。** 进程一退端口就关，对端从超时变成拒绝
    连接，每轮重启还把任期推高，最后既选不上又跟不上——而任期是落盘的。就绪由
    `/readyz` 的分项表达，不由拒绝监听表达。同类的一处：**自定义 raft 传输层必须
    逐帧设写超时**，否则 leader 会悄悄不再跟某个跟随者说话，而且日志里什么都没有。
    判据是 k8s 上删一个 Pod 后它以重启次数 0 回到 Ready。

19. **跨节点的性能只能用跨节点那几档证明**（`cluster3/pairs-qos0-cross` 与它后面的
    阶梯）。改 `peerpool.go` 或 `roundTrip` 时三件事：池容量是「缓存多少条空闲
    连接」不是并发上限（取小了退回每条消息一次 TLS 握手，那就是这条的由来）；gob
    编解码器跟着连接走，不跟着请求走；**写入转发不重试**（失败分不清「没到」与
    「到了、应用了、应答丢了」）。**唯一的例外是 `cluster.ErrRequestUnsent`**：它
    由提交前的 leader 复查与 dragonboat 明确 dropped 的提案产出，命令严格没有进过
    任何日志，所以重新寻址后可以安全重发——会话那条路一直这么做，影子写是后来才
    补上的（SHDW-076）。别把这个例外推广到超时或 `ErrNoQuorum`。回归判据是
    「50 次问答只许用 1 条连接」，它数的是服务端接了几条。建连与影子那两栏与连接
    池无关，别拿它们当判据。当前值与读数规矩见第 7 节，**数字不写在这里**——这里
    原先那两个数早就作废了。

20. **压测器的五个坑**：发布侧不设写超时，服务端打满时会永久卡住；堆内存前后各采
    一点算差值会得负数，要取多次采样最小值；扁平主题的精确订阅跨节点根本不投，
    跨节点用例必须用设备域主题或通配符；测量顺序会改结果，两组之间要 `COOLDOWN`；
    基础那一级不是上限，要上限就得有速率阶梯。

21. **改 CONNECT 路径先分清会话是哪一类**：过期间隔 0 的只活在运行时与本地路由
    表，**不产生任何复制写入**；大于 0 的每次建连提一条日志。两者速率差一个量级，
    混着说没有意义。四条集群才显形：删除要带那条记录自己的 epoch（围栏用相等而非
    小于）；持久会话落盘失败不得回成功的 CONNACK，拒绝前要把本连接降级为非持久、
    并且**仍然驱逐**被抢占的旧连接；epoch 跨节点不可比，所以 CONNECT 对「陈旧」
    只计数不拒绝；埋点仍只加在事件总线一处。

22. **建连与影子这种低速栏目看分段指标，不要看那个总数**：四段 stage 耗时加提案
    耗时与 `session_proposals_total{leader=...}`，才分得清时间在本地还是在共识。
    测它时一次测量用一个全新集群，并且**各节点用各自的管理面令牌**抓指标
    （`curl -sf` 对 401 是静默的，少掉的恰好是最关键的那部分）。

23. **持久建连的杠杆是「一条 Raft 日志装多少条命令」**：天花板是 fsync 次数，所以
    加宽几乎免费、加条数不免费，而「让更多提案同时在途」试过更慢，**不要再试**。
    归因看「命令/物理日志」，不看 conn/s。两条约束：每个请求那一段不超过 64 位，
    **位图回少了位必须报错**（当成「都没被拦」就是静默覆盖）；在途批次数 × 分片数
    不得超过对端连接池缓存的连接数，超了就退回第 19 条那个形状。判定结果要**同时**
    填 `Result` 与 `ResultBits`——只填位图时，最常见那条路径会静默变成「没被拦」而
    用例全绿（用例走逐条 apply，生产走整批）。

24. **CONNACK 入队之前那条连接不算在线。** `register` 比 CONNACK 早一整段，而持久
    会话的订阅离线期间留在路由表里，于是这期间匹配的发布会排在 CONNACK 前面写出，
    真实客户端按协议错误断连。所以 `deliverTo` 对未 `acked` 的连接按离线处置；
    **不要改成「先回 CONNACK 再 register」**（Session Present 要等接管判定）。
    这条是深扫在 CI 上抓到的、本机同一批种子全绿——**本机全绿不构成「没有这类
    缺陷」**。

25. **配置面不许有没接线的旋钮**：配了必须生效，否则必须拒绝启动。危害不是少一个
    功能，而是运维以为某件事在发生。退场的键**保留字段并给出说得清的错误**，段上
    加 `omitempty`。新增配置键时先确认它有读取方；随仓库发布的 `examples/openiotd.yaml`
    必须能通过校验。

26. **运行期的 CLI 写操作一律经管理面**，文件化注册表只管首次启动前的预置。三条：
    只有「拨不通」才回落离线，HTTP 层失败一律报错；`cert revoke` 不回落（离线标记
    只在节点从未启动过时有意义），`cert issue` 回落；两条路径的行为要对齐到细节
    （经管理面签发前「设备不存在就补一条」）。令牌走 `server.ResolveAdminToken`，
    地址取 `listeners.admin.addr` 把通配换回环。

27. **控制台用户的权威是复制冷层**，`users.json` 只是预置。预置导入**只发生一次，
    判据是冷层里的标记**而不是「这个名字还不存在」——按名字判，删掉的预置用户
    重启就回来了；标记与那批记录要在同一条命令里提交。引导令牌仍是节点本地的：
    复制层起不来时还得有一条进得去的门。

28. **fuzz 与 sim 的接线由门禁逐项比对**：每个 `Fuzz` 目标都要被 `fuzz-short` 与
    `fuzz-long` 各跑一次（没有命令跑的目标是死的，但它看起来是活的）；`make sim`
    的默认档必须就是注释里说的那一档。

29. **`audit.log` 会轮转（32 MiB × 8 代），所以它不是归档**，要留存得有人采集出去。
    它与 raft WAL 同卷，不轮转的终局是复制层写不下去、节点下线。少了行要看
    `events_dropped_total{kind="audit"}`。**逐行 fsync 保留**：攒批会让最后几行恰好
    在最该相信它的时候不在盘上。

30. **跨越复制命令变更的升级是协调升级，不是滚动升级。** 清单里的镜像不得是
    `latest` 加 `IfNotPresent`——那个组合让三个 Pod 跑着不同时刻拉的镜像，而
    kubectl 里三行镜像名一模一样。

31. **事件消费者的订阅要在启动它的协程之前建立。** 订阅写在 `watchXxx` 里面时，
    端口已经在听而订阅还没建立，那段窗口里的事件被静默丢掉。修法是关掉窗口，不是
    把缓冲改小再赌一次；判据只能是源码——时序用例在开发机上几乎总是赶上。

32. **presence（上下线事件）是事件总线的第四个消费者**，它曾经只存在于注释里：
    订阅不报错也收不到。四条：`disconnected` 只对真的上线过的连接发（否则会发出
    一条没有对应 `connected` 的下线）；「自己走的」与「掉线」原因码相同，靠标记位
    区分，而**置位必须在 `close` 之后**；**跨节点只对通配符订阅成立**，判据是集群
    验收里「订阅在 b、设备连 a」那一段；丢失看 `presence_*` 指标，不看
    `events_dropped_total`。另两条：**节点关闭时不补发 `disconnected`**，所以「谁
    在线」不能只靠两条事件配对；**对齐外部契约时判据是对方的文档，不是记忆**——
    按记忆写的 `versionNumber` 就错了（AWS 的语义是同一次连接上下线同号）。
    第五条：**`$aws/events` 下的主题只许平台发，来源约束优先于策略**，`iot:*`/
    `Resource:*` 也不放行（`platformTopic`，五条入口：PUBLISH、遗嘱、QoS 2 重发、
    `PublishData`、`PublishConsole`；刻意不拦 `PublishInternal`、`DeliverRemote`
    与订阅/接收）。收口到整个命名空间而不是 `presence` 前缀：那两族还没实现的事件
    （`subscriptions`、`connect_failed`）落地时只加消费者就会可伪造，**而现有用例
    照样全绿**。另三条：拒绝不出自策略，所以 `StatementIndex` 为 -1，日志与控制台
    都按它跳过语句号（照样打 `-1` 等于让运维去策略里找一个不存在的东西，而策略
    调试器对同一个请求会答 Allow）；计数在 broker 的单一出口按入口分栏
    （`platform_topic_denied_total{via=...}`），逐次留痕在 `internal/server`——broker
    没有 logger，而「谁在试」只有宿主那层知道；**都不走审计**，审计里的动作应当是
    已经生效的。

33. **签发 CA 是一张自签证书、始终加载，「半套 PKI」一律报错。** 自带 CA 的输入
    **只读**，输出另走一套路径（共用会在第一次 init 就覆盖掉运维交进来的 CA，
    不可逆）；`init` 对已有 PKI 只有「原样跳过」与「报错」两种结果，所以编排里拷
    PKI 必须原子，而且没有「重签内置服务端证书」这条路；`Server.ca` 恒不为 nil
    （加载不出就拒绝启动），签发入口因此不再判「CA 在不在」——要加回「可选的
    PKI」就得把那几处判断一起加回去，否则是 nil 解引用而全仓库没有 `recover`。

34. **CI workflow 里的每个名字都是一处耦合，而它只在打 tag 时才被检验。** 冒烟那条
    `grep -q "PKI 已初始化"` 的来源是 `cmd/openiotd/init.go` 的一行日志；上一轮改了
    措辞、grep 没跟上，于是 gate 与 ci 全绿而 release 红在最后一步，且那一步在推
    镜像**之后**。现在 `make gate` 比对四样：grep 的字面量在非测试的 Go/shell 源码
    里找得到、挂载的宿主路径存在、`file:` 的 Dockerfile 存在、`make <目标>` 与
    `./cmd/...` 都真有。**镜像起不起来仍然只有冒烟能答**，要提前验用
    `workflow_dispatch` 或 `make image`。

35. **缩容不只是迁数据副本，还要移交离线订阅与收完在途转发**（CLU-312 至
    CLU-316）。路由表是节点内存里的，不随会话复制。四处顺序写反都是静默丢消息：
    先装路由并等兴趣通告送达**全部**对端，再改会话归属；归属交完先撤兴趣，等对端
    报告发给自己的积压清空，再停；许可最后撤（先撤会连 DISCONNECT 与遗嘱一起
    拦掉）；计划退役的节点离开成员表之后才拒收它的帧。mesh 载荷里「空」与「没带」
    必须用显式标记区分，gob 不传零长度切片。判据是
    `TestNodeDrainHandsOffOfflineSubscriptions`，写同类用例时**设备必须就在被移除
    的那个节点上，发布必须贯穿全程**。

## 7. 跨层约定与基线

实现进度在 `docs/TODO.md`，需求在 `docs/prd/`，性能数在
`docs/baseline/throughput.md`。这一节只留几件跨包的、代码里不容易看出来的事。

**`SessionStore.Save` 的 `st.Queued`**：`nil` = 这次不碰队列，空切片 = 队列应当
是空的。少了这个区别，任何一个只想改订阅的 Save 都会把离线队列静默清掉，而
「Load 改字段再 Save」在 broker 里到处都是。`State.Clone()` 给出的是**非 nil 的
空切片**，所以克隆不能直接交给 Save；两个调用方（断开那次与 CONNECT 那次）都要
传 nil 并用 `*st` 的副本。内存与持久两种存储都要认这条约定。

**三类主体互不相通，不得混谈**：

| 主体 | 凭据 | 作用域 | 授权 |
| --- | --- | --- | --- |
| 控制台用户 | 管理面令牌 | `/api/admin/v1/*` 与控制台 | 角色 reader / operator / admin |
| 兼容面客户端 | access key（SigV4） | `/api/aws` | 角色约束可调用的 action |
| 设备 | 证书，或 WebSocket 上的 SigV4 | MQTT 数据面 | IoT Policy，不涉及角色 |

两套凭据独立签发、独立停用，任何一侧的角色都不向另一侧授权。登录只有管理面令牌
一种（OIDC 与会话 cookie 已整条移除，照 PRD 旧文实现会把它们接回来）。兼容面的
角色级别写在**每条路由的挂载处**，不能按 HTTP 方法推断（有 POST 的读操作，也有
GET 的发凭证操作）；权限不足是 403，验签失败是 401。控制台用户与 access key 都在
复制冷层里，设备的 WebSocket 密钥文件还没迁移（它在连接路径上，而那条路径不允许
磁盘 IO）。

**各层的复制方式刻意不一样，改之前先分清在哪一层**：

| 数据 | 走哪条路 | 生效窗口 |
| --- | --- | --- |
| 元数据（设备、证书、策略、计数器） | 元数据组的复制日志，冷层记录与热视图同一条日志 | 一次复制往返 |
| 会话与离线队列 | 按 `clientId` 哈希分到独立 raft 日志；副本因子=节点数，所以读是本地读 | 一次复制往返 |
| 影子 | 元数据日志，或 `shadow_shards` 的分片日志 | 一次复制往返 |
| 保留消息 | mesh 广播，不进共识（在消息热路径上，不需要线性一致） | 一次广播 |
| 消息、兴趣表、共享组成员数 | mesh 的全量快照周期通告 | 一个通告周期 |

**跨节点生效窗口是一次复制往返，不是零**（旧文档里有几处写的是「立刻」）。由此
而来的三条：共享订阅组的**接收侧只在本地成员中选**（再跨一次会无限弹跳）；设备域
主题解析远端节点时**归属查不到要回落到兴趣表**，否则设备离线期间发给它的 QoS 1
在别的节点上直接消失；Admin 扇出里单节点失败标记为 `partial`，不是整体失败。

两个容易被名字误导的：**`cluster.SingleReplica` 只是个 revision 分配器**（一把锁
加一个计数器，没有日志也没有落盘，单机的持久性来自冷层自己的 sync）；**配置里的
`peers` 与 `voters` 只是「初始」成员**，变更之后以 raft 日志为准，不要照着配置去
「修正」。

**控制台三条不写在代码注释里也看不出来的**：使用教程全站只有一个入口（标题栏的
全局动作组）；影子面板只有 `views/shadow.tsx` 的 `ShadowPanel` 一份；同一个动词
全站用同一个图标（走 `Button` 的 `icon`）。兼容面响应形状由 `TestAWSCompatGolden`
钉住。审计里 `cert issue` / `cert revoke` 的记录方按路径不同：经管理面那条由服务端
记，只有离线那条由 CLI 追加——两边都记会在同一个动作上留下两行，而其中一行的
发起者是错的。

**基线**：内存基线在 `docs/baseline/memory.json`（实测高于记录值 10% 即失败）；
吞吐与延迟不作为门禁，由 `make bench-e2e` 产出到 `docs/baseline/throughput.md`，
性能相关改动之后重跑它，并更新两份 README 的「性能」一节里那两个头条数字。**其余数字只记在那里。**
读与登记那组数的六条：结果页要写出三个前提（明文端点、授权仍逐条求值、相关配额
已解除）；登的必须是阶梯量出的**零丢弃上限**，而上限只能在 `errors=0` 的级里取
（队列满时 broker 按设计断开慢订阅者，所以错误非零那级量到的是断开速度），丢弃与
错误两列并排给出；消息面各栏的订阅者是 clean session，持久订阅者单独登一行（差一
个数量级）；两组数不得串着跑；两轮对不上时第一个看 `env.json` 的 `loadAvg1m`，
不是代码；QoS 1 那一行出现丢弃先复测再登记。

## 8. 明确的边界

**严格的零窗口 epoch 栅栏不做。** 零窗口要求 CONNECT 等一次共识，而连接路径
禁止等网络；会话写入进了分片日志也没有改变这一点（读仍是本地读）。围栏保证的是
「旧的不覆盖新的」，不是「新的立刻看得见旧的」。

**一个节点挂着期间，发给它上面那些离线设备的消息不再入队。** 队列本身跨节点
复制、不丢，但入队要求本地路由表里有那个订阅，而订阅只留在设备上次接入的那个
节点上；那个节点恢复、或设备换节点重连之后恢复正常。要消掉它就得把订阅也复制进
会话日志，而那会把订阅变更的写入频率抬到与消息同级——不值得。计划内的缩容不在
此列：退役会先把离线订阅移交给幸存节点（第 6 节第 35 条）。

其余边界见 `docs/TODO.md` 第 6 节「现在的边界」。
