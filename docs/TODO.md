# 实现进度与待办

本文件是 `prd/` 到代码的**对账表**。它记录「做到哪了」，不定义
「要做什么」——**不是需求基线的一部分**。每一项都指回具体需求 ID;
状态只反映**已验证的事实**,不反映意图。

与需求基线冲突时，以 `prd/` 为准，并修正本文件。放在基线之外是
刻意的：进度会每天变，需求不该。

## 状态约定

| 记法 | 含义 |
| --- | --- |
| `[x]` | 已实现**且**有测试覆盖，门禁绿灯 |
| `[~]` | 部分实现。必须在条目里写明差什么，不得笼统标为完成 |
| `[ ]` | 未开始 |

`[~]` 不是 `[x]` 的近似。一项只要还差任何可观察的行为，就是 `[~]`——
把它记成 `[x]` 会让这张表失去唯一的用途。

## 核对方式

状态不靠记忆填写。每次更新须对着代码确认，确认手段记在条目的「依据」里:
存在性(文件/符号)、行为(测试名)、或端到端验证(实际请求与输出)。

最近一次全量核对:2026-10-27。核对脚本思路见本文件末。
最近一次真实设备验证:2026-10-27(AWS IoT Device SDK for Python)。
最近一次 `make gate` 全绿:2026-12-11（整体覆盖率 87.2%）。**那一轮它先红了五次**:
三处是用例自己的前提或判据不对（全组能力前置等待、放置目标 CAS 冲突重试、
恢复期 CONNACK 判据与重连退避），一处是负载相关瞬态，**一处是产品缺陷**
——SHDW-076：影子写不对「可证明未发送」重新寻址，于是每次分片 leader
均衡都会吃掉一条设备写，而 race 档与单独重跑都是绿的。

再往前一次全绿是 2026-10-29，**当天它先红了三次**:
`internal/broker/will.go` 没 gofmt、订阅树的基线比较违反 ARCH-052
(见第 4 节 TST-130)、整体覆盖率 84.7% 低于门槛。
前两条是机械问题，第三条说明「全部 `[x]`」与「门禁绿灯」在这张表里
已经脱钩了一段时间——`[x]` 的定义里就写着门禁绿灯。

三进程集群验收(`tests/cluster`)最近一次实跑:2026-12-11，31 项全过
(含杀 leader、成员变更、跨节点持久会话与离线队列、多数派丢失)。

其余非门禁套件的最近一次实跑(都在 2026-10-29):
设备 SDK 18/18(`tests/device-sdk`)、控制面 SDK 对照(`tests/aws-sdk`)、
浏览器 37/37(`tests/console-e2e`)、教程示例(`tests/examples`，Java 那份待实跑)。

---

## 1. v0.1 可用内核

目标(RMAP-005、RMAP-006):**能跑真实设备、能签证书、能吊销、能看状态**。

### 1.1 入口与节点

- [x] `openiotd` 可执行入口,YAML 配置加等价 flags — `internal/config`(覆盖率 95.7%)
- [x] data dir 与 manifest,原子写加 fsync — `internal/node/manifest.go`
- [x] 节点身份,bootstrap 冲突检测(CLU-031) — `internal/node/identity.go`
- [x] `/healthz` 与 `/readyz`,分组件就绪度 — `internal/node/readiness.go`
- [x] 优雅关闭，关闭顺序有测试钉住 — `TestShutdownIsPrompt`
- [x] 后台协程由 shutdown 自身叫停，不依赖外部 ctx(NFR-065b) — `Server.bgCtx`

### 1.2 协议与传输

- [x] MQTT 3.1.1 与 5.0 — `internal/mqtt`(覆盖率 98.0%)
- [x] 主题校验、匹配、无指针订阅树 — `internal/mqtt/topic`
- [x] 8883 mTLS — `internal/broker/listener.go`,`mtls_test.go` 走真实 TLS
- [x] 443 ALPN `x-amzn-mqtt-ca`
- [x] QoS 0/1/2
- [x] 保留消息，版本计数器跨重启不回退(MQTT-109) — `Router.SeedVersion`
- [x] 共享订阅 `$share/`
- [x] **遗嘱(MQTT-060、MQTT-063、MQTT-064)** — 原先只在 MQTT 5 的
      DISCONNECT reason 0x04 时发出，连接异常断开与保活超时都不发,
      而那正是遗嘱存在的理由。已在 `conn.close` 统一补发
      (`flushWill`),判据是「遗嘱是否已了结」而不是原因码——对端掐断
      走的 `closeGraceful` 与正常断开拿到的原因码相同。门禁
      `TestWillPublishedOnAbruptDisconnect`(已验证去掉修复即失败);
      真机三条路径实测：掐断、保活超时、0x04 都发，正常 DISCONNECT 不发
- [x] **Will Delay Interval(MQTT-061、MQTT-065…067)** — 原先
      `Will.DelaySeconds` 解析后无人读取。现在延迟取
      `min(延迟间隔, 会话过期间隔)`,这个取小值让「会话先结束」那一半
      不需要过期轮询器；窗口内重连即取消(`cancelWill`,挂在抢占所有权
      之后);0x04 同样走延迟。定时器经 `Options.AfterFunc` 注入,
      测试用假时钟驱动——冻结时钟下真实定时器只能靠 sleep 验,
      而「延迟 3600 秒」根本没法验。门禁三条
      (`TestWillDelay*`,均已验证去掉对应实现即失败),真机两条
- [x] **会话在线期间以运行时为权威(MQTT-105…107)** — 接管接过被抢占
      连接内存里的订阅集而不回存储读；离线队列不重放；不续上会话时清掉
      路由表里的残留订阅。详见第 4 节
- [~] **持久会话的确认前检查点与原子领取(MQTT-151…157,2026-11-29)** —
      订阅在 SUBACK 之前落盘、出站 QoS 1/2 在报文发出之前落盘、确认与
      QoS 2 阶段迁移在回应之前落盘；在线积压写进独立的
      `State.PendingQueued`,与可被发布者协程并发追加的离线 `Queued`
      分开(取代 MQTT-135 那条「Save 传 nil」的调用方约定——约定写对了
      实现没照着做,现在由类型保证);重连时的队列领取是一个事务
      (`ClaimQueued`,集群下是 `sessionOpClaim` 一条命令),删完、投递前
      崩溃不再丢;入站 QoS 2 登记标识的同时登记负载,恢复后重发的
      PUBLISH 沿着同一条路径把投递做完(取代 MQTT-138 的只存标识);
      单会话待发总量的条数与字节上限在存储的同一个事务里按权威总量判。
      确认边界**只覆盖本连接自己的会话状态**：订阅者侧投不出去
      (它的队列满、已迁走、正在重连、共享组全离线)不回传给发布者,
      理由见 MQTT-156。
      <br>**记 `[~]` 而不是 `[x]`**：Go 侧判据齐全(`make gate` 全绿,
      新增用例见 `docs/mqtt-reliability.md` 的「回归证据」),但门禁之外
      那几项是在代码评审**之前**跑的,而评审动了会话存储、复制命令的
      判定位图语义与整条投递路径。要重跑的清单见
      `docs/mqtt-reliability.md` 的「评审改动之后要重跑的验收」:
      `make cluster-test` 的 TST-160(§6.17,评审前通过)、`make sim`
      的深扫档(§6.10,评审前只跑了 `make test` 的默认档)、
      `make bench-e2e` 并更新基线与两份 README(§7)、以及
      `tests/device-sdk/run.sh`(§6.9)
- [x] **跨节点 QoS≥1 仍是按对端异步合批(MQTT-158、MQTT-159 均废弃)** —
      2026-11-29 实现过「同步等对端确认」与「共享组全离线回背压」,
      当天撤回。前者撤掉了 CLU-139 那一步的吞吐、让慢节点阻塞健康节点、
      硬编码的 64 个并发槽位还会把发布设备断开；后者与 MQTT-156 是同一
      条错误。回归判据是
      `cluster.TestForwardDoesNotWaitForRemoteAcceptance`(卡住 send
      仍要求 Forward 立刻返回)与
      `broker.TestRemoteSharedMissingMemberDoesNotPoisonBatch`
- [x] MQTT 5 server redirect(`UseAnotherServer` 加 `ServerReference`)
      — WebSocket 连接时长到期且配置了 `redirect_to` 时发送 `0x9C` 并带上 Server Reference（NET-102，`TestWebSocketLifetimeRedirects`）。没有目标时只关连接。集群再均衡时的重定向仍随阶段 B

### 1.3 安全与鉴权

- [x] X.509 认证 — `internal/broker/auth.go`
- [x] IoT Policy 求值含全部策略变量 — `internal/authz`(覆盖率 97.8%)
- [x] 显式 Deny 优先，扫完全部语句才能放行(AUTH-021)
- [x] 变量求值失败即拒绝，不退化为空串匹配(AUTH-036)
- [x] 不支持的策略字段显式拒绝，不静默忽略
- [x] 多种拒绝原因对外同码，防探测(AUTH-067)
- [x] 起步策略含设备私有业务分支，并有测试断言放行范围(AUTH-068…071、AUTH-064、AUTH-065)
- [x] **遗嘱主题过发布授权(MQTT-068、MQTT-069)** — 遗嘱主题此前从不判
      授权，设备可以把遗嘱设到别的设备的命令主题上让服务端代发。旧行为下
      这个缺口够不着(遗嘱只在客户端主动要求时才发),补上「掉线也发」
      之后才真正打开，两件事一起做的。越权遗嘱丢弃而不拒连(与 AWS 一致),
      但产出带完整轨迹的拒绝事件，不静默。判定在连接终止时做——延迟发布
      时主体已经不在。门禁 `TestWillTopicRequiresPublishPermission`,
      真机一条(含「自己名下的仍正常发出」的反向确认)

### 1.4 PKI

- [x] 内嵌 CA 签发与 CSR 签发 — `internal/pki`
- [x] 证书状态机 — `Registry.SetCertificateStatus`
- [x] 吊销即时断连，节点不重启(PKI-030) — `TST-110`
- [x] 根 CA 私钥不落盘；设备私钥只在签发响应里出现一次(PKI-010)
- [x] ~~文件密钥库强制口令，无明文存储选项~~ — **已撤销**（AUTH-092）：
      口令整条去掉，私钥以 PEM 落盘，保护只有 0600
- [x] **私钥 PEM 编码改为设备 SDK 吃得下的格式(PKI-055…057)** —
      原先一律 PKCS#8,AWS IoT Device SDK(awscrt)在 Apple 平台上
      读不了 EC 私钥，报 `AWS_IO_FILE_VALIDATION_FAILURE`,错误信息
      完全指不到密钥编码。现在 ECDSA 发 SEC1、RSA 发 PKCS#1、
      Ed25519 仍 PKCS#8;读取侧三种都收，旧私钥不失效
      (`TestParsePrivateKeyPEMStillAcceptsPKCS8`)。门禁断言 PEM 块
      类型本身(`TestPrivateKeyPEMFormatIsSDKReadable`)——只断言
      「能解析回来」钉不住，那正是原来漏掉它的原因

### 1.5 平台功能

- [x] Device Shadow 经典与命名 — `internal/shadow`(覆盖率 97.0%)
- [x] 逐叶子 metadata 时间戳，六条合并规则
- [x] 版本号单调,409 冲突
- [x] `ApplyCommand` 与 MQTT 路径共用同一份语义
- [x] 经 REST 改 desired 同样触发 delta 与 documents(SHDW-045)

### 1.6 注册表

- [x] Thing CRUD — `internal/registry`(覆盖率 93.8%)。
      2026-10-29 之前是 60.5%:ca.go、search.go、alias.go、principal.go
      这批代码进来时没带包内测试，而 92.9% 那个数字是它们进来之前的。
      补齐的是四块：角色别名、自有 CA 的生命周期、策略版本与设备版本
      （API-102、API-106）、策略附加与 `ListPolicyTargets`（API-107）。
      检索（search.go）与 principal.go 此前包内 0%,现在分别是 99.3% 与 100%
- [x] 证书与设备绑定(签发时),`CertificatesOfThing` 反查
- [x] 单写路径，热视图先于冷层
- [x] 属性槽位投影 — `projectAttrs`、`SyncAttrSlots`
- [x] **principal 关联操作**(REG-060 至 REG-065) —
      `PUT/DELETE /things/{name}/principals/{fp}`、
      `GET /things/{name}/principals`、`GET /certificates/{fp}/things`
- [x] **改绑或解绑须断开活连接**(PKI-109) — 这是本项之前不存在的
      安全语义，已实测复现过缺口：改绑后旧连接仍以旧设备的身份订阅成功。
      `Change` 增加 `PrevThing`,`RequiresDisconnect` 覆盖该转换
- [x] 幂等绑定不得断连 — 否则重复执行的配置脚本会周期性踢掉全网设备
- [x] 断连判定的真值表测试(13 个分支) — `TestRequiresDisconnectTruthTable`

### 1.7 持久化

- [x] 冷层键值存储 — `internal/store`
- [x] 会话落盘与重启恢复 — `internal/store/session.go`
- [x] 保留消息落盘与重启恢复 — `internal/store/retained.go`
- [x] 影子落盘，写入 `sync=true`
- [x] 重启后影子一致且版本继续递增 — `internal/server/server_test.go:1396`
- [x] **修正存储选型的记述** — `01-language-runtime.md` 的 LANG-021 修订
      本来就记着这件事；补齐的是其他章节(roadmap 2.1 节、ARCH-065、
      12-registry、03-cluster)与两处代码注释。`RMAP-023` 与 `LANG-014`
      的「锁定 Pebble」**不改** —— 它们说的是 dragonboat 的 Raft 日志
      后端，与冷层选型无关，只补了一句把两者分清
- [x] **ARCH-065 的隔离规则曾对实际在用的引擎不生效** — 规则只拦
      `github.com/cockroachdb/`(Pebble),不拦 `go.etcd.io/bbolt`。
      已实测复现：在 `internal/registry` 直接 import bbolt,门禁照常通过。
      两条分开写(理由不同，合并后违反报告说不清违反了哪条)
- [x] 新增「import 规则表过期检测」—
      `TestEveryDirectDependencyIsAccountedFor` 要求每个直接依赖要么被
      隔离、要么在豁免名单里写明理由;
      `TestImportRuleDenyPrefixesAreEffective` 要求每条 deny 前缀真的
      能拦住东西(防拼错导致静默失效)。两者都已验证能抓到原 bug

### 1.8 Admin API

- [x] 24 个端点:node、policies、things、certificates、connections、shadow、
      authz/simulate、events、overview — `internal/server/adminapi.go`
- [x] 一律要求 Bearer 令牌；无令牌则整个前缀不挂载(404 而非 401)
- [x] 常量时间比较，最短 32 字符
- [x] 非回环绑定须 `acknowledge_public_exposure`
- [x] **证书签发端点**(PKI-104 至 PKI-108、PKI-045 至 PKI-046) — 两条路径分成两个端点:
      `POST /certificates/issue`(服务端生成密钥，私钥一次性返回)与
      `POST /certificates/sign-csr`(设备自持私钥，推荐路径)
- [x] 签发即时生效，不需重启 — `TestIssueCertificateUsableImmediately`
- [x] CSR 路径永不返回私钥 — `TestSignCSRNeverReturnsPrivateKey`
- [x] 非回环绑定时拒绝经明文 HTTP 导出私钥，并指向 CSR 路径 —
      `TestIssueRefusesPlaintextKeyExportOffLoopback`
- [x] 审计记指纹，日志不含私钥 — `TestIssueDoesNotLogPrivateKey`

### 1.9 控制台

- [x] Node 模块构建,React 加 Vite,`go:embed` 嵌入 — `web/console`
- [x] 总览、设备、设备详情、证书、实时连接、策略、调试器、事件流
- [x] 证书签发入口(UI-050、UI-052、UI-053、UI-083、UI-084) — 证书页与
      设备详情页都可进入;私钥面板提供复制与下载，关闭按钮在未取走前
      明说"私钥将丢失"
- [x] 控制台只保留服务端生成密钥对这一条路径(UI-083，**废弃 UI-051**)
      — CSR 签发不进控制台:浏览器里没法生成并保管设备私钥，表单只能
      承担"把 CSR 贴进来"这后一半。端点 `POST /certificates/sign-csr`
      不变(PKI-011、PKI-105)，仍可经 API 与命令行使用;`api.ts` 的
      `signCSR` 一并移除(留着会被 TST-136 判为无人调用)。表单说明文案
      预先写出非回环部署下的两条出路(UI-084、PKI-045)
- [x] 可写(超出 PRD 的「单页只读」)
- [x] 令牌存 `sessionStorage`(UI-041)
- [x] 中英双语
- [x] SSE 逐类型 `addEventListener`,并有门禁测试钉住(OBS-120、OBS-121)
- [x] 事件流回填最近 200 条，带 `backlog` 标记与 `sync` 分界(OBS-110…115)
- [x] 事件流空状态说清「通道是通的/确实没数据/怎么造一条」(UI-030…033)
- [x] **其余五个页面的空状态**(设备、证书、连接、策略、概览)按 UI-030
      补齐 — 共用 `Empty` / `EmptyFiltered` 组件(`web/console/src/ui.tsx`);
      带筛选的三页区分「真的没有数据」与「被筛选滤空」(UI-032);
      「怎么造出一条来」按依赖顺序给(策略→证书→连接);通用文案键
      `common.empty` 已删除，门禁 `TestConsoleEmptyStatesAreActionable`
      禁止它回来
- [x] 虚拟滚动(UI-004、UI-059) — 设备、证书、连接三张表用 `useWindow` 只渲染视口内的行。没有新的前端依赖。服务端仍然每页 50 条。
      2026-10-29 在真实 Chromium 里验过:60 台设备、服务端一页 50 条时,
      DOM 里是 25 行数据加一个撑高行（`tests/console-e2e/`,TST-131）

### 1.10 可观测性

- [x] 单一事件源，四个消费者(契约 11) — `internal/events`
- [x] 连接与订阅生命周期事件
- [x] 采样，拒绝与错误不受采样影响 — `mustKeep`
- [x] 被拒连接写日志，字段取齐(OBS-100…103)
- [x] 被拒授权写日志，含策略变量求值结果(OBS-104…106)
- [x] 日志限速，压制数定期汇总
- [x] 日志不含私钥、密钥、完整签名、设备载荷(NFR-041、NFR-048)
- [x] **Prometheus `/metrics` 端点**(OBS-020 至 OBS-029) — 零依赖
      自实现文本暴露格式 `internal/metrics`;计数器由总线在 `Emit`
      采样之前累加 `internal/events/metrics.go`;采集端
      `internal/server/metrics.go`。覆盖连接、消息、路由、授权、
      元数据、集群、PKI、配额、运行时九族
- [x] 指标须与采样和丢弃解耦 — `TestMetricsUnaffectedBySampling`、
      `TestMetricsUnaffectedByDrops`
- [x] 指标维度全为有界枚举，上界由名字数组长度推出 —
      `TestEnumBoundsMatchNames`、`TestMetricDimensionsCoverAllEnumValues`
- [x] 被拒的订阅也产出事件、日志与指标(OBS-130) — 之前非法过滤器
      导致的订阅失败在事件、日志、指标三处全不可见
- [x] `/metrics` 不被控制台通配路由吞掉(TST-120)

### 1.11 CI 门禁

- [x] ARCH-052 `internal/mqtt` 不 import 其他 internal 包
- [x] ARCH-053 `SessionState` 字段类型白名单
- [x] ARCH-054 `MetaView` 签名不含 ctx 或 error
- [x] ARCH-055 核心包禁止 `time.Now()`
- [x] ARCH-058 订阅树无指针字段
- [x] 覆盖率门槛：整体 85%,`mqtt` 与 `authz` 95%
- [x] race、交叉编译三平台、短时 fuzz
- [x] 投递路径的并发用例三条(TST-123) — 两发布者同一订阅者、投递中断开、
      关机与投递重叠。`internal/broker/concurrency_test.go`
- [x] ARCH-056 `api/awscompat` 响应 golden diff — `TestAWSCompatGolden` 对照 `internal/awsapi/testdata/awscompat.json`。重写只走 `-update-golden`，CI 不得打开（ARCH-076）
- [x] ARCH-057 单机测试跑一副本 Raft 组 — `LocalStore.Apply` 先 `Append` 再改视图。`TestSingleReplicaCommitsBeforeApply`（ARCH-077）。多节点复制仍未做

---

## 2. v0.1.5 AWS 兼容面

RMAP-007:兼容性是卖点，但其价值依赖于内核**先被真实设备验证过**。
先做兼容面等于在未验证的内核上叠加冻结契约(NFR-072)。

- [x] 策略调试器(提前做了,UI-010) — `POST /authz/simulate`,含变量求值
      轨迹与建议文案
- [x] 中英双语
- [x] **SigV4 验签** — 算法已落地（`internal/sigv4`，AUTH-072 至 AUTH-075），并已用于 `/mqtt` 的 WebSocket 握手和 `/api/aws`。控制面服务名是 `iot`，数据面是 `iotdata`。自有 CA 注册、检索索引和角色别名已接入（API-115 至 API-117，PKI-113，REG-066）
- [x] **443 WSS** — `/mqtt`、子协议 `mqtt`、查询串 SigV4（服务名 `iotdevicegateway`）、帧按字节流重组。连接时长默认 24 小时（NET-102）：配置了 `redirect_to` 才发 MQTT 5 的 `0x9C`。access key 绑到设备策略（AUTH-076）。与 `mqtt_alpn` 是两条监听器，默认都写 443，不能同时绑在同一地址。控制台测试客户端走管理面 WebSocket（UI-013、API-114），不走这条设备通道
- [x] **控制面约 40 个 action**,`aws` CLI 与 `boto3` 可直接使用
      — PRD v0.1 的 action 已挂上。对照脚本是 `tests/aws-sdk/run.sh`（TST-129），不进 `make gate`。已删除的 Job、预配、规则、Thing Type、标签不再接
- [x] **OTel** — 控制面请求、签发和跨节点影子转发导出为 OTLP/HTTP JSON（OBS-140 至 OBS-142）。默认关闭。消息数据面按 OBS-042 不追踪
- [x] 独立的结构化审计事件族 — 管理面与 `/api/aws` 已生效的写操作经事件总线写入数据目录的 `audit.log`（OBS-137 至 OBS-139）。命令行 `cert issue` 与 `cert revoke` 成功后追加同一份文件（OBS-143）
- [x] 控制台 MQTT 测试客户端(UI-013、UI-054、API-114) — 管理面 WebSocket，进程内订阅，QoS 0/1/2，浏览器里解码 JSON、定长 CBOR 与 protobuf 线格式
- [x] 控制台主题抓包(API-052、API-118、UI-055) — 管理面 WebSocket，不进路由表，不占订阅额度
- [x] RBAC(UI-024、API-058、API-119、AUTH-078) — reader、operator、admin。引导令牌仍是 admin。会话 cookie `oiot_session`
- [x] ~~OIDC(API-120)~~ — **已移除**（AUTH-080）。登录只剩管理面令牌一种
- [x] 设备历史时间线(UI-011、API-121、OBS-145) — 事件写入 `events.jsonl`，时间线按设备读取。影子成功更新和删除记一条 Meta
- [x] SDK 对照套件 — 设备接入层在 `tests/device-sdk/`。控制面 `boto3` 与 `aws` CLI 在 `tests/aws-sdk/`（TST-129）。两者都不进 `make gate`。
      2026-10-29 两套都实跑过：device-sdk **18/18 通过**（含默认跳过的
      「保活超时」那条，`WITH_KEEPALIVE=1` 下 44 秒后真的收到遗嘱）；
      aws-sdk 的 boto3 流程与 `aws` CLI 读回同一台设备都通过
- [x] 性能与内存基线公开数据 — `docs/baseline/memory.json`：热视图每设备 188 字节、订阅树每订阅 185 字节、每已建立连接 934 字节。高于记录 10% 即失败（TST-127）。耗时不进门禁，但自 2026-11-20 起**有公开基线**：`docs/baseline/throughput.md` 加同目录下的原始数据，由 `make bench-e2e` 一条命令产出（TST-163 至 TST-165）

---

## 3. 集群(阶段 A–E)

ARCH-001:**单机不是集群之前的版本，而是节点数为一的集群。**
13 条 Day-1 契约已全部落地，所以这部分是填充实现，不是重构。

- [x] 13 条 Day-1 接口契约
- [x] epoch 栅栏 `(raft_term << 32) | leader_local_seq` — `cluster.MakeEpoch`
- [x] `SessionOwnership`、`Partitioner`、`Transport` 接口
- [x] 单机实现:`LocalOwnership`、`LocalPartitioner`、`LoopbackTransport`
- [x] 陈旧视图对新连接失败闭合、但不断开已有连接(CLU-023…025)
- [x] **一副本 Raft** — 单机元数据写入走 `cluster.SingleReplica`，投票者 1 个，追加即提交（ARCH-057、ARCH-077）。没有第三方 Raft 库
- [x] 阶段 A 节点基础 — 模式、data dir、manifest、node identity、readiness。`TestIdentifyGeneratesStableIdentity`、`TestReadyzReports503WhenNotReady`
- [x] 进程内三节点日志复制与 quorum（CLU-058）— 多数派提交后各节点已提交序列一致；丢掉多数派时写入拒绝，已提交的仍可读
- [x] 进程内快照、leader 转发与视图应用（CLU-037、CLU-059）— 空白节点靠快照追平；跟随者的写入转到 leader；三个视图的 revision 与设备集合一致
- [x] 阶段 B 真实多进程（CLU-060）— 提交前落盘；三个进程用 TLS 互连，证书 CommonName 必须是节点 ID；只剩一个节点时写入失败。`openiotd serve` 仍是单机，**不能把单机进程说成高可用**
- [x] 阶段 C 分区与围栏（CLU-061）— 只有 leader 发放 epoch；任期升高后旧 epoch 失效；分区稳定；版本只增
- [x] 阶段 D 消息 mesh（CLU-062、ARCH-017）— 精确订阅不进兴趣表；发送队列有上限，满了就拒绝
- [x] 阶段 E 运维（CLU-063）— 排空后拒绝新写入；日志可以备份再恢复

---

## 4. 测试体系

- [x] 单元与集成测试，整体覆盖率 85.3%（2026-10-29 实测,`make cover-check`）。
      此前记的 91.3% 是旧数字：兼容面与集群那批新代码进来之后，整体覆盖率
      一路落到 **84.7%**,门禁的 85% 实际上是红的，而这张表记着 91.3%。
      补了 `internal/registry` 两处的测试才回到线上：角色别名此前只有
      兼容面的 HTTP 用例(`awsapi` 的 `TestSearchAndRoleAlias` 与 golden),
      注册表层一条没有——校验、分页 token、损坏记录、存储失败全在
      `alias_test.go` 里补齐，分页那条已验证把 token 写成本页第一个即转红;
      自有 CA 此前只测了登记时的两处证明(`TestRegisterCARequiresProof`、
      `TestCASubjectLimit`),状态改写、删除、列举分页与外部证书登记的
      五条拒绝理由在 `ca_lifecycle_test.go` 里补齐。
      覆盖率这类数字记成"上次看到的值"等于没记：它只会在真的掉下去时骗人
- [x] 真实 mTLS 验收(TST-090…092):证书**有效期**无法用注入时钟测试,
      **吊销**可以
- [x] 属性测试与 3 个 fuzz 目标(shadow 合并)
- [x] 零拷贝别名陷阱已钉住(TST-107)
- [x] 字符串匹配缩进 JSON 的反模式已清除，改为解析后断言(TST-116)
- [x] **真实设备验证(RMAP-007 的前置条件)** — 2026-10-27 用
      AWS IoT Device SDK for Python(awsiotsdk 1.31)与 paho 2.1
      对跑真实节点。通过:mTLS 8883 接入、clientId 与证书绑定、
      QoS 0/1/2 往返、越权订阅被 SUBACK 拒、clientId 不符被拒连、
      影子 get/update/delta(走 SDK 的 `iotshadow`,真实
      `$aws/things/<name>/shadow/*` 契约)、吊销即时断连(0.0 秒)、
      ALPN `x-amzn-mqtt-ca` 端点、MQTT 5 客户端、保留消息、
      持久会话与离线补投。发现两个缺陷，见 1.2 的遗嘱与 1.4 的私钥编码
- [x] **确定性模拟测试(TST-003、TST-017、TST-031、TST-033…038)** —
      `internal/broker/simulation_test.go`。种子驱动一串随机操作去打
      真实 broker(真实会话存储、路由表、配额、元数据视图，只有时钟与
      定时器是注入的),每一步断言一组不变量。固定种子集进门禁,
      随机种子扫描走 `make sim`(夜间 CI 有独立 job)
- [x] **TST-030 的网络与磁盘可注入** — `Isolate` 丢掉一个节点；`SetDiskFail` 让落盘失败时已提交序列不前进。
      协程调度在 Go 里要可重放等于换掉整个运行时，按 TST-035 不做
- [x] **外部协程不得代连接做拆解(竞态)** — `KickClient`、`kickByCert`、
      驱逐通知、接管、关机这五处此前在**调用方的协程**上跑完整的
      `close`,而它会持久化会话、发遗嘱、碰编码缓冲——这三样按设计
      归连接自己的读协程独占。竞态检测器实证:`KickClient` 的 `persist`
      与连接自己的 `flushQueued` 撞在同一个 `State.Queued` 上。
      改为 `conn.evict`:只发 DISCONNECT(编码到局部缓冲)并关套接字,
      读循环醒来后带着登记的原因码走正常拆解。对客户端时序无变化。
      这条是既有缺陷，由模拟在 `-race` 下压出来的
- [x] **模拟已找出并修掉四个缺陷** —
      ① 读缓冲污染:`packet.Decode` 零拷贝，而读循环在返回报文**之前**
      就把缓冲压实，一次读取收到多个报文时后一个会盖掉前一个的主题/
      过滤器/负载。客户端订阅 `pipe/x`、服务端给它订上别的主题并回
      Granted,两边都不报错 — `TestPipelinedPacketsAreNotCorrupted`;
      ② 重复订阅同一过滤器每次都占一份配额，而路由表与会话是就地替换 —
      `TestDuplicateSubscribeDoesNotLeakQuota`;
      ③ 全局订阅配额只在显式 UNSUBSCRIBE 时归还，「订阅完直接断开」
      这条最常见的路径每次都永久少一份 —
      `TestSubscriptionQuotaReleasedWhenSessionEnds`;
      ④ 退订时两份配额共用一个释放条件，而每连接额度属于会话、全局额度
      属于路由表，接管与 clean start 之后两者会不一致。
      ②③④ 耗尽后果相同：全局上限 50 万，到顶则**整个 broker** 不能再
      新增订阅，且只能重启恢复
- [x] **订阅状态的权威已收口(MQTT-105…107、QTA-106…108)** — 原记为
      「接管会让持久会话的订阅回滚到上次落盘时的样子」，查下去是同一份
      逻辑状态散在三处(会话运行时、会话存储、路由表)而没有一处被定为
      权威，各条路径各挑了一个顺手的读。一共三处分叉，方向不同:

      ① **接管回存储读**(原记录的那条)。订阅与退订只改内存，落盘发生在
      断开时；被抢占的连接因为索引已指向新连接而不会再落盘。改为接管时
      接过被抢占连接运行时里的订阅集(`conn.adoptLive`)。原复现
      `-sim.seeds=1593049638 -sim.ops=3000` 第 399 步，已验证修复后转绿。
      门禁 `TestTakeoverKeepsLiveSubscriptionState`(两个方向各一条子用例,
      均已验证去掉修复即失败，其中退订方向直接表现为**设备收到它已经
      退订的主题**)

      ② **会话过期不清路由表**。过期只是让恢复落空，没有人摘路由表里的
      订阅，于是新会话继承了上一代的订阅——**会收到自己从未订阅过的主题**,
      不只是记账问题。改为「没有续上任何会话就清掉该 clientId 的残留
      订阅并归还额度」,clean start 并入同一条规则。门禁
      `TestExpiredSessionLeavesNoRouterOrphans`(已验证)

      ③ **全局订阅额度的占用侧问了会话**。归还侧本来就问路由表
      (`removed`),占用侧两份额度却共用会话的判定，于是会话与路由表一旦
      不一致，同一条订阅就多占一份全局额度而路由表只是就地替换。改为
      两份额度各问各的权威(QTA-106),为此给路由表加了
      `Router.Has`/`Trie.Has`/`SharedGroups.Has`。顺带修掉一条潜伏的:
      **重启后重放订阅一概不占全局额度**,而那时路由表是空的，重放是真的
      往里新加(QTA-107)。门禁 `TestReplayAfterRestartTakesSubscriptionQuota`
      (已验证),另有 `TestTrieHas`、`TestRouterHas` 覆盖判定本身

      ③ 只在随机种子深扫才触发(前提是 ① 或 ② 先把两者弄得不一致)。
      验证:`-sim.random=80 -sim.ops=3000` 全绿，另有 6 轮 2 并发 × 60 种子
      (共 360 次种子运行)无分叉
- [x] **需求 ID 唯一(TST-125)** — 实现期补充按小节空号编号，与正文撞出
      23 个重复 ID。正文保号，补充改到该域最大号之后(MQTT-108…110、
      PKI-104…112、AUTH-066…071、CLU-055…057)。`ARCH-062`/`ARCH-065`
      是同一条规则写了两遍，并成正文一行。门禁
      `TestRequirementIDsAreUnique`
- [x] **投递路径的三条并发缺陷(ARCH-073…075)** — 查 ① 的过程中顺手压的,
      与记账无关，但同属「外部协程不得代连接做事」这条已经修过一次的纪律
      (`conn.evict` 那次)。三处都**不需要罕见时序**,两处会 panic
      而全仓库没有 `recover`:

      ① 投递借用订阅者的编码缓冲。投递跑在**发布者**的读协程上，而编码
      缓冲归订阅者自己的读协程独占。两个发布者同时投给同一个订阅者时,
      两次 `EncodeTo` 写进同一块缓冲，拷出来的是两个报文的混合——订阅者
      收到畸形报文后断连。拓扑上这是 IoT 里最普通的情形。改为
      `conn.sendForeign` 自带缓冲(分配次数没增加：入队本来就要求一份副本)

      ② 出站队列的「是否已解绑」判定在锁外，与入队分处两次加锁。那道缝里
      订阅者自己的协程会把队列通道关掉，于是发布者协程的那次发送是**向已
      关闭的通道发送**——panic。一次完全正常的"客户端在别人正给它投消息时
      断开"就能让 broker 整个退出。改为判定与入队同一临界区(锁的次数
      没有增加)

      ③ 写出池用 `close(就绪队列)` 停工，而入队发生在任意协程上(含工作
      协程 flush 的尾部，它离 Close 最近)。关机时刚好有报文入队同样是向
      已关闭通道发送。改为独立的 `done` 通道停工

      三条各有门禁用例，且都已验证**逐条**去掉修复即在 `-race` 下报红:
      `TestConcurrentDeliveryDoesNotShareEncodeBuffer`(同时不靠检测器,
      断言主题与负载必须自洽)、`TestDeliveryToClosingConnectionDoesNotPanic`、
      `TestShutdownDuringDeliveryDoesNotPanic`。确定性模拟压不到这三条——
      它的操作是串行的(TST-123)
- [x] **设备 SDK 对照套件入库** — `tests/device-sdk/`,`./run.sh` 自建
      临时节点跑 18 项后拆掉。不进 `make gate`:门禁必须只依赖 Go 工具链
      (`go install` 不该要求先装 Python 与一套 C 扩展),定位是发版前与
      改动接入层之后手动跑，以及 CI 里单独的可选 job
- [x] 长时 fuzz 与语料库入库 — **2026-11-28 起不再定时跑**（TST-239 取代 TST-128）：按需手动 `make fuzz-long FUZZTIME=5m`，抓到的输入手工入库到报文、主题、策略、影子四个包的 `testdata/fuzz`。门禁的 `fuzz-short` 保留，它每次 push 重放已入库的崩溃语料
- [x] e2e(登录、设备列表、策略调试、MQTT 客户端) — `TestConsoleCriticalFlows` 走这四条管理面调用（TST-126）
- [x] **浏览器里真的点过了（TST-131）** — `tests/console-e2e/run.sh`，
      18 项全绿：登录闸（含坏令牌被拒）、总览、设备页的窗口渲染
      （服务端一页 50 条，DOM 里 25 行数据 + 撑高行）、前缀筛选、设备详情
      的影子、证书页、连接页的空状态与在线率曲线、策略页、调试器的放行与
      拒绝两条路径（含变量求值与「如何放行」）、事件流的 SSE、测试客户端
      订阅后收到自己发布的那条、抓包页、访问控制页、中英切换，以及
      整轮无浏览器报错。不进 `make gate`（要 Node 与 Chromium），
      命令是 `make console-e2e`。
      第一版 18 条里挂了 12 条，全是测试自己的问题:Chromium 默认 `en-US`
      而 `detectLang` 读 `navigator.language`,断言在英文界面上找中文文案。
      脚本现在固定 `locale: 'zh-CN'`,英文那一半用切换按钮验。
      产品侧没查出缺陷——曾以为 `arn:aws:iot:*:*:*/devices/...` 该放行,
      查下去是 AUTH-023 刻意不许资源类型带通配（否则一条放行 `topic/` 的
      语句会连带放行 `topicfilter/`）
- [x] 性能回归门禁(超 10% 阻断合并) — 比的是 `docs/baseline/memory.json` 里的字节，不是耗时。`TestViewMemoryBudget`、`TestConnMemoryBudget`、`TestTrieBytesPerSubscriptionBaseline`（TST-127）。竞态检测下不做 10% 比较。
      订阅树那条原先放在 `internal/mqtt/topic`，而那次比较要导入 `internal/baseline`，
      违反 ARCH-052（协议层须可独立 fuzz 与开源）——`make contract` 报的就是它。
      现已拆成两条：量级断言（400 字节/订阅）留在 `TestTrieScaleSanity`，
      10% 比较移到 `internal/router`（TST-130）。已验证把基线调低即转红

---

## 5. 建议的推进顺序

排序依据是「让内核真正可交付」，不是实现难度。

| 次序 | 项 | 理由 |
| --- | --- | --- |
| ~~1~~ | ~~Prometheus `/metrics`~~ | **已完成** |
| ~~2~~ | ~~证书签发 API 加控制台入口~~ | **已完成** |
| ~~3~~ | ~~修存储选型的记述~~ | **已完成**,并修掉一条失效的门禁规则 |
| ~~4~~ | ~~principal 关联操作~~ | **已完成**,并补上「改绑须断连」这条缺失的安全语义 |
| ~~5~~ | ~~其余五页空状态~~ | **已完成**,并加了门禁防止标准再被绕过 |
| ~~6~~ | ~~真实设备验证~~ | **已完成**(2026-10-27),见第 4 节。它是 RMAP-007 给兼容面定的前置条件，此前未被记录为条目 |
| ~~7~~ | ~~修遗嘱(MQTT-060)~~ | **已完成**,并把「除 DISCONNECT 外一律发出」写进基线(MQTT-064) |
| ~~8~~ | ~~修私钥 PEM 编码~~ | **已完成**(PKI-055…057),门禁改为断言 PEM 块类型本身 |
| ~~9~~ | ~~Will Delay Interval(MQTT-061)~~ | **已完成**,定时器经 `Options.AfterFunc` 注入；取小值的设计让会话过期那一半不必引入轮询器 |
| ~~10~~ | ~~确定性模拟测试~~ | **已完成**,并当场找出四个缺陷(含一个数据污染) |
| ~~11~~ | ~~收掉模拟剩下的那处记账分叉~~ | **已完成**。那一处查下去是三处，根因是同一份状态散在三处而没有权威(MQTT-105…107、QTA-106…108);过程中另压出三条投递路径的并发缺陷，两条会 panic(ARCH-073…075) |
| ~~12~~ | ~~QoS 重传与在途额度~~ | **已完成**。续上会话按原 packet ID、带 DUP 重投并继续占额度；重启后补占差额；会话丢掉时连额度一起放；接管接运行时里的在途表；窗口满则排队（MQTT-111 至 MQTT-115） |
| ~~13~~ | ~~兼容面(第 2 节)~~ | **已完成**。WebSocket、`/api/aws`、自有 CA、检索、角色别名、审计、OTLP、控制台 MQTT、抓包、RBAC、时间线、golden、连接详情、内存基线、虚拟滚动（UI-059）、在线率曲线（UI-060）、一副本 Raft（ARCH-057）、进程内 quorum（CLU-058）、快照与 leader 转发（CLU-059），以及三进程 TLS、分区围栏、有界 mesh、排空和备份（CLU-060 至 CLU-063）都已接上 |
| ~~14~~ | ~~补回门禁与三套非门禁套件~~ | **已完成**(2026-10-29)。门禁先红了三次（gofmt、ARCH-052、覆盖率 84.7%）；`internal/registry` 从 60.5% 补到 93.8%；device-sdk 18/18（含保活超时那条）、aws-sdk、新增的浏览器 e2e 18/18 都实跑过。详见第 2、4 节 |
| ~~15~~ | ~~使用教程（UI-076 至 UI-082、TST-142 至 TST-146）~~ | **已完成**（2026-10-30）。入口在标题栏（2026-10-31 由侧栏顶部挪过来，UI-076 修订），三章九页，中英两棵树；门禁六项、浏览器 e2e 36/36。Java 示例未实跑（本机无 JDK）。顺带压出一个真缺陷：规范路径少编一层，数据面 `Publish` 与把 ARN 放在路径里的控制面操作对任何 SDK 都 401（AUTH-077 修订、TST-145） |

## 6. v0.4 阶段 B：元数据复制（2026-10-29 接到 `openiotd serve` 上）

选的是「冷层纳入复制日志」那条路，不是「读写转发给 leader」。依据是
PRD 本来就那么规定的：CLU-021 与 CLU-053 把热视图定义成热路径读取的
子集、冷层是完整记录；CLU-059 要求空白节点靠快照追平（若冷层不复制，
追平之后 `GetThing` 仍读不到）；ARCH-057 要求单机走同一条路径。

- [x] 命令的线格式（CLU-064） — `internal/meta/wire.go`。策略传**文档**
      而不是编译产物：后者是宿主语言里的一棵匹配器，序列化之后在另一个
      节点上还原不出来，各节点拿同一份文档各自编译。带格式版本号，读到
      更高的版本明确报错。`TestCommandWireRoundTripCoversEveryField`
      用反射逐字段比，Command 上加字段而线格式忘了带就会红
- [x] 冷层随命令走同一条日志（CLU-065） — `meta.RecordOp`，控制面不再
      自己写 KV。计数器的推进（策略集编号，REG-112）也在里面：各节点
      各自读-改-写会把同一个编号分配两次，而编号正被证书与设备记录引用
- [x] `meta.ReplicatedStore`（CLU-067） — 包住同一个 `LocalStore`：
      命令先过共识，再由 `ApplyCommitted` 作用到状态机。单机那条路径
      不是旁路，两者应用命令的代码完全相同
- [x] `serve` 的集群模式 — `node.mode` 取 bootstrap/join 时建 TLS 复制组
      （`cluster.replication` 配置段），起追平协程，就绪度要求先追平
      （CLU-023：没追上就放设备进来，等于让它们用一份可能漏掉吊销的视图
      通过鉴权）。standalone 写了复制配置直接报错（CLU-070）
- [x] 三进程验收 — `tests/cluster/run.sh`（`make cluster-test`）：
      冷层与策略正文在三节点一致、跟随者写入转发给 leader、三节点
      `metaRevision` 相同、掉一个节点写入照常、再掉一个失去多数派则
      写入 503 而读取照常、日志落在 data dir 的 `raft/` 下
- [x] 实测抓出的四个缺陷（都只在真多节点上显形）：
      ① 启动时的文件化注册表导入发生在选举之前，第一次写入撞上
      「不是 leader」（CLU-074：集群下只由 bootstrap 节点导入，且等选举完成）；
      ② 跟随者写入在 Propose 成功后立刻查本地，而那条日志还要等 leader
      推回来——返回 500 而数据其实写成功了（CLU-071）；
      ③ `registry` 有一张「策略名到编号」的内存映射，它只在本节点自己
      写入时更新，于是在跟随者上建设备会说「策略不存在」而那份策略就在
      冷层里（CLU-072，与 MQTT-105…107 同一类：同一份事实散在几处而
      没有一处是权威。已删掉那张映射）；
      ④ 失去多数派时写入返回 400，而请求完全合法（CLU-073，改为 503）
- [x] `/node` 暴露 `metaRevision`（OBS-146） — 三个节点的这个数字不一致
      就说明有人没追上

### 阶段 D：消息面跨节点（2026-10-29 同日接上）

- [x] mesh 通道（CLU-076） — 复用复制组那条 TLS 连接，加一种消息类型
      承载消息帧、兴趣通告与设备归属。不另开端口、不另发证书：
      节点之间只有一条互信通道
- [x] 兴趣通告（CLU-075、ARCH-017） — 本节点的**通配符**订阅周期性以
      全量快照通告给其他节点。精确订阅不传播（百万条设备订阅不进全局表，
      这是相对通用 broker 的主要性能杠杆）。引用计数而不是集合：
      两个客户端订阅同一过滤器时，一个退订不该把兴趣从集群里撤掉
- [x] 跨节点投递（CLU-062、CLU-077） — `broker.route` 的远端分支接上
      `cluster.Transport`；收到的帧只投本地订阅者，不再转发（否则两个
      互相有兴趣的节点之间会无限弹）。帧格式版本不认识就丢弃并计数
- [x] 设备归属（CLU-075、CLU-080） — 设备域主题的路由靠通告来的归属表；
      本节点有就判本地，谁都没有就**不转发**（随便挑一个节点只会让消息
      在那边被丢掉）。百万规模下已从周期性全量名字列表改为 epoch + 连续版本
      增量；新节点、重启、断档和发送失败通过按需精确快照自愈
- [x] 控制台也算在内（CLU-078） — 测试客户端与抓包的订阅走的就是
      `Router.Subscribe`，自然参与通告。不参与的话多节点下控制台只能
      看到本节点的流量
- [x] 三进程验收 — `tests/cluster/run.sh` 里新增一条：b 上订阅
      `telemetry/#`，a 上发布，b 收到（`tests/cluster/crossnode.py`，
      只用标准库的 WebSocket 客户端）

### 会话围栏与影子（2026-10-29 同日收尾）

- [x] **会话围栏**（CLU-081） — 节点接管一个 clientId 之后广播通知，
      收到的节点断开本地同名连接。选的是广播而不是「epoch 经 raft 发放」：
      后者让每个设备连接都等一次共识，而设备上下线是高频事件——
      把它放进日志会被连接流量撑爆（这也是阶段 B 时否掉「所有权进日志」
      的同一条理由）。所以互斥是**最终一致的**，窗口是一次 mesh 往返。
      通知在连接路径上只入队不阻塞，队列满就丢并记一条。
      验收：同一 clientId 先连 a 再连 b，a 上的旧连接被断、b 上的新连接
      仍健康（`tests/cluster/fencing.py`，手写的最小 MQTT 客户端，
      只用标准库）。已验证把广播摘掉即红（"同一 clientId 在两个节点上双活"）
- [x] **影子跨节点一致**（CLU-082 至 CLU-085） — 影子命令随**同一条**
      复制日志走，各节点在 apply 阶段用同一份 `shadow.ApplyCommand`
      算出同样的结果。没选分区转发：分区要有副本就得每分区一个 raft 组，
      而单副本分区在归属节点永久故障时直接丢影子，违反 SHDW-070。
      409 冲突是确定性的状态机结果，经幂等键交回发起方，不算 apply 失败；
      真正的存储故障仍让 apply 失败。线格式保住数字字面量
      （`1.50` 不能变成 `1.5`）。
      验收：a 上写影子，b、c 读到同样的内容**与同样的版本号**，
      而版本不符的更新仍返回 409

- [x] **Admin 扇出查询**（CLU-086 至 CLU-089，契约 12） — 「列出在线连接」
      跨节点聚合：并发发出（耗时是最慢那个节点的，不是累加），本节点
      直接走本地处理函数不绕网络，游标编码**每个节点各自的位置**
      （ARCH-040——单一 offset 下各节点行数不同，按全局偏移翻页会跳过
      某些节点的行、重复另一些），单节点失败标成 `partial` 加失败节点
      清单而整体仍成功（ARCH-041）。
      验收：两台设备分别连 a 与 b，从 **c** 上列举看到两条，前缀筛选
      也跨节点生效。已验证把扇出摘掉即红（c 上列出来是空的）

### 阶段 E：成员变更（2026-10-29 同日接上）

- [x] 成员列表进 raft 状态（CLU-090） — 变更作为日志条目复制，**提交之后
      才改多数派的分母**；条目带地址，所以新节点不必出现在别人的配置里。
      配置里的 `peers`/`voters` 退化为「初始成员」，只在日志为空时使用
- [x] 一次只允许一个变更在途（CLU-091） — 单步变更并发时新旧配置的多数派
      可能不相交；失败路径须撤掉在途标记，否则这个 leader 以后再也提不了
      变更而没有任何报错
- [x] 成员随 raft 状态落盘、随快照传播（CLU-092、CLU-093） — 只靠重放日志
      会在变更被压缩进快照后把成员退回初始配置；空白节点若按自己配置里的
      成员算多数派会选自己当 leader
- [x] Admin API：`GET/POST/DELETE /api/admin/v1/cluster/members`（CLU-094、
      OBS-147） — 要令牌、写审计；503 给「此刻做不了」（不是 leader、上一次
      还没提交、没有多数派），409 给「已是成员 / 不是成员 / 移除最后一个」
- [x] 逐字段盯住条目的三条复制路径（CLU-095） — `TestEntryCloneCoversEveryField`
      用反射比对内存克隆、线格式与落盘往返。**这是实测犯过的错**：加了成员
      字段之后三处全忘了带，表现是跟随者永远看不到成员变更，继续按旧成员
      算多数派而没有任何报错
      验收：`tests/cluster/run.sh` 里起第四个节点 d（配置里只写自己）并加入，
      断言四个节点都看到 4 个成员、多数派从 2 变成 3、d 追平了既有设备与
      策略绑定，移出后多数派回到 2

### 控制台外壳改版（2026-10-29）

- [x] 标题栏（UI-063） — 横跨整宽，左边品牌与节点就绪，右边角色、语言、
      主题、退出。全局动作原先在侧栏底部，而侧栏窄屏下会变成横向滚动条，
      那组控件会被滚出可视区。标题栏**不**重复当前页标题：那个 h1 归各
      视图自己，一页两个同名标题会被读屏软件念两遍
- [x] 登录页（UI-062、UI-066） — 补上语言与主题开关（此前第一屏根本
      没有，浏览器语言判错就只能先用读不懂的语言登进去）；改成真 form；
      登录页只有令牌一条路（OIDC 随后整条移除，见下）
- [x] 导航分组加图标（UI-064） — 十项分四组（资源 / 授权 / 运行时 / 诊断），
      判据是生命周期不是对象类型：设备证书是重启还在的资源，连接随进程
      消失。图标是手写内联 SVG，不引图标库
- [x] 状态不再只靠颜色（UI-061） — 就绪带文字，当前导航项除底色外另加
      一道竖条。原先那个 9px 圆点带 aria-hidden，颜色是它携带的全部信息
- [x] 窄屏藏文字的按钮补 aria-label（UI-065） — display:none 的文字不在
      无障碍树里，只剩图标的按钮就没有名字了。语言按钮的"EN/中文"不藏：
      地球图标说不出它会切到哪一种语言
- [x] 顺带修了 `Button` 不转发 `aria-label`（UI-065） — TypeScript 不检查
      带连字符的 JSX 属性，调用方写了而包装组件没转发时类型检查照样通过，
      标签静默消失
- [x] 门禁补三项（TST-132 至 TST-134） — 中英词典逐键比对加未定义键检查、
      控制台运行时依赖锁死两个、外壳约定读 TSX 源码钉住。七条断言都确认过
      破坏实现会红
      验收：`make console-e2e` 22 项（新增登录页切语言、标题栏身份与状态、
      侧栏分组与图标、退出回到登录闸），深色与 420px 窄屏各看过一遍

### 登录收敛与访问控制页（2026-10-29）

- [x] 移除 OIDC 登录（AUTH-080，废弃 AUTH-062、API-120） — 删掉
      `internal/server/oidc.go`（279 行）、四个 `/oidc` 端点、`oidc.json`，
      以及**只有 OIDC 会签发**的内存会话 cookie：`OpenSession` 全仓库只有
      一个调用方就是 OIDC 回调，留着就是一个谁也填不进去的会话表。
      `DELETE /session`、`identify` 的 cookie 分支、前端的 `'cookie'` 特判
      一并下线。退出登录现在就是客户端忘掉令牌——令牌登录没有服务端会话
      可销毁。理由是身份来源要唯一：两条入口意味着两套过期语义、两处
      吊销点，而 cookie 那条在界面上没有任何痕迹，最容易在升级时被忘记
- [x] 访问控制页改成用户列表（UI-067） — 表格给名称、角色、删除，
      「新建用户」在右上角，点了才弹对话框。原先是一张常驻的六行表单
      贴在列表下面，而这一页多数时候只有零到几个用户
- [x] 令牌只在对话框里出现一次（UI-067） — 原先是页面上一条横幅，
      会被下一次操作顶掉；而令牌服务端只存哈希，顶掉就只能删号重建。
      现在建成后对话框换成第二幕，关闭是用户自己的动作
- [x] 删除要确认（UI-067） — 原先点一下就删了。确认框说清后果（令牌
      立刻失效、正在用它的脚本开始收到 401），当前登录的那一行另给一句
- [x] 补齐空状态标准的两处漏网（UI-030） — 总览的配额与设备时间线此前
      只有标题和说明，没说"怎么不空"。门禁原先按页写死要 `cmd`，现在
      改成「`cmd` 或 `action` 至少有一个」，这两页随即红了
      验收：`make console-e2e` 24 项（新增空状态→对话框建用户→令牌只显示
      一次→列表出现、删除先取消再确认、`/oidc` 已 404）

### 策略调试器收窄（2026-10-29）

- [x] 只按策略判定（UI-068） — 去掉「按证书指纹 / 按设备 / 按策略」三个
      切换按钮。三者问的是同一件事，前两种只是先把主体解析成它绑定的
      策略；要反查用的是哪条，设备页与证书页上直接写着。策略下拉默认
      选中第一条，页面一进来就能用。接口仍接受三种主体，窄的是界面
- [x] 三句写死的中文搬进 i18n（TST-135） — `hint="64 位小写十六进制"`
      这类直接写在 TSX 里，英文界面上原样显示中文。逐键比对查不出来：
      它压根没进词典。补了门禁检查 JSX 属性里的汉字，确认过会红

### 部署清单与发布流水线（2026-10-29）

- [x] 容器镜像与发布流水线（NFR-100、NFR-101） — `deploy/Dockerfile`
      两阶段静态编译进 alpine，18.9 MB，非 root，控制台已嵌入所以构建不需
      要 Node。`.github/workflows/release.yml` 在打 tag 时先跑 `make gate`
      再推 ghcr.io 的 amd64/arm64 镜像，并附各平台二进制；推完跑一次
      init→serve→/readyz 的冒烟
- [x] 三份部署清单（NFR-102） — 单机 Docker、三节点 compose、三节点
      Kubernetes，各带 README 说清提供与**不提供**什么
- [x] 集群共用设备 CA（NFR-103） — compose 的 init 服务与 k8s 的
      initContainer 都做了这一步
- [x] 修 `OPENIOTD_DATA_DIR` 对 cert/admin 子命令不生效（NFR-104） —
      回归测试 `TestDataDirEnvAppliesToEverySubcommand`，两条路径都确认
      过破坏实现会红
      验收：镜像构建、单机 init→serve→/readyz→签证书→控制台 200、
      compose 三节点（成员一致、跨节点读写、掉一个仍可写、失去多数派
      写 503 读 200）都在本机真跑过
- [~] k8s 清单**未在真实集群上验证** — 环境里没有 kubectl。已验证的是
      YAML 可解析、`prepare.sh` 的证书与 init 部分真跑过、同一套配置与
      证书约定在 compose 三节点上跑通。k8s 特有的 `subPathExpr` 取证书、
      按 Pod 序号算 bootstrap/join、PVC 权限三处要在测试集群上过一遍

### 影子页与命名影子（2026-10-29）

- [x] 独立影子页 `#/shadow/<设备名>`（UI-069） — 设备列表操作列加「影子」
      直达。此前影子藏在"点进设备再往下翻"之后，列表上看不出有这个功能
- [x] 命名影子终于有入口（UI-069，SHDW-002、SHDW-043） — 服务端四个端点
      一直支持 `?name=`，`api.ts` 的 `listShadows` 也早写好了，**但没有任何
      视图调用**：一台用命名影子的设备在控制台上只看得到经典那一个。
      现在有命名影子时出选择器，切换后读写删都作用在选中的那一个上
- [x] `ShadowPanel` 抽成共用组件（`views/shadow.tsx`） — 设备详情页与影子页
      共用。下发 desired 是真写操作，两份实现迟早有一边漏掉版本冲突或删除确认
- [x] 补门禁：`api.ts` 导出的方法必须有人调用（TST-136） — 与 TST-132
      方向相反，拦的是"后端做完、前端忘了接"。用这次的 `listShadows`
      和一个新造的未接方法各验了一遍会红
- [x] 顺带清掉 OIDC 移除后残留的死 CSS（`.gate-oidc`、`.gate-or`），
      并把 `a.btn` 的下划线统一去掉——此前只给 OIDC 那一处单独修过
      验收：`make console-e2e` 26 项，新增「列表操作列直达影子页」与
      「切到命名影子看到它自己的 desired（且不残留经典影子的内容）」

### 默认策略收敛与抓包并档（2026-10-29）

- [x] 起步策略只放行 `$aws/things/<设备名>/*`（AUTH-069 修订） — 去掉了
      原来那条 `devices/<设备名>/*` 业务分支。非影子的子主题在
      `HandleReserved` 返回 ok=false 之后落回普通路由，所以业务发布与
      订阅照样成功，不会卡在"连上了但发什么都被拒"。门禁里那条
      `TestSamplePolicyGrantsWhatItClaims` 当场变红，改完同时钉住
      "旧的 devices 分支不再放行"
- [x] 全仓库的举例换成 `$aws` 形状 — 可粘贴的连接命令、测试客户端的
      过滤器与主题默认值、空状态示例、demo 打印、Docker README。
      原先的 `floor/#`、`floor/temp` 按默认策略本来就会被拒
- [x] 两档的说明文案收短，并修掉文案里的 markdown 星号（TST-137） —
      `**之前**` 这类直接塞进 `<p>`，界面上原样显示两对星号。同一轮里
      犯了三次，补了门禁拦它
- [x] 主题抓包并入测试客户端的「旁观」模式（UI-070，UI-055 修订） —
      删掉 `views/capture.tsx` 与那一页导航。两页看起来几乎一样，而
      差别在"要不要进路由表"；并成一个开关之后这个差别才说得清楚
      验收：`make console-e2e` 27 项。新增的那条直接证明旁观的价值——
      用 Admin API 改影子触发一条**没有任何订阅者**的发布，旁观捕获到了。
      把旁观模式偷偷换回订阅套接字，这条确实变红（前两次破坏因为没编译
      通过、产物没更新而假绿，产物指纹核对之后才确认）

### 使用说明抽屉与动作图标（2026-10-30）

- [x] 影子页加「使用说明」，右侧抽屉（UI-071） — 主题表、更新/成功/失败
      三段报文样例、六条规则。主题按**当前设备与当前选中的影子**渲染，
      切到命名影子时主题跟着换成 `shadow/name/<名字>/…`
- [x] 新增共用的 `Drawer` 组件 — Esc 关闭、点遮罩关闭、打开时焦点移进去
      （否则 Tab 还在后面的页面上走）。只滑不淡入：淡入期间面板半透明，
      底下的按钮会透上来，两层文字叠在一起谁也读不清——第一版就是这样，
      截图里看出来的
- [x] 策略页也加「使用说明」（UI-072） — 文档骨架、五个动作与资源类型、
      策略变量、六条坑。重点讲清 Subscribe 判 topicfilter 而 Receive 判
      topic：只放行订阅不放行接收，设备订得上却收不到
- [x] 动作按钮统一配图标（UI-073） — 做成 `Button` 的 `icon` 属性，
      对照表集中一处，同一个动词全站同一个图标。共 24 处按钮
      验收：`make console-e2e` 29 项，新增「影子说明按当前设备给出主题、
      不留占位符、Esc 可关」「切到命名影子后说明里的主题也跟着换」
      「策略说明列出五个动作与资源类型」

      写策略说明时第四次把 `**强调**` 写进文案，被上一轮刚加的 TST-137
      当场拦下——这条门禁加对了

- [x] 表单行按底边对齐（UI-074） — MQTT 测试客户端的订阅行与发布行上
      「QoS 下拉 + 按钮」是居中对齐的，而 `Field` 比按钮高出一个标签，
      按钮的中线因此落在下拉框上方约 11px。改成共用的 `.row-controls`
      按底边对齐，复选框那一格撑到与控件等高
      验收：`make console-e2e` 29 项全过；截图量过像素——下拉框与按钮
      的上下沿都落在 741/772 这两行上

### 兼容面 access key 的角色（2026-10-30）

- [x] 控制面 key 带角色，`/api/aws` 按角色判权限（AUTH-081 至 AUTH-083）
      — 此前 `/api/aws` 只验签，签名对了就能建设备、签证书、吊销、改
      策略、发布、写影子。一把只想让 CI 读设备列表的钥匙，发出去的其实
      是 root。AUTH-002 从一开始写的就是「access key 加 secret 加**策略
      绑定**」，绑定这一半此前没落地
- [x] 级别写在挂载处，53 条路由逐条定级（AUTH-082） — 不能按 HTTP 方法
      推：`ListAttachedPolicies`、`ListTargetsForPolicy`、`SearchIndex`
      是 POST 的读，`GET /role-aliases/{n}/credentials` 是 GET 的发凭证。
      后者今天只回 503，级别照样给 admin——按语义定，不按当前实现定
- [x] 密钥文件分成两种形状（AUTH-084） — 设备钥匙 `{id,secret,thing}`，
      控制面钥匙 `{id,secret,role}`，互斥且各自必填，两份文件对调会在
      启动时报错。此前控制面钥匙也得编一个没有作用的设备名
- [x] 403 `AccessDeniedException` 进异常表（API-124） — 与验签失败的 401
      分开。两者的修法不同：换钥匙 vs 查密钥和时钟
      验收：`internal/awsapi` 的权限矩阵与三条拦截用例（TST-138）；
      真节点上的 reader 用例（TST-139）；`tests/aws-sdk/run.sh` 用真的
      `aws` CLI 验 botocore 把 403 解成 `AccessDeniedException`，并确认
      被拒的请求没建出设备

      三处都先把实现改坏确认会红：去掉权限判定（8 条红）、把一条路由
      调低一级（矩阵红）、新增一条没登记的路由（矩阵红）。接线那一行
      删掉之后，真节点用例红在「reader 读设备列表 = 403」——fail-closed
      的方向是对的

### 兼容面 access key 的发放与吊销（2026-10-30）

- [x] 钥匙搬进复制的元数据冷层（AUTH-086） — 随同一条已提交日志走
      （CLU-065），`aws_api.keys_file` 去掉；旧配置里还写着会在启动时
      被拒并指出改法。此前每个节点各一份文件，只加在 A 上的钥匙打到 B
      是 401
- [x] ~~secret 加密落盘（AUTH-087、AUTH-088）~~ — **已撤销**（AUTH-092，
      2026-11-18）：`internal/secretbox` 整个包删除，secret 明文进冷层。
      连同 CA 口令（`OPENIOTD_CA_PASSPHRASE`、`pki.passphrase_file`）一起
      去掉，换的是部署与运维的简单；代价是一份备份泄露等于全部钥匙泄露，
      处置是删掉重发。`registry` 的字段也由 `sealed` 改名 `secret`——
      存明文却叫 sealed 是一句谎话
- [x] 停用、过期、删除（AUTH-089） — 三者加不存在对调用方是同一个 401。
      停用与删除都留着：怀疑泄露时要的是「立刻停掉**并且**留下痕迹」，
      删掉之后审计里的 `ak:AKIA…` 再也对不上人
- [x] 管理面四个端点（API-125 至 API-127） — 只给 admin。列表不带密钥
      材料；PATCH 缺 `disabled` 报 400 而不是当成 false（漏字段会把刚
      停掉的钥匙重新放出来）
- [x] 三类主体的边界写进基线（AUTH-090、AUTH-091） — 文档性需求：控制台
      用户（管理面令牌，作用域 `/api/admin/v1/*`，角色约束管理面操作）、
      控制面 access key（SigV4 调 `/api/aws`，角色约束 action 集合）、
      设备（证书或设备 WS 钥匙，授权走 IoT Policy 求值）互不相通，角色
      同名只是级别语义复用。此前只在 UI-075 的界面描述里顺口提了一句，
      而误解的代价是发错凭据，要等 401/403 才暴露。行为未变，
      已由 AUTH-081 至 AUTH-089、UI-068 的现有验收覆盖
- [x] 控制台「访问控制」页加一块（UI-075） — 与用户那块同形：带标题的
      卡片、各自的工具条、创建走两幕对话框、secret 只显示一次。页头不
      再放动作按钮——一组按钮悬在两块之上，分不清刷新的是哪张表
      验收：registry 的 CRUD/停用/过期/重开；真节点上的生命周期与
      明文扫盘（TST-140，随 AUTH-092 反转为 TST-153：正面断言 secret
      确实在盘上）；`tests/cluster/run.sh`
      新增「a 上发的钥匙 b、c 能用，a 上停用 b、c 立刻不认」（TST-141）；
      `tests/aws-sdk/run.sh` 改成经管理面发钥匙，真 `aws` CLI 验 reader
      被拒与停用后失效；`make console-e2e` 31 项

      明文扫盘那条第一版是假绿的：只找 secret 原文，而记录是 JSON、
      []byte 编成 base64，把封装改成直接存明文之后它照样通过。两种形态
      都找之后才真的会红

- [ ] **命令行没有 `apikey` 子命令** — 钥匙在复制的元数据里，只有正在
      跑的那个节点写得动（bbolt 文件被它独占）；离线的 CLI 要么写坏
      要么得自己接一遍 Raft 客户端。引导入口是 `openiotd admin token`
      加管理面，够用。真要加的话应当是一个打 Admin API 的 HTTP 客户端，
      而不是第二条写路径
- [ ] **设备的 WebSocket 密钥仍是节点本地文件**（AUTH-076） — 它在连接
      路径上，而那条路径不许有磁盘 IO（AUTH-010），搬进来要先在热视图
      里给它一个位置。改完要重启、集群下每节点一份这两条限制还在

### 换共识库：自写单组 Raft → hashicorp/raft（2026-10-31）

阶段 B 至 E 的复制组是仓库自己写的（`internal/cluster/memraft.go`，2431 行
实现加 1947 行测试）。审计它时按顺序发现七条缺陷，前四条是算法要求的组成
部分而不是"还没做的功能"：

1. **没有自动选举与故障转移**。`Campaign()` 全仓库只有两个调用点，都在
   `startReplication` 里且带 `Mode == bootstrap` 前提；没有选举超时，跟随者
   永远不会竞选。leader 进程一挂，剩下的多数派选不出新 leader，写入永久 503。
   而 `tests/cluster/run.sh` 只杀过跟随者——这个缺陷从未让门禁变红。
2. **当选时按副本计数提交前任期的日志**（论文 Figure 8 明确禁止）。
   `Campaign` 直接 `replicate(term, lastIndex)`，而那条日志可能来自前任期；
   正确做法是先提交一条本任期的 no-op。今天难触发，因为第 1 条让多节点
   几乎不会轮流当选——两个缺陷互相遮住了对方。
3. **候选人自投票不落盘**。崩溃重启后带着旧 term 回来，可以在同一任期里
   再投一票，而那是"同任期两个 leader"的入口。
4. **每次写入重写整份状态**：term、votedFor、快照、全量日志、成员列表一起
   JSON 序列化再落盘，而生产代码从不调用压缩——调了也没用，`Compact()` 只是
   把历史从 `log` 字段搬到同一个文件的 `snap` 字段。这个设计下日志无法截断。
5. `Applied()` 深拷贝**全部历史命令**，而 `runPump` 每 200 毫秒调它一次。
6. 启动时 `registry.Restore` 经**写入路径**重建热视图：集群下一个冷层里已有
   一百万条记录的节点重启，会把这一百万条重新提进日志（命令不带 ID，幂等
   窗口认不出它们是同一件事），在跟随者上还要逐条转发给 leader。
7. `writeAtomicPath` 改名之后没有 fsync 目录。

- [x] 选型（LANG-014、CLU-002 修订） — 定 `hashicorp/raft v1.7.3`。不选
      dragonboat 的判据是成本与收益的时间差：它的不可替代之处（多组调度、
      共享传输、合并心跳）要到 v0.4 的分区组才兑现，而代价在引入当天就要付
      （Pebble → `cockroachdb/errors` → sentry，实测 37 个符号进二进制；
      26 个模块、+15 MB；单一维护者）。钉 v1.7.3 而不是 v1.8.0：后者声明
      `go 1.25`，会把 LANG-001 的 1.24 底线顶走
- [x] **不用 `raft-boltdb`**（LANG-023） — 实测它把已停止维护的
      `github.com/boltdb/bolt` 与在用的 `go.etcd.io/bbolt` 一起拉进构建图，
      而 ARCH-065 的意义就是"引擎只有一个"。改为自己实现那两个纯机械的接口
      （`internal/raftstore`，264 行）：按序号存取、按区间删、四个标量读写，
      没有共识语义。日志键 8 字节**大端**（字节序必须等于序号序，小端下截断
      会删错区间，而用例都在 0..255 之内时碰不到——已按规矩改坏确认会红）
- [x] 实测的依赖代价（LANG-019 要的那份说明） — 直接依赖 2 → 3，间接 1 → 10，
      二进制 14,640,482 → 15,248,994 字节（+608 KB，+4.2%），无 CGO，
      `go` 指令仍是 1.24.0
- [x] 装配层（CLU-096、CLU-100） — `internal/cluster/raftgroup.go` 做装配与
      边界翻译，`tlsnode.go` 把共用的那个 TLS 监听适配成库要的 StreamLayer：
      连接第一个字节 `R` 给共识库、`O` 给本项目自己的请求（写入转发、mesh、
      Admin 扇出）。一个端口一套证书不变（CLU-076），CommonName 两个方向都查
- [x] seam 换成推模型（CLU-097） — `meta.Group` 从两个方法减到一个，
      `Applied()` 删掉；已提交日志由 `ApplyCommitted(index, data)` 推进来。
      revision 取 raft 日志序号，判据从"恰好加一"放宽成**严格递增**（成员
      变更与当选 no-op 也占序号）；成员变更的占位 Nop 随之删掉
- [x] 快照与重建（CLU-098、CLU-099） — 快照是「版本字节 + 8 字节 revision +
      冷层整库流」，恢复侧换冷层（`store.SwapKV`，顺序是临时文件→关库→改名→
      **fsync 目录**→重开）再经 `registry.HydrateHot` 从冷层重建热视图，
      只改热视图、不写冷层也不提日志。启动时的 `registry.Restore` 只在单机
      走（第 6 条缺陷的修复）
- [x] 一处 `-race` 抓到的真并发缺陷 — `hraft.NewRaft` 在**返回之前**就起了
      协程并开始拨号，而拨号要反查成员；装配协程那边的 `g.group = group`
      与它们并发。改成 `atomic.Pointer`
- [x] 验收加杀 leader（TST-147、API-128） — 成员接口给出当前 `leader`，
      脚本据此查出要杀谁；杀掉之后等新 leader、从存活节点写入、确认复制到
      全部存活节点。`make cluster-test` 全绿（含围栏、成员变更、跨节点投递、
      影子）。顺带把"跨节点立刻生效"的断言改成允许**一次复制往返**：零窗口
      是旧实现同步复制的副作用，PRD 本来承诺的是 `max_view_staleness`
- [x] 门禁 — `make gate` 全绿（整体覆盖率 85.2%，严格档 96.9–98.0%），
      `tests/device-sdk/run.sh` 18/18（真实 AWS IoT Device SDK），
      `make cluster-test` 全绿
- [x] 补上缺失的内存基线 — `docs/baseline/memory.json` 此前**不在树里**，
      于是三条内存用例一直以"读不到基线"失败。按实测值记录
      （每设备 188 字节、每订阅 185 字节、每初始连接 5416 字节，darwin/arm64、
      go1.24.4），见 `docs/baseline/README.md`
- [~] **`internal/server/cluster.go` 有约 400 行是重建的** — 换接线时一次
      错误的编辑（用两个注释锚点之间的切片替换 `buildMetaStore`，而第二个
      锚点在四百行之后）把中间的十个函数一起删掉了；仓库当时没有任何 commit，
      文件也没有备份。受影响的是：复制组 TLS 材料加载、影子跨节点
      （`buildShadowStore`、`applyShadowCommand`）、mesh 分发与通告
      （`onMesh`、`runGossip`）、会话围栏广播（`broadcastTakeover`、
      `runTakeovers`）、Admin 扇出（`runLocalQuery`、`fanoutConns`）、
      成员变更三个方法。依据调用点签名、`internal/cluster` 的接口、现存测试
      与 `docs/prd/03-cluster.md` 重写，`make gate` 与 `make cluster-test`
      全绿（含围栏、扇出、跨节点投递、影子的真三进程验收），但**措辞与细节
      可能与原实现有出入**，文件里有一段注释标明了这件事。下一次改到这几处
      时值得对着 PRD 再读一遍
- [ ] 严格的"两次成员变更不得同时在途" — 旧实现自己挡（`ErrConfInFlight`）。
      hashicorp/raft 把配置变更串行化在自己的通道上，第二次是排队而不是报错，
      所以那个错误基本不再出现。管理面的 503 分类保留着，但没有用例能触发它

### 跨节点共享订阅组与通告回收（2026-10-31）

- [x] 共享订阅组跨节点（MQTT-096、MQTT-116、MQTT-117） — 各节点周期性通告
      自己在每组里的**在线成员数**（`MeshPayload.Shares`，全量快照，与兴趣
      通告同一条通道），发布侧按「本地在线成员 → 有在线成员的远端节点 →
      排队或丢弃」选取；选中远端时帧带上 `Share`/`Filter` 转过去，接收侧
      只在本地成员里选一个投、不再跨节点选取（否则两个各自有成员的节点
      会把同一条消息来回推，而组内只投一个，弹一次语义就破了）。
      只传计数不传 clientId：投给组里哪一个成员由承载它的节点决定。
      修的缺陷是：订阅者全在别的节点上时，消息在发布节点被当成"组里没有
      可投的成员"丢掉，而发布者看不出任何异常——PUBACK 照常返回，因为
      本地订阅者确实都投过了。五条单元用例 + 三进程验收（订阅者在 b、
      发布在 a，消息投到 b）；按规矩把"只有远端成员的组"那段摘掉确认会红
- [x] 通告回收（CLU-101） — 节点被移出成员列表后，其余节点丢掉它的兴趣
      过滤器、设备归属与组成员数。此前**没有任何地方调用过 `Forget`**，
      而不丢的三个后果都不报错：往不在了的节点转发（看起来像网络抖动）、
      它承载的设备的消息被转过去后消失、共享订阅组里轮到它的消息没人补投。
      判据取 raft 的成员列表而不是"最近有没有收到通告"：后者会把一次网络
      抖动当成节点离开
- [x] 零窗口 epoch 栅栏的结论（CLU-023 至 CLU-025） — **不在当前架构下做**，
      理由写进 `03-cluster.md` 的实现期补充：零窗口互斥要么在连接路径上等
      一次共识（契约 05 禁止，阶段 B 已为此否掉"所有权进日志"），要么给每个
      clientId 发租约、由持租约者独占接管——而那需要按 clientId 分片的租约
      持有者，也就是 CLU-008 的分区组。所以它与多组是同一件事的两面，
      属于 v0.4 的那一步，不是一条可以单独补上的功能。当前保证是最终一致
      （窗口一次 mesh 往返）+ 旧连接被驱逐后无法再写回会话状态（epoch 围栏）

### 部署清单重做与一个真缺陷（2026-10-31）

`deploy/` 改成按「单节点 / 集群」两层分：`standalone/{docker,compose}`、
`cluster/{compose,k8s}`，`Dockerfile` 提到 `deploy/` 根下（四种方式共用）。
新增的是单节点 docker-compose——此前单机只有一串裸 `docker run`。
文档按「共通内容只写一处」重排：多数派算术、能力与边界表、两个一次性决定
（`pki.server_hosts`，CA 口令那一项随 AUTH-092 取消）此前在四份 README 里各写一遍，现在各自只有
一个出处，叶子目录只留命令。

- [x] 四份清单的 compose/YAML 都实跑或实解析过；镜像按新路径构建通过，
      单节点 compose 起到 `/readyz` 200、控制台在 `/`、管理面可用
- [x] 顺带修掉三处文档与实现不符：旧 `docker/README.md` 写控制台在
      `/console/`（实际在 `/`，`console.base_path` 默认 `/`；之所以一直
      没人发现，是 SPA 的通配回落让 `/console/` 也返回 200 HTML）、
      集群能力表里「跨节点共享订阅组 没有」已过期（MQTT-096/116/117 已落地）、
      表里缺「保留消息不跨节点」这条真实边界
- [x] **REG-119**：启动时控制面的重建必须先于文件化注册表的导入。
      实测按文档走完单机流程（`init` → `serve` → `cert issue` → 重启）
      节点进入崩溃重启循环，报「策略 "device-scoped" 不存在」而那份策略
      就在冷层里。根因是 `Prepare` 把导入排在 `Restore` 之前，而写入前的
      校验读的是「冷层 + 热视图」的交集（与 CLU-072 同一类）。
      回归用例 **TST-148**（`TestCLIIssuedCertImportsOnLaterStart`）已验证
      把顺序改回去就会红，而既有的幂等性用例（TST-111）照样绿——它在第一次
      启动之前就签好了证书，导入落在空冷层上，那一次顺序反着也能过

### k8s 清单首次真集群验证与一个真缺陷（2026-10-31）

在 Docker Desktop 的单节点 Kubernetes（v1.34.1）上把 `deploy/k8s/`
实跑了一遍。

- [x] 已验证：`prepare.sh` 出证书与四个 Secret、`kubectl apply -f .` 的顺序、
      PVC 绑定与 fsGroup 权限、initContainer 的 init 与设备 CA 分发、
      `subPathExpr` 让每个 Pod 取到**自己**那张复制证书（CommonName 等于
      Pod 名，实测核对过三张）、按序号算 bootstrap/join 与三个环境变量、
      三节点经 headless Service 选出同一个 leader（`quorum: 2`、成员视图一致）、
      跟随者写入转发（204）、三节点读回同一个 `metaRevision`、
      **强杀 leader 后约 8 秒选出新 leader 且写入照常**
- [~] 跨故障域那一半**未验**：单节点上 `requiredDuringScheduling` 反亲和
      让另两个 Pod 永远 Pending（设计意图，不是缺陷），验证是摘掉反亲和跑的。
      真实多节点的调度分散、`kubectl drain` 与 PDB、滚动升级仍未验
- [x] **CLU-102**：复制层拨号把对端证书按 `localhost` 做主机名校验。
      注释写的是「按 CommonName 认身份，不按主机名」，但 `ServerName =
      "localhost"` 并不关闭 Go 的默认主机名校验——于是每张节点证书的 SAN
      里都必须含 `localhost`，而这条隐含要求没写在任何需求里。k8s 的复制
      证书只含 Pod 的 DNS 名，于是 requestVote 的 TLS 握手全部失败，三个
      Pod 一致地报「选举未完成或对端不可达」——指向网络，而 TCP、DNS、
      证书、CommonName 全是对的。只有把复制组日志调到 DEBUG 才看得见真因。
      修法是 `InsecureSkipVerify` 加**自己建链**（少了那一步，任何自签
      证书都能冒充节点，正是 CLU-068 要防的）
- [x] **CLU-103**：三处证书装置（`tests/cluster/run.sh`、
      `deploy/cluster/compose/gen-certs.sh`、包内 `writeNodeFiles`）当时都签了
      `DNS:localhost`，与实现共享同一个假设，所以三节点验收一路绿。
      验收脚本的 SAN 已改成只含节点 ID（而它拨号用 127.0.0.1），
      注释里那句「拨号侧以 localhost 做主机名校验」是把缺陷记成了需求，一并删掉
      —— **2026-11-01 补**：当时只改了验收脚本，两份部署清单漏了，
      而条目写成了「三处」。`gen-certs.sh` 的 SAN 已从
      `DNS:${id}, DNS:localhost, IP:127.0.0.1` 收成只有 `DNS:${id}`；
      `k8s/prepare.sh` 收成只有 `DNS:<Pod 名>`（拨号用的是
      `<Pod 名>.openiotd-peers`，刻意对不上）。三处注释里复述那条错规则的
      句子（含 `deploy/k8s/README.md`、`node-*.yaml` 与
      `examples/openiotd.yaml`）一并改掉
- [x] **TST-149** 回归用例两条，都验过能证伪：退回旧实现时
      `TestTLSPeerCertNeedsNoLocalhostSAN` 报「15s 内没有选出 leader」
      （正是真集群上的症状）；删掉链校验时
      `TestTLSPeerCertFromOtherCAIsRejected` 报红
- [x] 改完重跑 `make cluster-test` 全过（含杀 leader）

### init 的幂等执行（2026-10-31）

起因是一个提问：单节点非要先跑一次 `init` 吗。答案分两半——`serve`
不自动初始化（CLU-055 不变），但使用者不该为此多敲一条命令。

- [x] **CLU-104**：`init --if-needed`，已做过的部分跳过、整体成功退出；
      「PKI 已存在」改为可判别的哨兵 `server.ErrPKIExists`（靠匹配错误
      文本去分辨「已做过」与「真失败」，文案一漂移编排就会吞掉真失败）
- [x] **CLU-105**：三份清单里那段 `if [ -f manifest.json ]` 的 shell 守卫
      全部删掉。它判的是身份文件在不在就跳过**全部**步骤，于是一个只建到
      一半的目录（上一次在签服务端证书那步中断）永远补不齐；而同一段守卫手工重复
      三遍、没有任何测试覆盖
- [x] **TST-150** 三条用例：反复执行不重新生成签发 CA、不带开关仍然失败、
      补齐半初始化的目录
- [x] 单机 compose 的 init 服务从「entrypoint 覆盖 + 5 行内联 shell」变成
      一行 `command`；实跑过空卷首次 `up` 与已初始化重复 `up`（第二次只
      打一行「数据目录已就绪（无需改动）」，不再把整屏「下一步」重打）

### 部署清单的审核（2026-11-01）

逐条核对 `deploy/` 的七份 README 与清单，逐条对照代码核实。多数是文档
与注释的失准（已改），清单本身只有一处真缺陷（CLU-106），另带出一处
命令行的空操作（只改了输出，根因未修）。

- [x] **CLU-106**：`deploy/cluster/compose` 的 init 服务不挂配置，于是
      `node-*.yaml` 里那张含三个服务名的 `pki.server_hosts` 从未生效——
      签出来的 SAN 是默认的 `localhost`/`127.0.0.1`，设备按 `node-b:8883`
      连就报主机名不匹配，而握手失败无指标无日志。新增只含 `pki` 段的
      `init-pki.yaml` 挂给 init（不能直接挂 `node-a.yaml`：它的
      `mode: bootstrap` 会让第二次 `up` 撞上 CLU-031 的身份冲突，
      `--if-needed` 吞不了），`node-*.yaml` 的 `server_hosts` 相应删掉。
      k8s 那边这张表本来就不生效（设备 CA 与服务端证书来自
      `prepare.sh` 建的 Secret），ConfigMap 里改成写明「要加域名改
      `EXTRA_HOSTS`」
- [x] 另外两类失准：`Dockerfile` 的注释说「不设默认 CMD 为 serve」而下一行
      就是 `CMD ["serve"]`，依赖枚举还停在换 raft 之前（LANG-014）；
      `deploy/README.md` 把 `cert revoke` 与 `admin token --rotate` 列成
      四种方式通用的运维命令，而前者在证书进了控制面之后连重启也不生效
      （`importFileRegistry` 跳过已存在的指纹），后者按节点、只在启动时
      解析，k8s 下还会被 initContainer 从 Secret 复制回去
- [x] **`openiotd cert revoke` 曾经是空操作，已修（PKI-114，2026-11-28）**：
      运行期的 CLI 写操作改走管理面，文件化注册表退回「首次启动前的预置」，
      收口记在本文件第 9 节与 CLAUDE.md 第 6 节第 26 条。下面是当时的原文，
      留着是因为它说清了这类缺口的形状——它改的是文件化注册表，
      而 `server.importFileRegistry` 只补「控制面里还没有的指纹」——证书一旦
      进了控制面（节点起过一次就进了），这个 `REVOKED` 永远不会被采纳，
      **重启也不会**，而命令与节点都不报错。这次只把命令的输出改成说真话
      （指向管理面 `PUT /certificates/<指纹>/status`），真正的修法有两条：
      让导入比对状态而不是只看存在性，或者干脆让 `cert revoke` 在检测到
      控制面已有该指纹时拒绝执行。按 PKI-030 的要求，前者仍不满足「即时
      断连」，所以后者更诚实。**这是一处与 UI 无关的「后端做完、命令行
      没跟上」**，和仓库里那类接线缺口同一个形状
- [x] 集群侧原先没有任何备份与恢复的说明（单机侧有，属同类不补就是双标）。
      补在 `deploy/k8s/README.md`，并写明「单独恢复一个节点起不来」
      （成员列表在 raft 状态里，一个成员凑不出多数派，而成员变更本身也要
      多数派）与「这条路径没有验收覆盖」

### 容量侧的三处修正（2026-11-18）

起因是一次「能不能支撑百万并发」的评估。结论本身是不能——单节点的规划
容量是 10 到 50 万（LANG-009、NFR-001），百万是集群数字——但评估过程里
翻出三处与规划容量**本身**冲突的东西：两处是「配了也没用」，一处是真缺陷。

- [x] 全部配额可经配置按名字覆盖（QTA-109、QTA-110） — 新增 `quota:` 小节。
      此前 `quota.NewLocal` 的 `Overrides` 从装配处一路没传过，于是
      `connections` 的 50 万在部署里等同编译期常量。未知名字拒绝启动，
      错误指向字段并列出可用名字
- [x] 会话落盘改走合并提交（MQTT-118） — `SessionStore` 的 `Save` 与
      `Delete` 由 `sync=true` 改为 `false`。持久性不变（`Batch` 返回前仍
      fsync），而它在 CONNECT 路径上：实测从 191–328 次/秒抬到 27268 次/秒。
      这条决定 NFR-033（重启后 30 秒内恢复接受连接）在大规模下成不成立
- [x] 写出池的就绪队列不再丢唤醒（MQTT-120） — 有界通道换成侵入式链表。
      旧实现队列满就退回入队标记而没有人重试，实测 3000 条连接里 1439 条
      被刷出、1561 条的唤醒永久丢失。回归用例先改坏实现确认会红（TST-151）
- [x] 写出池协程数按核数自适应且可配（MQTT-119、MQTT-121） — 固定 4 改为
      `GOMAXPROCS × 2`（下限 8），并新增 `broker:` 小节（协程数、出站队列
      深度、读缓冲、写出合并上限、刷写超时），零值取默认值
- [x] 装配期用例覆盖「配了真生效」（TST-152） — 真起节点后从 `Limiter.Limit`
      与 `Stats().Writer.Workers` 反查

同一轮评估里**没有**动的两处，留在这里备查：

- [x] `Broker.HoldsThing` 在集群下是发布热路径上的 O(连接数) 扫描 —
      它被接成 `GossipLocator.Local`，每条设备域消息都要遍历一遍 `byClient`，
      抢的还是 CONNECT 登记用的那把锁。要的是一张 `byThing` 索引（照
      `byCert` 的形状做）。已改为计数索引，同 clientId 接管和旧连接延迟清理
      也有回归覆盖；`LocalThings()` 同时不再扫描 `byClient` 和构建去重 map。
      后续又把 client / thing / cert 三类索引都拆成 256 分片（MQTT-129），
      无关设备的建连与断连不再争抢同一把 broker 全局锁
- [x] 每连接内存实测约 40 KB，正压在 NFR-023 的「低于 40 KB」线上 —
      仓库用例的初始堆基线已从 13096 字节降到 5416 字节：读缓冲从
      4 KiB 降到 1 KiB，编码/写出缓冲改成首次使用时分配。另外旧基线量到 16204 条空闲 TLS 连接
      （每条一个读协程、4 KB 读缓冲）的服务端 RSS 增量是 31.4 KB/连接。
      两者在读缓冲上重叠。这条不是缺陷，是 NFR-002（TLS 终结外移）的理由


### 容器入口的可选自动初始化（2026-11-19）

起因是一次对比：`docker run emqx/emqx` 一条命令就能用，而这里要两条。
拆开看，差距的大头是本质的——EMQX 默认不验设备身份（无认证器即全放行），
所以它没有任何需要在第一个设备连上来之前生成的材料；而这里设备身份就是
X.509，CA 必须先存在。但「裸 `docker run` 要两条命令」这一半不是本质的：
带编排的三份清单早就把 init 做成了前置步骤（CLU-104、CLU-105），只有裸
命令那条路径没人替它记住。

- [x] **NFR-105**：镜像入口改为 `deploy/docker-entrypoint.sh`，
      `OPENIOTD_AUTO_INIT=1`（或 `true`）时在 serve 之前补一次
      `init --if-needed`，**默认关闭**。只对 `serve` 子命令生效——一条
      `config print` 不该顺手建出数据目录；显式的 `init` 子命令走透传，
      不会被执行两遍
- [x] `serve` 本身的脾气不变（CLU-055 与 NFR-101 都没有放宽）：自动初始化
      只在镜像入口这一层，所以它不是配置键，`config env` 列不出它，用二进制
      直接跑时也不存在。这是把它放进 shell 而不是放进 `runServe` 的全部理由
- [x] 代价写进文档（`deploy/README.md` 为主，叶子目录只做交叉引用）：
      打开它之后**卷挂错路径不再报错**，而是静默初始化出一个空节点，于是
      原有设备全部认证失败——正是 CLU-055 要防的那个症状
- [x] 单机 compose 收成一个服务（同日追加，NFR-105 修订 NFR-101 的措辞） —
      `OPENIOTD_AUTO_INIT=1` 写进清单，一次性 init 服务、`depends_on` 与
      `x-node` 锚点一并去掉（锚点是给「两处要一模一样」用的，只剩一处就
      直接写）。**先想清楚了才改**：那个 init 服务也是每次 `up` 无条件跑
      一遍 `init --if-needed`，所以「卷是空的就静默初始化」两种写法完全
      等价，收成一个服务没有变危险——第一版文档里「compose 里 init 是看得见
      的服务，比那个开关好」把可见性说成了安全性，一并改掉。真正的分界是谁
      掌握数据卷：清单里卷与服务在同一份文件里，而裸 `docker run` 的 `-v`
      由敲命令的人现写，所以那条路径上生产仍写两步。代价是另两件小事：init
      输出混进节点日志、init 失败时按 restart 策略重试而不是干净失败一次
- [x] 集群两份清单保持单列 init（NFR-103） — 那一步不只是建目录，还要把
      第一个节点的设备 CA 分发给其余节点，没有「每个节点自己做一遍」的版本。
      铁律 2 里写明了设这个变量的后果；k8s 主容器覆盖了镜像入口，变量在
      那里本就不起作用
- [x] 实跑新清单：空卷首次 `up` 一个服务起到 `/readyz` 200、重复 `up` 与
      `restart` 只打一行「无需改动」、`compose exec … admin token` 照旧、
      `docker compose config` 通过
- [x] **TST-154** 用桩跑真脚本的七条分支用例加一条「init 失败不继续」，三条证伪都确认过会红：
      去掉开关判断（「默认不自动初始化」等三条报红）、把 `set -e` 改成
      `set +e`（init 失败后仍去调 serve）、init 不透传 `"$@"`（少了
      `--config`，而服务端证书的 SAN 只在那一次签出）
- [x] 发布流水线的冒烟加一条单命令路径：桩验不了「真镜像里 chmod 对不对、
      PATH 上找不找得到 openiotd」。判据取「PKI 已生成」而不是「数据目录已
      初始化」——后者在跳过分支里也会打，一个残留的卷会让它照样通过
- [x] 本机实跑四种情形：空卷一条命令起得来（`/readyz` 绿、日志里有 init 的
      输出）、同一个卷再起只打一行「无需改动」、不设变量时空卷上仍然明确
      报错并提示先 init、`admin token` 这类子命令照旧透传

没有动的两处，留在这里备查：

- [ ] 入口脚本的那行「以上为自动初始化的输出」是在纠正 init 的输出，不是
      在修它 — `init` 成功时打的那屏「下一步」里第 2 步是「启动节点」，
      而自动初始化这条路径上紧接着就启动了。真修法是让 init 知道自己是被
      编排调用的（加一个 `--quiet` 或按 TTY 判断），但那会动 Go 侧的输出
      契约，不值当为一行读法去改
- [ ] 集群侧没有等价的简化 — 那边的 init 还要把设备 CA 分发给其余节点
      （NFR-103），自动化它不等于省掉一步，而是把一个必须做对的决定藏起来。
      真能缩的是给 k8s 出一份 Helm chart，把 `prepare.sh` 与 initContainer
      包进去，而不是去掉证书预置

### 保留消息跨节点（2026-11-19，阶段 1）

起因是与 rmqtt 的对照：它的 retained 在集群里是通的。查到源码级之后结论
是「它的程度比预想的低一档」——没有版本/时间戳、收端**无条件覆盖**
（`storage.rs` 里原话是 unconditionally inserts or removes）、没有墓碑、
没有对账，真要一致就换 redis 后端当单一真相源。那条路这里走不通
（LANG-019 的依赖纪律），所以判据得自己立。

- [x] **MQTT-123**：`router.Version` 从 `uint64` 计数器改成 Lamport 戳
      `(Counter, Node)`，按字典序比较。**这一条先撞了 ARCH-033**：契约 10
      明文禁止按时间戳判覆盖，而第一版设计提的正是 `(unixMs, nodeID)`，
      它的失效模式恰好就是那条契约写下的理由（时钟偏斜 → 偶发的旧覆盖新）。
      改用逻辑时钟后三件事同时成立：同节点同毫秒连发后一条赢、两节点并发
      写同一主题各节点收敛到同一个胜者、重启后由 `SeedVersion` 抬起
- [x] **MQTT-124**：清除留墓碑，TTL 一小时。顺带修掉一个单机碰不到的坑
      ——原实现"本地没有记录就不比版本"，于是删除之后一条迟到的旧负载会被
      当成新消息接受
- [x] **MQTT-122**：`MeshPayload.Retained` 事件广播（不进共识，retained 在
      消息热路径上而单组写入是每秒数千），收端走 `Apply` 不再转发回去
- [x] **CLU-108**：新对端出现时发全量 dump（含墓碑），由通告循环 diff
      `Peers()` 驱动——mesh 没有"对端已连上"回调。两端各自 diff，所以 dump
      天然双向，顺带把刚重启、计数器落后的节点抬上来
- [x] **CLU-107**：raft 快照安装之后重载内存 retained。这个不一致**在这次
      改动之前就存在**（整库替换 + `LoadInto` 只在启动时跑），只是 retained
      不跨节点所以没人看得见
- [x] **MQTT-126**：`retained_broadcast_dropped` 指标；`Len`/`Count` 都不计
      墓碑（否则界面上像保留消息泄漏）
- [x] 顺带：`Sweep` 此前**全仓库没有调用方**，过期的 retained 虽然读侧看不见
      内存却一直占着。墓碑让这件事从"内存慢慢长"变成"一定会长"，所以补了
      `runRetainedSweep`（五分钟一次，单机与集群都跑）
- [x] **TST-155**：收敛不变量（两个真 `RetainedStore` 接在真转换函数两头，
      投递刻意乱序并重复，固定种子集）。三条证伪都确认会红：去掉版本比较、
      去掉节点平手判据（报错正是"同计数器各留自己那条"）、init 失败那条另算。
      **但它钉不住墓碑**——缺墓碑时两个节点的反应是对称的（都复活），集合
      仍然相同。这一条写进了用例注释，免得后人以为它覆盖了
- [x] **TST-157**：墓碑三条（防复活、对读侧不可见但进 dump、TTL 才回收）
      加平手判据与冻结时钟下的单调性，证伪全部确认
- [x] **TST-156**：`tests/cluster/run.sh` 加两段。实跑时被杀的 leader 恰好
      是发布者 a，于是「杀掉 leader 之后 b 上仍有那条 retained」拿到了最强
      的那个形态。清除那段起初红在 `retained_rate_per_topic`（每主题每秒 1
      次，QTA-042）——用例的问题，不是实现的问题，补了一行等待并写明理由
- [x] `make gate` 全绿（整体覆盖率 85.4%），`make cluster-test` 全绿

剩下的边界都写进了 MQTT-125 与能力表，没有藏：

- [ ] **稳态丢一条广播没有自愈** — 队列满或发送失败且该主题此后不再发布时，
      那个节点会一直缺这一条。补法是按主题前缀分桶的 digest 对账（阶段 2），
      难点是桶划分与桶哈希的稳定性，以及一条"能发现人为造出来的偏离"的用例
- [ ] **生效窗口不是零，而且阶段 2 也不会变成零** — 要零窗口只有进共识或在
      SUBSCRIBE 路径上按需扇出拉取，两条都不在计划内
- [ ] 每节点全量 retained 的容量项（`topic.Limits` 是本地的，N 节点 N 份内存）
      随阶段 2 一起补
- [ ] 控制台的 MQTT 测试客户端订阅时**不下发 retained**（`RetainedFor` 只在
      设备的 SUBSCRIBE 路径上调用），所以集群验收改用兼容面的
      `GetRetainedMessage` 判定。这是控制台与设备两条路径的一处既有不一致，
      与本轮无关，但查的时候发现了

### 离线队列的上限（2026-11-19）

起因是回答"会话这块已经实现到什么程度"时读 `enqueueOffline`：它无条件
`append` 再 `Save`，而配额表里**没有**这一项，PRD 里也没有这条需求。

- [x] **QTA-111**：`queued_messages_per_session`，默认 100（对齐 AWS 的
      「每持久会话排队消息数」）。判定用 `Within` 做纯上限比较而不是 Count 型的
      `Acquire`/`Release`——队列长度本来就在会话状态里，没有计数状态就没有漏
      归还的可能（订阅额度那一处正是这么漏过的）
- [x] **MQTT-127**：满了丢**新到的那条**，不挤掉最旧的。这样设备重连后收到的
      是已发布序列的一个**前缀**，不会出现「收到第 1、3、4 条」这种空洞——
      而 QoS 1 的使用者通常按顺序处理，空洞比缺尾更难发现。发布本身不因此失败
- [x] **TST-158**：两条判据缺一不可（补投条数等于上限、补投的是最早那几条），
      外加断言配额拒绝计数。**这条用例在没有上限的实现上会一直通过**，除了
      那两条判据——所以判据不能只写"补投了消息"
- [x] 丢弃由 `quota_rejected_total{quota="queued_messages_per_session"}` 暴露，
      配额表里新增项自动获得配置覆盖与拒绝计数，不用另接线
- [x] `make gate` 全绿

顺带记下来的两件事：

- [ ] 入队仍是「读整块 → append → 写整块」，所以每条消息的写入与队列长度成正比
      （上限 100 之后它有界了，但没消失）。真正的增量化要把队列从 `State` 这个
      整块 blob 里拆出来——而**分区组本来就需要这一步**，所以留给那一轮一起做
- [ ] 过期会话的回收只在启动时跑一次（`sessions.Expire`），运行期间过期的会话
      记录与它的队列留在盘上直到下次重启。与本轮无关，但是同一类慢性问题

### 换共识库到 dragonboat（2026-11-19 起，进行中）

决定见 LANG-014 的第二次修订与 CLU-002。动工前先做了可行性验证，三条结论：

- [x] **传输层可插** — `Expert.TransportFactory` 的 `Create(cfg, MessageHandler, ChunkHandler) ITransport`，
      `ITransport` 只有 5 个方法（`Name`/`Start`/`Close`/`GetConnection`/`GetSnapshotConnection`），
      `IConnection` 两个（`SendMessageBatch`/`Close`）。地址格式由调用方定（`Validate(string)`）。
      **于是「一个端口一套证书、按首字节分流、CN 认身份」保得住**——这是动工前最该问的那个问题，
      因为它要是不成立，丢掉的是写进四份部署文档的产品属性，那比换库本身大
- [x] **状态机对得上** — `IOnDiskStateMachine` 是 `Open`/`Update([]Entry)`/`Lookup`/`Sync`/
      `PrepareSnapshot`/`SaveSnapshot(io.Writer)`，与现有的 `ApplyCommitted`/`SnapshotTo`/`RestoreFrom`
      一一对应，bbolt 的 `Tx.WriteTo` 直接就是流式快照。CLU-003 本来就是照这个接口写的
- [x] **Pebble 换不掉** — 日志存储可换（自带 `tan`），但 VFS 层建在 `pebble/vfs` 上；
      实测用 `tan` 仍链进 25 个 pebble 包，二进制反而大 0.17 MB。ARCH-065 里那条
      「随 dragonboat 进来的 Pebble 单独检查」的隔离规则要启用

两处必须先定、不能边写边想的决策（第一处已落地）：

- [x] **节点身份的映射**（已完成）：`cluster.replication.replicas` 显式写下
      节点 ID 到 `uint64` 副本号的映射，键集合须与 `peers` 完全相同、号互不相同、
      不得为 0，三条都在启动时拦——它们在运行时的症状都不指向这张表（撞号的
      表现是日志复制错乱，而日志里看不出跟节点 ID 有关系）。
      **暂时允许缺省**：当前共识库按字符串节点 ID 认成员，用不到副本号；换库那一步
      改成必填。这个"暂时"的期限写在 `validate.go` 的那段注释里，不只记在这里
- [x] **不可原地升级**：项目尚未发布，没有既有集群要照顾（2026-11-19 决定），
      因此不做过渡脚本，也不必在发布说明里写升级路径。数据目录的布局变化
      （raft 日志从本项目实现在 bbolt 上改为 dragonboat 自带的 LogDB）直接生效
- [x] **复制地址从此必须跨重启稳定**（实测）：dragonboat 把 RaftAddress 记进
      数据目录，换了地址再打开直接报 `not the owner of the data directory`。
      k8s 清单用 Pod 的稳定 DNS 名、compose 用服务名，两者都满足；但"改一下
      `cluster.replication.addr` 再重启"从此是起不来的操作，而不是改了就生效。
      换库落地时要写进 `deploy/k8s/README.md` 的铁律那一节
- [x] **`IOnDiskStateMachine` 适配器**（`internal/cluster/dragonmachine.go`）：
      `Open` 回报冷层里的 applied index，`Update` 在返回前把状态与 index 一起
      落盘（选的是 dragonboat 契约里的第一种做法，代价是吞吐、换到的是重启后
      重放最少），`SaveSnapshot` 直接接现有的流式快照。判据是
      `TestOnDiskMachineHonoursPersistedIndex`：真 NodeHost 重启后不重放已应用的
      日志、新提交照样到达且序号严格递增。证伪确认——把 `Open` 改成报 0，
      冷层里立刻出现 `[a b REPLAY:a REPLAY:b c]`，这正是 P1 存在的理由

分阶段（每一阶段自身可验证，不留半截状态）：

- [x] 阶段 1a：自定义 `ITransport`（`internal/cluster/dragontransport.go`）。帧格式是
      四字节大端长度加负载——自定义传输意味着两端都是我们的，不必与任何既有协议兼容。
      两条流（报文 / 快照分片）按 `markRaft` 之后的第二个字节分开：快照又大又慢，
      与心跳挤在一条流上会让选举超时。**判据是两个真的 NodeHost 在它上面选出 leader
      并把一条提案复制过去**（`TestDragonboatRunsOverOurTransport`，2.6 秒跑完）。
      两条证伪都确认会红：去掉长度前缀、入站连接不接管，都卡在"20 秒内没有选出 leader"
- [x] 阶段 1b：依赖进 go.mod（直接依赖 3 → 4，间接 9 → 43），并补上 contractcheck 的
      `github.com/lni/` 隔离规则。**加完依赖之后 contractcheck 原本照样通过**——规则表里
      没有它，正是 ARCH-070 写下的那个形状：机制有测试不等于规则表写对了。补完规则后
      故意在 `internal/server` 里 import 了一次，确认它真的会拦
- [x] 阶段 1c：`TLSGroup.intake` 的 `markRaft` 分支在登记了 dragon 传输层时改交给它，
      拨号侧经 `dialRaftConn` 复用同一条路径（按 CommonName 认身份、自己建链、写分流标记）
      ——**不把校验逻辑复制一份**，CLU-102 那一轮的教训正是"三处证书装置各自演进"。
      判据是 `TestDragonboatOverTheTLSMux`：两个 NodeHost 跑在真 TLS 监听加首字节分流上
      选出 leader 并复制提案；把分流改回 streamLayer 即红。
      两条路径**并存**：不登记 dragon 传输层就还是 hashicorp/raft 那条，所以树随时可发布
- [ ] 阶段 2：`raftgroup.go` 换成 `NodeHost` + `IOnDiskStateMachine`，身份映射接上，
      `internal/raftstore` 退场；contractcheck 的隔离规则从 hashicorp/raft 改为 dragonboat
      并启用 Pebble 那一条

  **动工前查出两处前置改动，它们不在 `cluster` 包里**（2026-11-19）。两种库的
  恢复模型是相反的，中间这条链不接上就是静默丢数据：

  - [x] **P1：applied index 必须随冷层一起落盘**（CLU-109，已完成）。 现在 `View.rev` 是内存里的
        `atomic.Uint64`，重启后靠 hashicorp/raft 重放整条日志重建；而
        `IOnDiskStateMachine` 的契约相反——它向 `Open()` 要 applied index，并且
        **不再重放早于该序号的日志**（那些日志会被快照压缩掉）。报 0 的后果
        不是慢，是丢数据。
        写入顺序必须是「先写 records（sync），再写 revision 键（sync）」：崩在
        中间时 revision 偏旧，那一条会被重放一遍，而冷层写入是幂等的；反过来
        写则是 revision 偏新、记录没落盘，那一条永远不会被重放。
        revision 键由装配层注入（`meta` 不认识冷层的前缀方案，ARCH-065）。
        代价是每条命令多一次 fsync——控制面本来就是 sync 写，可接受。
  - [x] **P2：启动时用 `HydrateHot` 从冷层重建热视图**（CLU-110，已完成）。
        现在 `Hydrate` 只接在**装快照**那条路径上（`ReplicatedOptions.Hydrate`），
        普通重启的热视图是重放日志一条条建出来的。P1 之后日志不再重放，
        热视图就会是空的——两条改动必须一起上，单独上 P1 等于把控制面清空。
        这一条**不换库也值得做**：它让重启时间与冷层大小成正比，而不是与日志
        长度成正比，也解开了"热视图只因为日志被重放才存在"这层耦合。
        判据是「用 HydrateHot 建出来的视图与重放建出来的逐字段相同」（CLU-098
        已经要求它不走写入路径）。
  - [x] 实做时多查出一处：**只能在集群模式下启用**。单机的 revision 来自
        `SingleReplica` 的日志序号，而那个日志每次重启从 0 起——把盘上的值喂
        给它，新命令会拿到比视图当前值更小的序号，视图 revision 倒退，而就绪度
        与变更通知都按它判断
  - [x] **TST-159** 两条判据用例，证伪都确认过：关掉 applied index 落盘，第一条
        报「冷层里没有 applied index」；关掉启动时重建，既有的
        「日志恢复」用例（现为 `TestRestartKeepsEveryRecordKind`）报热视图里没有设备
        ——正是预测的那个形状「单独上 P1 等于把控制面清空」
  - [x] `make gate` 与 `make cluster-test`（含杀 leader）全绿
- [x] **`dragonGroup` 写好并测通**（`internal/cluster/dragongroup.go`，未接线）：
        十个方法与 `RaftGroup` 一一对应，上层不感知换了哪个实现（LANG-015）。
        几处对应关系值得记：`Barrier` 走 read index 而不是提一条空日志
        （后者会让"确认追平"这件事自己撑大日志）；`AppliedIndex` 取自状态机
        而不是库（它要与视图 revision 一致，CLU-059 比的就是它）；`Snapshot`
        把库的"两次快照之间没有新日志"当成成功而不是错误——调用方要的是
        "现在有一份快照"，而它已经有了。
        判据是 `TestDragonGroupSurface`（单节点走真共识：提案进日志、提交、
        经状态机），两条证伪确认：Lookup 不认 barrier 查询则 Barrier 报
        "读取不经状态机"；副本号反查接错则 LeaderID 为空
- [x] **引擎开关落地**：两个实现收敛到 `replicationGroup` 接口（十个方法，
        与原先 `RaftGroup` 的导出面完全相同，上层一行没改），`ListenTLS` 按
        `cluster.replication.engine` 选一个。**不做大爆炸切换**：在三进程验收把
        dragonboat 跑通之前就拆掉旧路，等于把唯一的退路也拆了，而共识层正是
        最不该没有退路的地方。这个开关是过渡性的——跑通之后它连同旧实现一起删，
        共识实现不该让部署方来选。
        判据是 `TestClusterModeWritesThroughTheLog`：单节点集群跑在 dragonboat 上，
        策略与设备经真的共识日志写入、热视图更新、revision 取自日志序号、
        applied index 照样落盘（换了实现 CLU-109 的规矩不变）
- [x] **阶段 2 收尾完成（2026-11-20）：hashicorp/raft 整条退场。**
        `ListenTLS` 只建 dragonboat 组；`internal/raftstore` 与 `raftgroup.go`
        删除；contractcheck 的 `github.com/hashicorp/` 规则收紧成**无豁免目录**
        （规则留着防它回来，跟着 raft 一起进来的日志库与编码库同理）；
        `replicas` 设为必填；三份清单与 `tests/cluster/run.sh` 补上。
        直接依赖回到 3 个（bbolt、yaml/v3、dragonboat），间接 38 个。
        **判据：`make cluster-test` 全套绿**——三个真进程、真 TLS、真故障，
        含杀 leader、成员增减、失去多数派。
  - [x] 收尾时查出并修掉三处真问题：
        （1）**加成员时 leader 不知道新节点的副本号**——它只写在新节点自己的
        配置里。API 加了 `replicaId`；让 leader 自己挑更糟：挑出来的号与新节点
        配的对不上，那时它会以另一个身份加入，症状是永远追不平。
        （2）**新节点拨不回 leader**：`idOf` 先查成员列表（要先入组才读得到）、
        再查静态 peers（新节点只有自己），于是入组与拨号互为前提。改成地址未知时
        **学习**对端身份——链校验照旧（CLU-068 不变），只是把 CommonName 记下来
        而不是先要求相等。
        （3）成员变更的验收把固定 `sleep 2` 改成轮询：实测新节点从启动到应用那几条
        ADD 要十几秒，固定值写短了偶发失败、写长了每次都慢。
  - [x] 日志落盘的两处断言不再钉具体文件名（Go 用例与验收脚本各一处）：
        日志的内部布局归共识库管，钉文件名等于把库的实现细节写进用例
- [x] 阶段 3：多组。会话按 `clientId` 哈希分到 8 条独立 raft 日志
      （`cluster.replication.session_shards`，CLU-111），与元数据组共用同一个
      NodeHost。副本因子等于节点数，所以**不做分放置**——读仍是本地读
      （契约 05 不许连接路径发 RPC，而"先问哪个节点有这个会话"恰好是一次
      RPC）。分片在这里只为并行写入。
      影子仍在元数据那条日志上，它的吞吐边界没变（见下面「现在的边界」）
- [x] 阶段 4：会话与离线队列进组内日志（CLU-111 至 CLU-117），即"完整会话
      保持"那件事。前置的离线队列增量化先做了：队列从 `State` 这个整块 blob
      里拆成一条消息一条记录（`store.PrefixQueued`）
  - [x] 离线队列加上限（QTA-111，每会话 100 条，满了丢新的）
  - [x] 入队序号在 apply 时由当前状态推出，不由提案方分配（CLU-115）——
        提案方分配会在并发入队时撞号，而撞号是静默覆盖，不报错
  - [x] epoch 围栏改在 apply 时判、结果经状态机返回值交回提案方（CLU-116）
  - [x] 过期清理按分片各提一条，各自只删自己拥有的键（CLU-114）——
        跨分片删会被另一个分片的快照复活
  - [x] 补发是"先读、再提案、再返回"，命令带"删到第 N 条"（CLU-117）
  - [x] 快照与恢复按 `clientId` 的分片归属过滤，applied index 进快照头部
  - [~] **不复制在途消息**（CLU-113）：在途随每条 QoS 1 变化，复制它等于把
        复制日志的写入频率抬到消息速率。代价是节点死掉时该节点上在途的那几条
        会重传而不是丢（QoS 1 允许重复，MQTT-033）
  - [x] 查出并修掉 MQTT-128：设备域主题此前只按在线归属解析远端节点，
        设备离线时没人归属它，于是发给它的 QoS 1 **只在它上次接入的那个节点
        上入队，在别的节点上发布就直接消失**。现在归属查不到时回落到兴趣表。
        单机碰不到（没有远端），集群的用例此前只验在线设备

### 换库之后的部署实测（2026-11-20）

三进程验收（`make cluster-test`）之外，**两份部署清单也真跑了一遍**——
改了清单却没跑过，正是 CLU-102 那次的形状。

- [x] `deploy/cluster/compose` 三容器：三个 healthy、选出 leader、在 a 上写
      b/c 读得到、停掉 leader 后重选并继续写入
- [x] `deploy/k8s` 在 Docker Desktop 单节点上（摘反亲和）：三个 Pod
      就绪、跨 Pod 读写、删掉 leader 的 Pod 后重选
- [x] **「被删的 Pod 重建后追平」这一条当时写错了**，2026-11-20 第二轮反复
      压它时稳定复现为 CrashLoopBackOff，查出 CLU-118 与 CLU-119 两个真缺陷
      （见下面「会话与离线队列的组内复制」那一节）。修完之后连删两个不同的
      Pod，各以"重启次数 0"在 45 到 61 秒内回到 Ready
- [x] **查出并修掉一个只在真 k8s 上显形的缺陷**：`node.mode` 在清单里按序号
      算死（0 号永远 bootstrap），而启动路径无条件等"自己是 leader"——0 号 Pod
      被重建时 leader 已经是别人，于是永远等不到，15 秒退出、重启、再等，
      CrashLoopBackOff，而错误说的是"选举未完成或对端不可达"，看起来像网络。
      现在只有真的第一次起这个集群（冷层里还没有 applied index，CLU-109）
      才等自己当选。三进程验收碰不到它：那里杀掉的 leader 不会被自动拉起来。
      回归用例 `TestRestartKeepsEveryRecordKind`（TST-395 并入）
- [x] 文档里现在就错的说法一并改掉：两份 README 的依赖表、架构图、集群一行、
      许可表；`CLAUDE.md` 的代码布局；`Dockerfile` 的纯 Go 注释；集群 README
      的恢复那段
- [ ] 跨故障域那一半仍未验证（单节点上三个 Pod 挤在一台机器，摘掉反亲和才起
      得来），k8s README 里写明了验证到哪一步

---

### 现在的边界

控制面、消息面、影子、Admin 扇出、共享订阅组、**持久会话与离线队列**都
跨节点了。还差的是这些：
- [x] 影子写入原来只有单节点141/s、集群39/s并非Raft固有代价（CLU-127）。
      单节点apply现由bbolt合并并发持久事务；集群影子拆为4个Raft分片，逐请求
      ReadIndex改为等待本地状态机提交，时间线日志改为有界批量同步。2026-11-22
      实测单节点高点11,661/s；影子leader合批解除会话stale位图带来的64条误限，
      五节点4分片RF=3、真实设备mTLS的两轮60秒长稳达到15,896--16,165/s，
      p99 279--356ms，959,710与975,177次发布均与accepted逐条相等。五台独立Linux、
      独立磁盘和真进程带负载故障切换仍是外部生产验收，不把同机loopback数字
      冒充最终容量。共识正确性门禁已真实停止shard leader副本，三轮在
      0.924--1.097秒恢复写入，存活副本的提交前缀与applied index均未回退；
      三节点真进程mTLS探针进一步直接杀leader，1.230秒恢复且version严格到2。
      200客户端持续更新单一目标shard的mTLS故障轮在1.318秒恢复，accepted最大
      断档1.228秒，65,926次请求中65,581 accepted、201 rejected、144 timeout；
      相比修复前11.068秒断档和150,038 rejected，已消除旧leader路由重试风暴与
      优雅停机10秒连接黑洞。五节点RF=3又以不承载目标分片的Access节点
      验证了完整两跳路由：按分片单飞、一次性mTLS并行leader自证探测与
      3秒共享重探消除陈旧连接和惊群，200客户端最终轮1.499秒恢复、
      accepted最大断档1.356秒，36,161=35,961 accepted+200 rejected+0 timeout，
      成功率99.45%。剩余模糊请求须由设备携带version安全重试
- [ ] 跨节点的读写可见性是**一次复制往返**，不是零 — 跟随者在提交之后
      异步 apply（CLU-049 的窗口）。旧实现同步复制到每个对端，把这个窗口
      压成了零，于是文档与验收脚本一度写成"立刻"
- [ ] **一个节点挂着期间，发给它上面那些离线设备的消息不再入队**
      （MQTT-128）— 队列本身跨节点复制、不丢，但入队要求本地路由表里有
      那个订阅，而订阅只留在设备上次接入的那个节点上。那个节点恢复、或
      设备换节点重连之后恢复正常。要消掉它就得把订阅也复制进会话日志，
      而那会把订阅变更的写入频率抬到与消息同级——不值得
- [ ] **在途消息不跨节点**（CLU-113）— 节点死掉时它上面在途的那几条会
      重传而不是丢。这是刻意的取舍，不是欠账：复制在途等于把日志的写入
      频率抬到消息速率
- [x] **跨节点投递仍比同节点低一档**（阶梯量出零丢弃到 6 万条/秒，同节点 10 万；
      规划按 5 万，7 万时丢弃仅 0.34% 而 p50 已跳到 155 ms）
      — 剩下的这一档不是握手（那一处已修，见下面「节点间长连接」一节），
      而是形状：mesh 转发**同步**发生在发布者自己的读协程上，一条消息一次
      问答，上限是「并发度 ÷ 一次往返」。要再上一个台阶得让转发按对端攒批
      （`Transport.Forward` 本来就收一批帧），代价是「投出去了几个节点」从
      同步结果变成乐观结果——消息面是至少一次语义。已按 CLU-139 完成：
      每对端独立的有界字节/帧队列，200 微秒合批，发送失败保留队首并退避重试。
      尚需重跑阶梯基准，不沿用修改前的 6 万条/秒宣称新上限
- [x] **集群下的建连速率曾经是每秒一百条上下**（CLU-125、CLU-193） — 已经不是
      了，这一条留着是因为它的结论还在被引用。瓶颈在 apply 侧逐条提交 bbolt
      事务（可合并的并发度等于分片数而不是并发连接数），以及一条 Raft 日志
      只装 64 条命令。合批上限放到 512 条之后，同机三节点、4 分片、并发 2048
      的实测是**持久会话 10,461 条/秒、非持久 23,185 条/秒**（2026-11-28 重测，
      见 `docs/baseline/throughput.md`）。**这两档必须分开说**：过期间隔为 0
      的会话不产生任何复制写入（CLU-128），把两者混在一起登过 119 条/秒，而
      其中绝大多数流量根本没进共识。归因脚本仍是
      `tests/bench/connect-attribution.sh` 与 `connect-stage-ab.sh`。
      受影响的是「同时重连多少台」，不是「能挂多少台」；生产仍应用
      `connect_rate` 配额削峰

按 RMAP-004，阶段 B 的判据（元数据复制 + 多数派语义 + 快照追平）已经
达到，消息面、影子、Admin 扇出、成员变更与共享订阅组也都到位了。
仍要说清的一条：跨节点互斥是最终一致而不是零窗口。分区组现在有了
（CLU-111），但零窗口缺的是另一半——它要求 CONNECT **等一次共识**，而
契约 05 禁止连接路径等网络。把会话写入放进分片日志没有改变这一点：读
仍是本地读，于是生效窗口仍是一次复制往返（CLU-116）。

---

### 不在 v0.1 范围内的（避免被当成欠账）

- **吞吐与延迟不作为合并门禁**是 TST-127 的刻意决定（耗时随机器变化，
  进门禁等于让一次 CI 的机器调度决定能不能合并），不是缺的门禁。
  **公开基线自 2026-11-20 起有了**：`docs/baseline/throughput.md`，
  脚本与原始数据一并入库（TST-060、TST-163）。
- PRD 里标 v0.2 及以后的需求（Job、预配、规则引擎、Thing Type、标签、
  注册表事件等）不属于 v0.1。这里不再写具体条数：每次加需求都要改一遍，
  而改漏了就是一个假的数字——要数用本文件末尾的核对脚本。

需求编号已去重(TST-125):正文表保号，实现期补充改到该域最大号之后。
`ARCH-062` 与 `ARCH-065` 是同一条规则写了两遍，并成正文一行。

---

## 7. 使用教程（UI-076 至 UI-082，TST-142 至 TST-146）

入口在标题栏的全局动作组里（UI-076 修订），三章：SDK 接入（概览 +
Java/Go/Python 各一页）、设备影子（主题与一次完整交互、合并语义与版本）、
访问策略（策略文档与动作、变量、排查）。正文是 `docs/tutorial/{zh,en}/`
下的多级目录 markdown。

- [x] 内容源与渲染（UI-078、UI-079） — markdown 由 vite 以 `?raw` 取入，
      控制台自己解析一个受限子集（`web/console/src/guide.ts`，约 200 行，
      不引解析器依赖）。目录与文件名的数字前缀定顺序、首个 `#` 定标题、
      章标题与摘要来自 `_chapter.md`，不另立清单。中英两棵树，正文不进
      `i18n.ts`（词典装不下长文），骨架文案仍进。子集之外的语法渲染成
      一条带路径的红色错误，不静默丢弃

      原计划是 Go 工具在构建期编译成结构化数据、另行入库、门禁逐字节
      比对。那一层去掉了：它多出第二份入库产物，而用户看到的是前端
      dist，比对中间产物证明不了 dist 是新的
- [x] 教程页与路由（UI-076、UI-077） — `#/guide` 是目录，
      `#/guide/<章>/<页>` 直达；入口在**标题栏**的全局动作组里（UI-076
      修订，2026-10-31 从侧栏顶部挪过来，`navgroup.start` 一并废弃），
      带图标与 `aria-current`，全站只有这一处；三个角色
      都可见、不按角色裁剪章节；左侧章节树、右侧页内目录、底部上下页；
      代码块带来源文件名与复制按钮
- [x] 真实示例代码（UI-080） — `examples/sdk/{golang,python,java}`，
      markdown 按 `tutorial:begin/end` 锚点注入。Go 那份是独立 module，
      主 module 仍只有 bbolt 与 yaml/v3 两个直接依赖
- [x] 与两个「使用说明」抽屉的分工（UI-081） — 影子与策略的抽屉各加一条
      链到教程对应页，重叠事实的权威在教程
- [x] 命名与语体（UI-082，2026-10-31） — 功能名由「系统教程」改为
      **「使用教程」**：它讲的是如何使用本系统，而「系统」在本仓库已指
      节点自身。两棵树的全部正文与章页标题改写为书面技术语体，章页标题
      一律取名词性短语（「先读这一页」→「通用前置条件」，「调试一条被拒的
      请求」→「排查被拒绝的请求」，「跑一遍」→「运行示例」）——标题同时
      是侧边章节树与页内目录的菜单项，而菜单项是用来扫视定位的。控制台
      里教程相关的文案（入口名、副标题、空页与解析失败提示）同步改写，
      中英两份语体一致。英文树同轮改写，以免两棵树各自口语化的方式不同
      放大成语气不一致
- [x] 门禁与验收（TST-142、TST-143、TST-146） — `internal/server/console_guide_test.go`
      七项进 `make gate`（锚点、两棵树路径集合、代码块逐字相同、markdown
      与 TSX 里的教程链接都指向真实页、语法在子集内、页标题出现在已提交
      的产物里、语体的穷举名单与标题形状）；`make console-e2e` 36/36，其中五项是教程（顶部入口、
      深链接与 9 个代码块、复制按钮、中英各渲染一遍、抽屉链过去）

      六项都先把对应的东西改坏确认会红：锚点改名、删掉英文一页、改标题
      不重建产物、塞一个四级标题、markdown 与 TSX 的链接各指向不存在的页
- [~] 英文树里的代码块带中文注释 — 代码在两棵树里逐字相同（UI-079：代码
      不翻译），而示例源文件的注释按仓库风格是中文（CLAUDE.md 第 4 条）。
      于是英文读者看到的是英文正文加中文注释的代码。三种解法都有代价：
      翻译代码块就违反「逐字相同」那条（也就失去了「代码只有一份」的
      保证）；按语言剥掉注释等于把示例里最值钱的部分（为什么这么写）
      扔掉；把示例的注释改成英文则与全仓库的注释风格不一致。先按现状
      记着，等有英文读者反馈再定
- [~] 三语言示例的实跑（TST-144，`make examples-test`） — Go 与 Python
      对一个临时节点真跑通（建设备、签证书、取接入地址、发布、写影子再
      读回、列出挂着的策略，全程用一把 **operator** 钥匙）。**Java 那份
      没有实跑过**：这台机器上没有 JDK/Maven，脚本按「跳过并明说」处理。
      发版前要在有 JDK 的机器上跑一次 `make examples-test`

### 顺带压出来的一个真缺陷（AUTH-077 修订、TST-145）

教程的 Go 与 Python 示例第一次跑就在数据面 `Publish` 上 401，而控制面
全是通的。查下去不是示例的问题：**规范路径少编了一层**。AWS 的 SigV4
（除 S3）对路径编两遍，线上的 `demo%2Ftopic` 在签名里是 `demo%252Ftopic`，
两个官方 SDK 各自都这么做；本节点只编一次，于是这两类请求对任何 SDK
都 401：

- 数据面的 `Publish`（主题整段进路径）
- 控制面凡把 ARN 放在路径里的（`ListAttachedPolicies`、`ListTargetsForPolicy`）

- [x] 修 `internal/sigv4` 的规范路径（AUTH-077 修订） — 不再解码段内的
      百分号转义，直接按原始分段再编一次。分段边界仍按原始路径切
- [x] 真 SDK 覆盖（TST-145） — `tests/aws-sdk/flow.py` 加上数据面的
      `publish`、`update_thing_shadow`、`get_thing_shadow` 与
      `list_attached_policies`。先把修复改回去确认它会红（会，红在
      `ListAttachedPolicies` 上）

它能一直活着的原因值得记下来：包内用例自己构造规范请求再自己验，两边
用同一套错规则，于是永远绿；而 PRD 原文写的也是那套错规则。**凡是签名
要靠对端复现的规则，判据只能是真 SDK 跑通**——自对自的用例在这类规则上
没有证明力。

---

## 核对脚本

在**仓库根**执行(路径相对根目录，不是本文件所在目录)。

```bash
# 抽取全部需求 ID 与目标版本
python3 - <<'PY'
import pathlib, re
for f in sorted(pathlib.Path('docs/prd').glob('*.md')):
    for line in f.read_text().split('\n'):
        m = re.match(r'\|\s*([A-Z]{3,4}-\d{3}[a-z]?)\s*\|(.*)', line)
        if m:
            cells = [c.strip() for c in m.group(2).split('|')]
            print(m.group(1), cells[-2] if len(cells) >= 2 else '')
PY

# 模块存在性
for d in sigv4 ws; do
  [ -d "internal/$d" ] || echo "internal/$d 缺失"
done

# 门禁
make gate
```

---

## 会话与离线队列的组内复制（2026-11-20）

需求在 PRD `CLU-111` 至 `CLU-119`、`MQTT-128`、`TST-160` 至 `TST-162`。
这一节是实现与验证的对账。

### 做了什么

- [x] 离线队列从 `session.State` 这个整块 blob 里拆出来：一条消息一条记录
      （`store.PrefixQueued`，键是 `Q<clientID>\x00<8 字节大端序号>`），
      入队变成一次**追加**。整块写的代价有两处，都在发布路径上：N 条消息
      累计 O(N²)，集群下还要把上百 KB 的会话提进复制日志
- [x] `SessionStore.Save` 的 nil 约定：`st.Queued` 为 `nil` 表示"这次不碰
      队列"，空切片表示"队列应当是空的"。少了这个区别，任何一个只想改订阅的
      Save 都会把离线队列静默清掉——而那条路径（Load 改字段再 Save）在
      broker 里到处都是
- [x] 离线队列加上限（QTA-111）：每会话 100 条，满了丢**新的**（MQTT-127），
      于是设备收到的是已发布序列的一个前缀，顺序不被打乱
- [x] `internal/cluster/shards.go`：会话分区组。`ShardOf` 用 FNV-1a（纯函数，
      不是 Go 的 map 哈希——带随机种子的哈希会让不同节点把同一个会话算到
      不同分片，表现是"会话时有时无"）；分片号从 16 起，与元数据组（1）错开
- [x] `internal/store/sessionrepl.go`：会话命令的编解码、分片状态机、
      `ReplicatedSessionStore`（写走提案、读走本地）
- [x] `internal/server/sessionswitch.go`：后置切换点。broker 的参数在 New 时
      就定了，而分片要等复制组起来之后才有（它建在那个 NodeHost 上）
- [x] `cluster.replication.session_shards` 配置项（默认 8，上限 64）

### 验证

- [x] 包内用例覆盖命令语义：围栏在 apply 时判、take 只删读到的那一批、
      过期只清本分片、快照按分片切且带 applied index、未知操作码致命
- [x] **六条新不变量逐条证伪过**（§6 第 10 条的规矩）：把实现改坏，确认
      用例真的报红。包括"快照不按分片过滤"与"恢复时不先删本分片既有键"
      ——后者的表现是"已经删掉的会话在落后过的节点上又活了"
- [x] `TestRemoteFrameReachesOfflineQueue`：远端来的帧落到离线持久会话上
      要入队。`DeliverRemote` 是与本地发布分开的一段代码，少一步就全无声息
- [x] `make cluster-test` 新增跨三个节点的那一段（TST-160）：设备在 a 上建
      持久会话、从 b 发一条 QoS 1、到 **c** 上重连，session present = 1 且
      收到那条排队的消息。c 从没见过这个设备，两件事都只能来自复制
- [x] **k8s 上实跑**（Docker Desktop 单节点，摘反亲和）：同一条判据过了，
      而且加强版也过了——**在重连之前把入队的那个 Pod 删掉**，第三个 Pod
      上照样补发出来。这才是"离线队列不再钉在节点上"的判据

### 查出的三个缺陷

- [x] **MQTT-128**：设备域主题（`$aws/things/<设备>/...`）此前只按**在线
      归属**解析远端节点，归属查不到就判"无处可投"。设备离线时没有任何节点
      归属它，于是**发给离线设备的 QoS 1 只在它上次接入的那个节点上入队，
      在别的节点上发布就直接消失**，而没有任何位置报错。
      发现过程值得记：会话与队列明明已经复制到三个节点，而"在 b 上发、到 c
      上收"仍然收不到——排查方向被"离线队列没跨节点"带偏了一轮，直到把三个
      节点的冷层 dump 出来，看见**盘上根本没有入队记录**，才确定那一帧在 b
      上就没出去。单机碰不到它（没有远端），集群的用例此前只验在线设备
- [x] **CLU-119**：自定义 raft 传输层缺写超时。dragonboat 对每个对端只持有
      一条连接，写入阻塞住那条连接的发送协程就永远不返回，于是 leader **从此
      不再跟那个跟随者说话，而且既不报错也不重拨**。现象极具误导性：重建的
      Pod 出站正常（对端收得到它的拉票），入站一条都没有，而 leader 那边
      关于这个对端的日志**完全是空的**——没有拨号、没有错误、没有重试，
      三个方向都不指向传输层。dragonboat 自带的 TCP 传输层正是为此逐帧设
      超时，换成自定义传输时这件事不会被编译器或测试提醒
- [x] **CLU-118**：启动路径上"等不到就退出"**本身会阻断收敛**。第一版把
      分片就绪做成 15 秒硬等，于是重建一个 Pod 变成死锁：进程一退，端口随之
      关闭，对端的拨号从"超时"变成"连接被拒绝"、断路器一直开着，更等不到；
      而每轮重启还把本节点的任期推高一截，对端又以"leader 尚在"为由丢弃它的
      拉票。最终是**永久分裂**——既选不上又跟不上（任期比 leader 高，拒收
      心跳），而任期是落盘的，那个 PVC 从此废掉。
      判据取自实测日志：`[00001:00003] t520 dropped Heartbeat from n00002,
      term 159, term not matched`。现在分片就绪是 `/readyz` 的一个分项
      （`shards`），元数据组的等待上限放宽到两分钟并打进度日志，启动期的
      会话过期清理容忍 `ErrNotLeader`

### 这一轮暴露的方法论问题

- [x] `TestOfflineQueueIsNotRedelivered` **证伪时没有报红**——把"从盘上取走"
      改回"只从内存取"，它照样绿。原因是 `session.State.Clone()` 把 `Queued`
      做成非 nil 的空切片，而断开时的 `persist` 用的正是克隆，于是那次对账
      把盘上记录删了，两种实现在这条路径上结果相同。真正只有"盘上是权威"
      才覆盖的是**进程在补发之后、断开落盘之前死掉**，而用例鼓不动进程崩溃。
      已在用例的注释里写明它能证明和不能证明什么，而不是留着一条看起来
      在守但其实不守的用例
- [x] k8s 的验收判据从"冷启动能起来"改成"**删掉一个 Pod 后它以重启次数 0
      回到 Ready**"（TST-162）。CLU-118 与 CLU-119 都只在"一个节点重启、
      其余节点仍在"这个场景下显形，而三进程验收碰不到——那里杀掉的节点不会
      被自动拉起来。上一轮 k8s 实测写下的"被删的 Pod 重建后追平"是错的，
      已在 `deploy/k8s/README.md` 里纠正并说明错在哪

## 总览列出全部生效配额（2026-11-20）

- [x] `GET /overview` 返回全部配额定义（API-129），不再把统计值全为零的
      项目过滤掉。配额从启动时就已存在，命中只改变统计值；旧行为会让控制台
      把“尚未统计”误呈现成“系统没有这项配置”
- [x] 配额表默认显示全部项目（UI-085）。尚未产生统计的放行、拒绝与当前值
      显示 `—`，检查过且结果为零才显示 `0`；限值始终显示，异常项仍按拒绝数
      优先排列
- [x] UI-020 的中文名称由 AWS 术语直译“舰队总览”收成“运行概览”：
      页面同时展示节点、事件与配额，并不只是设备集合
- [x] 验收：总览接口用例断言返回 `quota.QuotaCount()` 项；`make console`、
      `make console-check`、`make console-e2e` 与 `make gate` 全部通过

## 端到端基准（2026-11-20）

起因是与 rmqtt 这类项目对照时的一个事实：README 里一个性能数字都没有，而
PRD 的 TST-060 至 TST-064 早就要求「脚本、硬件规格、原始数据公开入库」。

### 做了什么

- [x] 自带压测器 — `tools/mqttbench`（TST-061 的那一半），只依赖标准库与
      `internal/mqtt/packet`。六个场景：建连与每连接内存、一对一 QoS 0、
      一对一 QoS 1、扇出、影子更新（判据是 `accepted` 的到达而不是 PUBACK）、
      以及刻意过载的那一轮。`-broker` 与 `-sub-broker` 各接受地址列表并轮转，
      跨节点那几档就是把订阅侧轮转一格做出来的
- [x] 一条命令跑完 — `make bench-e2e`（`tests/bench/run.sh`）：起单节点、
      再起三节点集群（自己签复制链），同一组场景各跑一遍，结果、环境记录
      （CPU / 核数 / 内存 / OS / Go / 提交号）与逐轮原始数据一并落盘。
      不进门禁：要起进程、要 openssl 与 python3，一轮约八分钟
- [x] 结果入库 — `docs/baseline/throughput.md` 与 `docs/baseline/throughput/`
      下的 `standalone.jsonl`、`cluster.jsonl`、`env.json`。报告里的每个数字
      都能在 JSONL 里找到出处
- [x] 两份 README 加「基准测试」一节，并把「吞吐与延迟没有公开基线」那条
      边界改写成「不作为门禁，但有公开基线；跨机器 / 含 TLS 握手 / 十万级
      连接三种场景没测过」
- [x] 覆盖率门槛的分母收成「随二进制发布的包」（TST-166）— 压测器有 700
      多条语句而没有行覆盖，算进分母会把整体从 85.2% 压到 82.2%，而产品
      代码一行没改。它配的是另一类用例：`tools/mqttbench/main_test.go`
      盯住算错了也没有现象的那几处（分位数、亚毫秒不塌成 0、清零要连
      直方图一起清）。按本仓库的规矩先改坏确认会红——把桶的基准从微秒
      换成毫秒，两条立刻失败（p50 印出 0.00005 ms）
- [x] PRD 补 TST-163 至 TST-166：结果页必须写出三个前提（明文端点、授权仍
      生效、配额已解除）、同节点与跨节点必须分开记、吞吐必须与丢弃率一起报、
      覆盖率分母只算发布包

### 数字（M3 Pro 11 核 / 36 GiB / macOS 26.3 / go1.24.4）

**以下是这一轮（修复前）的现场记录，不是当前的能力**——跨节点那个两千条正是
下面「节点间长连接」一节修掉的那处缺陷；当前入库的数见本节之后的「按阶梯重测
基线」。

单节点：QoS 0 与 QoS 1 各 10 万条/秒零丢弃（p99 分别 0.51 ms 与 20 ms）、
扇出 10 万条/秒、建连 8519 条/秒（12000 条并存，每连接 15323 字节）、
影子 174 条/秒。集群：同节点 10 万条/秒，跨节点 2000 条/秒，建连 91 条/秒，
影子 39 条/秒。

### 顺带查出的三件事

- [x] **跨节点转发每条消息一次 TLS 握手**（违反 CLU-038）— 当天修掉了，见
      下面「节点间长连接」一节。这是这一轮最有价值的产出：它在 Go 测试、
      三进程验收与 k8s 实跑里都不会显形，因为那几套验的是「通不通」而不是
      「多快」
- [x] **过载不是平滑降级** — offered 从 20 万抬到 30 万条/秒，投递从 20 万
      塌到 2.5 万。QoS 0 在出站队列满时按设计丢弃，而丢弃又让发布者继续加压。
      这条写进了结果页：它正是默认配额存在的理由
- [x] **压测器自己的三个坑**，都记在代码注释里：发布者不设写超时会在服务端
      被打满时永久卡住（与 CLU-119 同一形状）；堆内存前后各采一个点算差值
      会得到负数（第一版印出过 -7207 字节/连接），改成取多次采样的最小值；
      扁平主题的精确订阅跨节点根本不投（ARCH-017），跨节点那几档必须用设备域
      主题或通配符订阅——第一版用 `bench/p/<i>`，集群那一轮收到 0 条

## 节点间长连接（2026-11-20，CLU-038 的实现补齐）

基准测出来的那处缺陷：`TLSGroup.roundTrip` 每次调用现拨一条 TCP、做完整 TLS
握手、发一条 gob、读应答、关闭，而 `Broker.forward` 是一条消息调一次。PRD
CLU-038 要的是长连接，所以这是缺陷不是取舍。

- [x] 按对端的空闲连接池 — `internal/cluster/peerpool.go`。两侧的 gob 编解码器
      都建在请求循环之外（类型定义每条流只发一次，每请求新建一对会让对端解出
      「重复的类型定义」）；服务端 `handleOwn` 从「一条连接一个请求」改成循环
- [x] 容量上限取 256 而不是 8（CLU-121）— 它是「缓存多少条空闲连接」，不是并发
      上限，取不到照旧现拨。取 8 时实测只从 2000 升到 5000 条/秒：100 个发布者
      里 92 个每条消息仍在现拨。mesh 转发是同步发生在发布者读协程上的，并发度
      是设备数量级
- [x] 只有幂等的请求重试（CLU-122）— mesh 帧与扇出查询换新连接重试一次；
      **写入转发不重试**，因为一次失败既可能是「请求没到」也可能是「到了、
      应用了，应答丢了」，自动重发第二种就是把命令应用两遍
- [x] 两侧都有超时（CLU-123）：客户端一次问答设读写绝对超时（上限 = applyTO +
      dialTO，要容得下对端等一次共识提交），服务端对空闲连接设上限（对端进程
      消失时这条连接没有任何事件）
- [x] 按建立时的地址判废，成员被移出时连带丢掉它的空闲连接（CLU-124）
- [x] 回归用例 `internal/cluster/peerpool_test.go` — 判据是**服务端接了几条
      连接**：50 次问答必须只用 1 条。已验证改回「每次现拨」立刻变红
      （「50 次问答用掉 50 条连接」）。另三条：坏连接要换新连接重试、写入转发
      不重试且下一次自愈、池子按地址与空闲时限判废并有容量上限
- [x] 验收：`make gate` 全绿、`make cluster-test` 全绿（含杀 leader、成员变更、
      会话与离线队列跨三个节点）、`make bench-e2e` 重跑并更新基线

### 修完的数字（同机同参数前后对比）

| 场景 | 之前 | 之后 |
| --- | --- | --- |
| 跨节点 QoS 0（零丢弃上限） | 2,000 条/秒，p50 5.11 ms | **40,000 条/秒**，p50 0.44 ms |
| 跨节点 QoS 1 | 2,000 条/秒，p99 86.5 ms | **40,002 条/秒**，p99 53.1 ms |
| 跨节点扇出（1 → 1000） | 94,427 条/秒，p50 412 ms | **99,997 条/秒**，p50 2.23 ms |
| 跨节点过载（offered 8 万+） | 投递 2,341 条/秒，p50 14.5 秒 | 投递 59,023 条/秒，p50 2.9 秒 |
| 集群建连 | 92 条/秒 | 88 条/秒（不受影响；瓶颈是 apply 侧逐条提交，CLU-125） |
| 集群影子 | 39 条/秒 | 38 条/秒（同上） |

这张表的「之后」一列仍是**同一个 offered 速率下的对照**（压 4 万、投递 4 万），
它证明的是修复有效，不是上限。上限由下一节的阶梯量出。

## 按阶梯重测基线（2026-11-20 晚）

起因是一个提问：README 的集群那一栏写着「压 4 万 → 投递 4 万」，读起来像
「集群只能跑四万」。查下来 README 没写错（4 万是压力值，2000 是缺陷期的历史
值，三处都标着），但**整张表登的都是「我们压了多少」而不是上限**——而读者会
拿它当选型依据。

### 做了什么

- [x] 压测脚本加速率阶梯（TST-167）— `PAIR_LADDER`（单节点 15/20/25 万）、
      `CROSS_LADDER`（跨节点 5/6/7/8 万）、`LOCAL_LADDER`（同节点 15 万）。
      阶梯带 `-setup=false` 与基础级共用设备；每一级都进 JSONL。脚本**不自己
      判定上限**：它只记每级的 `publishPerSec` 与 `deliverPerSec`
- [x] 同节点也加阶梯 — 它与单节点走同一条路径，不压到同一个高度的话，
      「单节点 15 万、同节点 10 万」会被读成「集群把同节点吞吐压低了」
- [x] 两组之间插入冷却（TST-169，`COOLDOWN` 默认 60 秒）— 见下面第 2 条
- [x] 两份 README 与 `deploy/k8s/README.md` 按「零丢弃上限」重写，并显式
      区分两类数字：标「零丢弃上限」的是阶梯量出的上限，写「压 X → 投递 X」
      的是**下界**（QoS 1 与扇出两行仍是下界，没有为它们做阶梯）
- [x] PRD 补 TST-167 至 TST-169，并修订 TST-164（原文那句「相差两个数量级」
      引的是缺陷期的数）与 CLU-121（补上阶梯量出的六万）
- [x] 对账：`docs/TODO.md` 本节之前那段「数字」小节已标明是修复前的现场记录
      ——提问者看到的 2000 很可能就在那里，而它当时没有标注

### 查出的三件事

- [x] **原基线的「20 万条/秒仍零丢弃」是错的** — 阶梯实测 20 万丢 15.58%，
      零丢弃上限是 15 万。那句话写在 `run.sh` 的提示与结果页里，来源是另一组
      参数下的一次观察，没有入库的数据支撑
- [x] **`MODE=both` 会系统性压低集群的建连那一栏**（TST-169）— 同一台机器同
      一天：紧接单节点那组之后 27 条/秒，机器空闲时单独跑 101 条/秒，差 3.7
      倍而代码一行没变。集群那组的第一个场景就是建连，而它每条 CONNECT 等一次
      fsync 过的 raft 提交，最吃前一组留下的磁盘尾巴。入库的这版因此是分两次
      调用产出的
- [x] **QoS 1 那行的「丢弃 0.81%」没有复现**（TST-168）— 复测 0.00%，再用
      四倍窗口复核：60 秒、600 万条，发布数与投递数**精确相等**
      （`docs/baseline/throughput/qos1-window.jsonl`）。一个标着丢弃的 QoS 1
      行会被读成「至少一次语义没做到」，所以它必须有判据而不是解释

### 当时入库的数字（2026-11-20 晚，M3 Pro 11 核 / 36 GiB / macOS 26.3 / go1.24.4）

**这一段是当时的值，不是当前基线。** 当前值见
`docs/baseline/throughput.md` 的「结果」一节（最近一次重跑 2026-11-22）。

单节点：QoS 0 零丢弃到 **15 万条/秒**（p99 0.97 ms，20 万时丢 15.6%）、
QoS 1 压 10 万零丢弃（p50 14.9 ms）、扇出 10 万条/秒、建连 7840 条/秒
（12000 条并存，每连接 14311 字节）、影子 141 条/秒。
集群：同节点零丢弃到 **10 万条/秒**（15 万时丢 2.0%），跨节点零丢弃到
**6 万条/秒**（7 万时丢 0.34% 而 p50 跳到 155 ms，所以规划按 5 万），
跨节点扇出 10 万条/秒，建连 101 条/秒（单轮；后来按三轮中位数重登为 119），
影子 41 条/秒。

这一段里有两个数后来被判定**不可引用**：20 万那一级的「丢 15.6%」与集群
15 万那一级的「丢 2.0%」都没有记连接错误数，而错误非零时那一级量到的是
订阅者被断开的速度，不是吞吐（TST-221）。

## 会话 apply 的合并提交（CLU-125，未实施）

起因是另一个提问：集群建连每秒一百条，而单节点 7840 条。原先这一栏被归因为
「fsync 过的 raft 提交」，也就是当成了共识的固有代价——**那个归因是错的**。

- [x] 归因实验入库 — `tests/bench/connect-attribution.sh` 与
      `docs/baseline/throughput/connect-attribution.jsonl`。每次只动一个自变量：
      1 节点集群分片 8→32 吞吐 187→312 条/秒（涨 1.7 倍，说明可合并的并发度
      就是分片数），3 节点同样改动 99→103（不涨：一条日志三个节点各 apply 一次，
      本机三进程共用一块盘，已到 fsync 上限；312÷3≈104 与 3 节点实测吻合）
- [x] 机制在代码里是明确的 — `cluster.metaMachine.Update(ents)` 逐条调 apply，
      `store.SessionStore.ApplySessionCmd` 每条走一次 `kv.Batch(ops, false)` →
      `bbolt.DB.Batch`，而 `Batch` 只合并**并发**调用（默认等 10 ms 或攒到
      1000 条）。每个分片只有一个 apply 协程、循环里串行，于是合并只发生在不同
      分片之间。单节点那 7840 条/秒走同一个 `Batch`，但调用方是几百个并发的
      CONNECT 协程——MQTT-119 抬的就是这个合并因子
- [x] 三处错误归因已改（两份 README 与结果页）：原文说瓶颈在 raft 提交，
      现在写明是 apply 侧逐条提交，并标注修法未实施
- [x] 先量清修完的天花板 — `internal/cluster/shardceiling_test.go`
      （`TestShardProposeCeiling`，设 `OPENIOT_SHARD_CEILING=1` 才跑，不进门禁）：
      同一条路径、同样 8 分片与 256 并发、同样单副本，只把状态机换成不落盘的
      内存实现，实测 **13,772 条/秒**对现状 187 条/秒。**73 倍的余量在 apply
      这一侧，不在共识那一侧**——「修 apply 只是把瓶颈让给 raft 的 fsync」这个
      反驳可以排除了，所以这一条值得修
- [x] **实施合并提交**（2026-11-21）— `store.KV` 加 `InTx(sync, fn)`：一个写事务
      里边读边写（事务内的读看得见自己未提交的写）。三个实现都补齐：bbolt 走
      `db.Update`/`db.Batch`，内存实现用「覆盖层加整批落地」，SwapKV 转发。
      `SessionStore.ApplySessionBatch` 按批应用，`cluster.ShardOptions.ApplyBatch`
      取代逐条的 `Apply`（元数据组仍走逐条）
- [x] 回归用例 `internal/store/sessionbatch_test.go` — 七条，钉的都是「合批之后
      要靠实现主动维持、失手了也不报错」的那几条：批内后一条看得见前一条
      （CLU-115）、判定值逐条回填（CLU-116）、applied index 取最后一条、一条出错
      整批回滚、整批与逐条**等价**（同一串命令落出同一份键空间）、`InTx` 读得到
      自己的写入且升序、`InTx` 出错回滚。后两条内存与 bbolt 各跑一遍
- [x] 按规矩先把实现改坏确认会红 — 三组都验过：applied index 取第一条 → 红在
      「报小了的那几条重启后会被重放」；判定值取最后一条 → 红在「围栏判定没有
      逐条回填」；批内改回从 KV 读 → **卡死**（`panic: test timed out`），因为
      内存实现在 InTx 期间持写锁而 RWMutex 不可重入。这个坑记进了 `InTx` 的注释
- [x] 验收：`make gate` 全绿（整体覆盖率 85.4%）、`make cluster-test` 全绿
      （含杀 leader、成员变更、会话与离线队列跨三个节点）

### 效果：apply 侧 15.7 倍，端到端 1.18 倍

受控的那一层（离散很小，一轮即可）：

| 层次 | 改前 | 改后 |
| --- | --- | --- |
| 存储层 apply（8 协程、真 bbolt、17 条一批） | 374 条/秒 | **5,889 条/秒** |
| 同层裸写上限（单事务、不读不编解码） | — | 6,384 条/秒 |

端到端那一层**必须给分布**：这一栏的轮间离散很大，第一次只跑一轮就得出了
「+24%」，而官方那组参数（6000 条）同一次改动前后是 100.6 → 70.3，方向相反。
所以做了 A/B——3 节点、1500 条、并发 256，两臂各 5 轮：

| 臂 | 各轮（条/秒） | 中位数 |
| --- | --- | --- |
| 逐条 apply（改前） | 106.2 / 106.6 / 106.7 / 106.9 / 109.7 | 106.7 |
| 整批 apply（改后） | 119.6 / 124.8 / 125.7 / 140.3 / 163.0 | **125.7** |

两组区间不重叠（改后最小 119.6 > 改前最大 109.7），**效应是真的：中位数
+18%**。副产品：逐条那一臂紧在 106 到 110，说明历史上那些 27、70、88 的离散
来自环境与规模（6000 条对 1500 条），不是这条代码路径。

**apply 这一层到位了**（5,889 对裸写 6,384，差 8%），批也是大批（dragonboat
交给 `Update` 的批平均 16.8 条、最大 108 条，由 `TestShardProposeCeiling`
顺带量到）。

**但动手前我预期的是「千条量级」——那个预期错了**，它把当时最明显的瓶颈当成了
唯一的瓶颈。现在 apply 比端到端的数高 47 倍，剩下的那一段在上游、尚未定位，
记为 CLU-126：不要把 125 当成这条路径的上限，也不要据此说 CLU-125 没用。

- [x] 这一轮自己的教训也记下来：**性能结论要么给分布，要么不给。** 建连这一栏
      第一次的「+24%」是单轮对单轮，而同一天这一栏量到过 27 到 163。判据改成
      「两臂各 N 轮、区间不重叠」之后才站得住

- [x] **CLU-126：定位完了（2026-11-21）。** 待查那三条的结论，按当时的顺序：

      1. **一次 CONNECT 提几条日志**——非持久会话提了两到三条，而它一条
         都不该提（CLU-128）。这一条就是那 25 至 48 倍的主要部分：改完
         非持久会话那条路径从 119 条/秒到 26,028 条/秒（3 轮中位数，约
         219 倍），判据是 `session_writes_total` 除以已接受连接数等于 0。
      2. **分片 leader 不在本节点时提案怎么到 leader**——dragonboat 把
         跟随者上的提案**转发**给 leader（`raft.handleFollowerPropose` 改投
         leader），所以能成功但要多一跳；实测跟随者上的提案是 leader 上的
         3 到 4 倍（1,487 / 1,243 毫秒对 320 毫秒），而副本因子等于节点数时
         三分之二的提案都是这一类（local 1,000 对 remote 2,000）
      3. **会话与元数据共用同一个 bbolt**——确实共用（一个 `store.db`），
         但它在 apply 侧，而 `session_proposal_duration_ms` 与
         `connect_stage_duration_ms{stage="session_write"}` 几乎相等
         （346.9 对 345.6），说明时间全在 `SyncPropose` 里面，存储层在共识
         之外没花什么。**这条假设不成立**

- [x] **RF=3 session cell 已完成新集群启用闭环（CLU-140/141）。** 配置项
      `session_replication_factor`、选择性副本启动、非副本全局 readiness、
      远程读/写/Barrier/ownership、不可变布局清单和 leader 二级合批均已接通。
      五节点、8 分片、6,000 条持久连接、2,048 并发实测 2,944.5 CONNECT/s、
      p99 1,156 ms、零拒绝；16 分片同机反降到 2,287.1/s，所以保留默认 8。
      仍未做的是**已有 RF=all 集群在线迁移**与 RF 模式下在线增删成员；两者在
      管理面被明确拒绝，不会静默重算放置

- [x] **真实 mTLS CONNECT 与驻留内存已经单独量出（CLU-142）。** 压测器支持
      CA、客户端证书、私钥和服务端名称，并为每条连接做完整握手；五节点 RF=3
      的 1,500 条 clean 为 3,710.1/s，persistent 为 1,396.0/s，均零拒绝。
      单节点密度轮 12,000 条全部建成、零拒绝，为 3,606.7/s、p99 2.06 秒，
      每条真实 TLS 长连接堆增量 27,913 B（仍低于 40 KiB 规划预算）。
      百万连接均摊五节点仅这项约 5.20 GiB/节点；新增 runtime/栈口径后容量规划
      从 32 GiB/节点起步，
      仍须在目标 Linux 内核和真实多机上做 20 万连接/节点验收；本机数据不冒充
      百万连接已验收。CONNECT/CONNACK 已加 10 秒 deadline，服务端卡住时压测
      会失败而不是永久等待

- [x] **跨节点 TLS session 恢复与重连风暴已接通（CLU-143）。** MQTT TLS
      listener 可选加载共享 ticket 密钥环，第一把签发、后续把只解密旧票据，
      支持滚动轮换。压测器为每个 clientId 使用独立 session cache，并可把第二波
      整体移到下一 broker。单节点 6,000 条冷/恢复为 5,806.7 / 6,948.4 CONNECT/s，
      恢复率 6,000/6,000；五节点强制换节点为 7,510.9/s、恢复率 1,500/1,500，
      均零拒绝。安全回归确认恢复后仍重新查元数据：两波之间吊销证书，第二波
      `DidResume=true` 但 MQTT CONNECT 被拒，ticket 不缓存授权结论

- [ ] **Linux 百万连接验收入口已完成，实机验收待执行（CLU-144）。** `mqttbench`
      支持按 clientId 稳定轮转多个 `-source-ip`，突破单源 IP 临时端口上限；
      `tests/bench/connect-density-linux.sh` 默认验 20 万/节点，开跑前校验 nofile 与
      端口安全容量，产出环境、JSON 和逐秒 sockstat。服务端/JSON 已补 runtime Sys、
      stack in-use 与 Linux 当前 RSS，最终不再只看 HeapAlloc。当前缺五台目标 Linux
      主机、已配置源地址和百万设备预置数据，**不得标成已验收**

- [x] **TLS 握手栈不再随长连接常驻（CLU-145）。** listener 过去在同一个
      goroutine 里完成 TLS 握手并继续跑 MQTT read loop；6,000 条实测栈增量
      19,808 B/连接。握手成功后交给新 goroutine，短命握手 goroutine 退出归还
      大栈；复测降到 8,814 B/连接（-55.5%），runtime Sys 50,087→43,150 B/连接，
      按 20 万连接/节点约省 2.05 GiB 栈。listener Close 的 WaitGroup 仍覆盖交接后
      goroutine，broker 全回归通过

- [x] **百万设备预置已从逐台日志改成有界批量命令（CLU-146）。** 管理 API、
      registry、元数据线格式、三副本 apply 与 bbolt batch 已贯通；每批最多
      512 台且最多 2 MiB，任一非法输入整批不提交。`mqttbench` 每批串行调用
      `things:batch`，百万台的元数据日志理论数量从 1,000,000 降到 1,954。
      Apple M3 Pro 本地 bbolt 512 台三次中位数为逐台 1.783 s、批量 9.97 ms
      （约 179 倍）。这解决的是验收前置数据，不代表百万连接已实机验收

- [ ] **RF=3 非本地 session read 已合批，待真实多机 A/B（CLU-147）。** 过去
      ownership Claim 已按 shard 合批，但紧接着的会话 Load 仍是一连接一 RPC；
      现在用 200 微秒窗口、每批最多 256 条，并暴露 logical/batch/error 指标。
      包内 128 条并发读验证为 1 次物理调用，关闭与错误路径有门禁；当前沙箱
      禁止绑定回环端口，无法执行四节点传输用例，更不能把机制用例写成多机成绩

- [x] **按 clientId 的速率桶不再永久保留（CLU-148）。** 百万唯一 clientId
      只连一次时，旧实现仍为每个设备永久留一个 token bucket；微基准为
      121 B/subject，即约 115 MiB/百万台，还不含 map 峰值不缩的问题。现在每
      100 ms 回收一个 shard 中已经补满的桶，删多留少时重建 map；20 万桶全量
      扫描三次中位数 7.21 ms，生产单次只扫 1/64。未满不删、满额等价、增量
      扫描和并发 Allow 都有测试，指标可直接观察当前桶数与累计回收数

- [x] **设备归属索引去掉永久双表（CLU-149）。** 远端只保留 `thing -> node`
      权威表，快照替换与 Forget 才扫描；消息 Locate 仍为一次 O(1) 查表。10 万
      设备首次快照五轮由约 14.0 MB / 10.1 ms 降到约 5.25 MB / 5.9 ms，分配约
      降 62.5%。本地百万上线风暴产生的 dirty map 在大批 drain 后也会换表，避免
      `clear` 后哈希桶与在线 counts 双份常驻

- [ ] **Claim 已可携带非本地会话快照，待真实 RF=3 A/B（CLU-150）。** 修复了
      `sessionSwitch.Load` 强制读本地、绕过 CLU-147 的生产接线错误；非副本节点
      正常建连由 Claim+Load 两轮串行 RPC 折成一轮，结果按 clientId+epoch 一次性
      消费，未携带时仍走可换副本读。远程读取失败不再被当成“不存在”并覆盖旧
      会话，而是释放 ownership 后拒绝 CONNECT。新增 piggyback 指标；当前沙箱
      禁止 bind，不能把包内机制测试冒充多机性能成绩

- [x] **空闲连接初始读缓冲由 1 KiB 降为 256 B（CLU-151）。** 解析器仍按
      2 倍增长到 packet-size 上限，大报文跨缓冲测试通过。20,000 条连接堆基线
      五轮均由 5,416 降到约 4,648 B/连接，少 768 B；按 20 万连接约省
      146 MiB/节点。该数只含 Go 堆对象，不替代 Linux RSS/stack/sockstat 验收

- [x] **默认出站通道由 64 槽降为 32 槽（CLU-152）。** 仍可通过
      `broker.outbound_buffer` 按工作负载加深；20,000 条连接五轮均从中间基线
      4,648 降到约 3,368 B/连接，再少 1,280 B，按 20 万连接约省 244 MiB/节点。
      3,000 连接并发唤醒全刷出、FIFO/去重和 Runtime race 门禁通过；真实突发
      丢弃/断连率仍纳入 Linux 百万连接验收，不把对象基准冒充端到端成绩

- [x] **ownership 热表使用紧凑节点编号并可缩表（CLU-153）。** shard 内同一
      NodeID 只驻留一次，每条 owner 由字符串头改为编号；20 万条五轮中位数从
      约 20.6 MB 降到 18.5 MB，约减 10%，耗时基本不变。大量 Release 后删除
      多于剩余时重建 map。批量 Claim wire 格式保持不变，已撤回会破坏新旧节点
      滚动兼容的“批次级 Node 字段”实验

- [x] **在线证书索引不再为每台设备分配一张单元素 map（CLU-155）。** 唯一
      指纹直接内联连接指针，同证书第二连接才升级集合、删回一条再折叠。20 万
      唯一证书五轮中位数由约 50.99 MB / 400,513 allocs / 20.1 ms 降到
      14.69 MB / 513 allocs / 5.16 ms；按 20 万连接约少 34.6 MiB/节点与
      40 万个 GC 对象。吊销一证书驱逐多连接的语义保持不变；client/thing/cert
      三类在线索引在大量下线后都会换表，释放 Go map 不会自动缩掉的峰值桶

- [x] **策略属性查询去掉每连接闭包（CLU-156）。** CONNECT 直接把稳定热视图
      接到策略上下文，复用已有 thing 字段；一百万次绑定三轮由约
      9.7--10.2 ns / 16 B / 1 alloc 降到 1.09--1.16 ns / 0 B / 0 alloc，
      避免百万设备冷连时制造一百万个捕获对象

- [x] **认证输入不再随长连接永久常驻（CLU-157）。** 证书 DN、序列号、指纹
      与 AccessKeyID 在 Authenticator 返回后解除引用，只保留 Remote/TLS/ALPN/
      生命周期等运行字段。20,000 连接五轮由 3,368 稳定降至 3,112 B/连接，
      少 256 B；按 20 万连接约省 48.8 MiB/节点

- [x] **出站队列改为一个内联槽、按突发延迟分配（CLU-158）。** 典型设备发完
      CONNACK 后不再为 32 个从未使用的 channel 槽常驻内存；第二条并发积压才
      分配完整有界环。20,000 连接五轮由 3,112 稳定降至 1,688 B/连接，少
      1,424 B，按 20 万连接约省 271.6 MiB/节点。单消息入队/出队还由约
      24.9--26.1 ns 降至 14.3--15.0 ns，FIFO、回绕、队满与 race 门禁通过

- [ ] **CONNECT 后再做一次 goroutine 栈交接（CLU-159），机制已完成、待 Linux
      A/B。** Listener 的 TLS/WebSocket/明文路径在认证、会话恢复和 ownership
      完成后让建连 goroutine 退出，稳态读循环从最小栈开始；公开同步 `Serve`
      不变。net.Pipe 门禁已证明交接与连接计数闭环，但每连接 stack-in-use 的
      实际下降只能由 `connect-density-linux.sh` 复测后登记

- [x] **共享 NodeHost 支持多个独立 shard group（CLU-160）。** shard base、
      持久布局文件与 TLS 直达路由均按组隔离；同一端口可同时承载 session 与
      shadow，区间重叠启动即拒绝，关闭一组不会摘掉另一组。会话历史区间 16+
      与 `session-layout.json` 保持不变

- [x] **影子写入可显式切到 8 条独立 Raft 日志（CLU-161）。** 新配置
      `cluster.replication.shadow_shards` 缺省 0 保持滚动升级兼容，示例新集群
      设为 8。每批一个事务，文档与最终 applied index 原子提交，结果只在提交
      后交付；快照按 thingName 过滤并拒绝夹带别组键。现已支持显式 RF=3：
      本地副本直接提案，非副本写只发一次不可模糊重试，Get/List 可在副本间
      回退且读前 Barrier；RPC 解码保持 `json.Number`

- [x] **影子同设备互斥由永久 map 改为固定条带（CLU-162）。** 旧实现每个
      写过影子的 thing 永久保存字符串键和 mutex；20 万唯一设备五轮约
      15.58--15.60 MB、201k allocations、13.6--15.9 ms。256 条 FNV-1a
      条带为 464 B、6 allocations、0.97--1.19 ms；按百万设备避免约 74 MiB
      常驻索引和百万级 GC 对象，同 thing 串行语义与 race 门禁保持不变

- [x] **首次 clientId 的限速桶不再单独分配小对象（CLU-163）。** bucket
      直接内联在分片 map 值中，20 万唯一 subject 五轮由约 112--119 ns、
      120--121 B、1 alloc/op 变为 104--113 ns、124--126 B、0 alloc/op。
      每项多约 4--6 B，换取百万冷连少约一百万个 GC 对象；满桶增量回收与
      backing map 换表逻辑保持不变

- [x] **会话同 clientId 互斥也改为固定条带（CLU-164）。** 1024 条带约
      8 KiB 固定常驻，替代写过会话后永不回收的 mutex map。20 万唯一
      clientId 五轮旧表约 15.58--15.60 MB、201k allocations、13.8--14.6 ms，
      新索引循环 464 B/op、6 allocations、1.09--1.19 ms；按百万持久设备
      避免约 74 MiB 索引与百万级 GC 对象，整批 apply/epoch 围栏 race 全通过

- [x] **TLS 认证短命载荷清零复用（CLU-165）。** 证书 DN、序列号、指纹与
      AccessKeyID 仍不进入长连接对象，但不再每次冷连单独分配；认证返回或
      早退 cleanup 时清零后放回 pool。10 万次生命周期五轮由 1,504 B、
      3 allocs、201--229 ns 降到 1,153 B、2 allocs、190--209 ns；敏感字符串
      不会被 pool 延长引用

- [x] **metadata 快照不再夹带 shard keyspace（CLU-166）。** 新流式格式排除
      Session/Queued，以及启用影子分片后的 Shadow 与各自 applied-index；恢复
      在一个事务里只替换 metadata 键，保留本节点 RF=3 数据。旧 bbolt 整库
      快照仍可读取，但其中 shard 键会被过滤，避免升级后反向覆盖

- [x] **百万键快照消除逐记录头分配并传播写失败（CLU-167）。** 10 万 metadata
      +10 万 session 的过滤快照输出 3,000,024 B，三轮约 14.1--15.6 ms；复用
      8 字节记录头后 allocations 从约 102k 降到 2,042。Session shard 快照此前
      会静默吞掉 writer 错误，现已修复并加回滚/故障门禁

- [x] **Shadow RF=3 历史全量副本安全裁剪（CLU-168）。** 启动已在
      metadata Barrier 之后；分片组成功后，在阻止影子读写的切换锁内，
      用 bbolt cursor 删除本节点非放置分片的影子。删除与布局指纹 marker
      同事务，失败全回滚、重启可重跑，完成后不再重扫百万键。20 万键
      保留/删除各 10 万约 44.9--46.4 ms；metadata 快照保留 marker 与
      剩余本地影子，不会把已删数据带回

- [x] **RF=3 二级/三级副本真正就地读写（CLU-169）。** `IsLocal`
      从“是首选 owner”改为“本节点承载任一副本”，避免本地副本还多跳
      一次 RPC，也避免历史数据裁剪错删合法的非首选副本。远程影子读现单列
      逻辑数、物理 RPC、回退次数与最终错误；写只发一次并单列错误

- [x] **默认读缓冲内联且放宽内核 TCP keepalive（CLU-170）。** 256 B
      初始读缓冲放入 `conn` 本体，TLS 认证连接生命周期由 2 allocations
      降到 1，B/op 保持 1,152；百万连接少一百万个 GC 对象。Go 接收 TCP
      连接的 15s 内核保活默认改为容量化 5m（可配）；百万空闲连接的
      理论探测频率由约 66,667/s 降至 3,333/s，MQTT keepalive 仍负责主要死链路检测

- [x] **会话提案合批请求容器复用（CLU-171）。** Access 侧与 shard leader
      二次合批过去每条逻辑写都分配 request、buffered channel 并复制一遍
	  已编码命令。现在每个组用最多 4096 个的有界 free-list 复用容器/
	  channel（不依赖会被 GC 整池清掉的 `sync.Pool`），同步等待期间
      直接引用调用方命令字节，完成前不返回所以不存在生命周期窗口；归还前
	  清空 clientId/data，并受 256 并发合批 race 门禁覆盖。Access 侧 64 逻辑写
	  稳态已为 0 alloc/op，约 28 B/逻辑写是那条物理批命令的连续输出

- [x] **shard leader 会话二次合并去掉完整状态反复解码（CLU-172）。**
	  用 canonical JSON 前缀快速读 op/clientId、零拷贝切分外层 batch，非标准/
	  转义 clientId 仍回退标准解码；用定长数组和 FNV 去重。64 个带 8 条订阅
	  的真实会话合并由约 1.56--1.70 ms、312,970 B、3,141 allocations
	  降至 421--447 us、98,415 B、2 allocations；剩余主体是必须交给 Raft 的
	  连续合并命令

- [x] **Ownership Claim 风暴有界背压与零分配选批（CLU-173）。**
	  每个 session shard 最多 8 个在途 Claim RPC，同 clientId 必须等前批完成；
	  请求 free-list 最多 4096，请求指针与 wire item 工作区最多与 8 个在途
	  批次一一对应。256 条选批由约 14.4--15.6 us、2,305 B、1 alloc 降到
	  14.4--15.7 us、稳态 0 alloc。模糊写失败仍不换副本，仅全批明确
	  `ErrNotLeader` 才能回退

- [x] **TLS 重连风暴改为 listener 有界 admission（CLU-174 / MQTT-131）。**
	  TLS 1.3 mTLS 全握手的无网络机制基准约 0.76--0.80 ms、160 KB、
	  1,513 allocations/条；并发度 1→2→4 时吞吐快速上升，512--1024 已进入
	  约 134--143 us/op 的平台。现在每个 TLS/WSS listener 默认限制为
	  `GOMAXPROCS×64`（最小 256、最大 4096），饱和后停止交付新 TLS 工作集，
	  让 listen backlog 背压。新增全/恢复/失败计数、在途/峰值/容量指标；
	  原先只定义却未调用的 `handshake_rate` 也已接到 TLS 前，被限流连接
	  不消耗握手工作槽。可控 listener race 门禁证明上限、限流顺序与
	  StopAccepting 不死锁

- [x] **Session proposal 从每 shard 串行等待改为有界 pipeline（CLU-175）。**
	  Access 侧过去提交一批后必须等整轮 Raft 返回才派下一批，8 shard 因而
	  最多只有 8 个物理提案在途；现在每 shard 最多 8 批并行交给 Dragonboat，
	  让其合并 WAL/传输。相同 clientId 仍严格等前批完成，小尾批最多等 2 ms，
	  request 缓存上限 4096、批工作区上限 8；queued/in-flight/peak/saturation
	  指标已进入建连 A/B。无网络门禁连续证明能到 8、绝不出现第 9 批且同设备
	  不乱序。五节点 RF=3 真实 mTLS 持久重连由 1,113.5 提升到 1,362.0
	  CONNECT/s，p99 794→581 ms，物理 Raft 提案 275→176。leader 也开 8 路
	  的受控实验反降到 603.6/s、713 个物理提案，已撤回；保留每 shard 串行
	  leader 合并以维持 Dragonboat/LogDB 的有效批次

- [x] **Access session 批收紧为 16 条，leader 仍合到 64（CLU-176）。**
	  新增 leader 宽度与截断原因计数后，6,000 条高压档确认大 Access
	  批作为不可拆的 stale 位图返回单位，使 64 位日志平均只装
	  49.16 条。分块后两轮平均宽度 53.13/53.40，物理日志
	  406→377/378，吞吐 1,707.1→1,848.5/1,832.2 CONNECT/s，p99
	  2,787→2,273/2,627 ms；零拒绝、零提案错误。同 clientId 跨批
	  串行、epoch fencing 和模糊写失败不重试均未改变。8 条分块实验
	  为 1,840.8/s、2,658 ms、372 条日志，但 Access 批升到 3,833、当前
	  排队 1,762 且在途批次逼近 320 上限，没有额外吞吐收益，已撤回
	  。又尝试保留队列顺序的 leader best-fit：满 64 条日志约从 95
	  升到 211--223，物理日志降到 364--369，但四轮中两轮出现 1/8 条
	  连接等 CONNACK 超过 10 秒；紧接着回切前缀合批即 6,000/6,000
	  零错误。百万连接目标不接受用极端长尾换平均日志宽度，已整体撤回。
	  `mqttbench` 结果现会记录 `firstError`，A/B 脚本遇到任何建连失败直接失败，
	  禁止再把部分成功轮当成性能收益
	  后续 6,000 条档又撤回三项无稳定收益的实验：Claim leader 提示命中约
	  4,700 次但 RPC 与吞吐未改善；Access 在途最小批强制 16 条降到
	  1,458.4/s；leader 有序双槽异步首轮 1,882.0/s，复测却有 1 条 CONNACK
	  超时、仅 580.8/s，且日志由串行对照 383 增到 415/439。当前仍保留
	  200 微秒 Claim tick、Access 最小批 8、leader 每 shard 串行前缀合批

- [x] **百万连接压测器去掉每设备 32 KiB 常驻缓冲（TST-201）。**
	  `mqttbench` 旧客户端每条连接永久持有 16 KiB reader + 16 KiB writer，
	  百万设备仅压测端就约 30.5 GiB，可能先于 broker OOM。现改为 256 B
	  内联流缓冲、按需增长，编码结果只保留到 flush 且随后释放。机制基准
	  五轮由 32,944 B / 5 alloc 降到 352 B / 1 alloc；4 KiB 报文的碎片读取、
	  粘包、增长、完整写与释放均通过 race。Linux 验收同时记录 load generator
	  的 runtime Sys、当前 RSS、逐秒 VmRSS 与内核累计 VmHWM

- [x] **重连压测 ticket cache 去掉百万个独立 LRU（TST-202）。**
	  仍按 clientId 隔离 TLS session，但改为 64 个固定锁分片直接存
	  `(clientId, serverKey) -> ClientSessionState`，不再为每设备创建 mutex、
	  map 与 LRU 节点。10 万设备五轮由约 53.4 MB / 838k allocations /
	  32--47 ms 降到 12.22 MB / 1.4k allocations / 5.2--6.6 ms；同设备复用、
	  跨设备/服务端隔离、删除与 1024 设备并发均通过 race

- [x] **证书 DN 常见字段内联、稀有字段按需分配（TST-203）。** Subject 与
	  Issuer 原来无论是否填写都各自常驻 8 个 string header；现在常见的 CN、
	  Country、Organization 保持零分配，其余字段仅出现时分配扩展。全部 8 个
	  Subject/Issuer 策略变量继续逐项覆盖。20,000 连接基线五轮由 1688 B/连接
	  稳定降到 1559--1560 B/连接；TLS 连接认证生命周期由 1152 B 降到 1024 B，
	  仍为 1 次分配，百万连接按 Go 堆约减少 122 MiB。尝试删除重复 Thing 字段
	  虽把结构体从 920 B 缩到 896 B，但实际仍落在 1024 B allocator 档且无收益，
	  已撤回，避免用结构体表面尺寸冒充容量改进

- [x] **CONNECT 分段耗时不再随长连接常驻（CLU-177）。** 四个耗时和三个
	  结果标记只在 CONNECT 结果事件发出前有用，改为池化 sidecar，发出后或
	  异常 cleanup 时清零回收。`conn` 主对象由 1024 B 分配档进入 896 B 档；
	  20,000 条连接五轮从 1558--1559 稳定降到 1430--1431 B/连接，百万连接
	  约少 122 MiB Go 堆。认证生命周期保持 1 alloc，五轮为 896 B/op、
	  143.7--145.6 ns/op；事件字段完整性、重复 cleanup 和 race 均有门禁

- [x] **空出站队列状态整体按需分配（CLU-178）。** Runtime 只常驻队列容量
	  与一个 sidecar 指针；第一条消息取 sidecar，第二条积压才取完整 ring，
	  完全排空后清引用并归还两者。20,000 条连接五轮从 1430--1431 降到
	  1350--1351 B/连接，百万连接再少约 76 MiB。单消息入队+出队五轮为
	  16.51--16.85 ns/op、0 alloc，仍快于旧 channel 的 21.32--25.10 ns/op；
	  FIFO、回绕、背压、关闭竞态和 sidecar 释放均通过 race

- [x] **证书策略上下文只由引用证书变量的连接保留（CLU-179）。** 编译策略
	  预计算是否引用证书序列号、Subject 或 Issuer；CONNECT 鉴权完成后，普通
	  Thing/ClientId 策略释放 128 B `CertContext`，连接事件需要的 CN 暂存在
	  CONNECT sidecar。把 `Context.Cert` 改为按需指针并重排 `Principal` 后，
	  `conn` 从 888 B 缩到 760 B，实际分配档从 896 B 降到 768 B；20,000 条
	  连接五轮由 1350--1351 降到 1222--1223 B/连接，百万连接约再少
	  122 MiB。证书变量发布授权、序列号授权、事件 CN 与 race 回归均通过

- [x] **长期连接只保留稳态传输事实（CLU-180）。** 握手耗时移入 CONNECT
	  sidecar，事件发出后回收；三个标准 ALPN 编成紧凑枚举，非标准值才侧挂；
	  WSS 的最大寿命和重定向地址只由 WSS 连接分配 extras。clientId 以
	  `AuthzCtx.ClientID` 为唯一副本，`ver` 与持久标记填入原有对齐空洞。
	  `conn` 实际分配档从 768 B 降到 704 B，20,000 条连接五轮由
	  1222--1223 降到 1158--1159 B/连接，百万连接再少约 61 MiB。
	  标准/自定义 ALPN、认证信息往返、WSS 到期重定向、管理快照与 race 均覆盖

- [x] **leader 会话合并只校验一次 JSON，并允许同设备顺序合入（CLU-181）。**
	  Access envelope 已完整校验，最终编码不得再次扫描最多 1 MiB 的子命令；
	  相邻批里的同 clientId 保留队列前缀顺序，在同一状态机事务内逐条应用并按
	  原位置拆 stale 位。64 条、每条 8 个订阅的微基准由 412--484 us 降到
	  212--223 us，保持 2 alloc、约 98.4 KB。五节点最终两轮 6,000/6,000、
	  零错误；backlog 免等待和旧写取消未形成稳定收益，均已撤回

- [x] **在线连接进入 Go 1.24 的 640 B 分配档（CLU-182）。** 保留公开
	  `Principal.Thing` 兼容自定义认证器，连接内部只留 `AuthzCtx.Thing`；读协程
	  直接编码到出站所有权缓冲，WSS 寿命取消函数移入已有 extras，broker 级
	  `max_write_batch` 不再逐连接复制。`conn` 由 688 B 压到 632 B，计入 8 B
	  malloc header 后由 704 B/op 降到 640 B/op；20,000 条五轮为 1095 B/连接，
	  百万连接约再少 61 MiB

- [x] **writer 单帧直接写队列所有权缓冲（MQTT-133）。** CONNACK、PINGRESP
	  与普通 ACK 不再先复制到每连接 `wbuf`；只有确实积压第二帧才合并，批量
	  系统调用语义不变。单帧五轮 65.5--77.7 ns/op、0 B/op、0 alloc；五节点
	  6,000 条持久 mTLS 为 6,000/6,000、零错误、1,644.2/s、p99 3,054 ms，
	  与相邻轮方向为正但不超出本机漂移，不宣称端到端百分比

- [x] **在线连接进入 Go 1.24 的 576 B 分配档（CLU-184）。** 多帧 writer
	  缓冲与 QoS 重试状态按需侧挂；CONNECT 分段、认证输入和稀有传输扩展共用
	  sidecar；远端地址紧凑保存，IPv6 zone 按需保留；keepalive 用有界 32 位
	  毫秒值。`conn` 568 B、实际 576 B/op，20,000 条五轮 1030--1031 B/连接，
	  百万连接相对 CLU-182 再少约 61 MiB。五节点 6,000 条持久 mTLS 全成、
	  零错误，1,703.6/s、p99 2,499 ms

- [x] **内联读缓冲 192 B，使连接进入 512 B 分配档（CLU-185）。** 常见控制
	  报文仍一次容纳，大报文继续增长到原 packet_size 上限。`conn` 504 B、
	  实际 512 B/op，20,000 条五轮约 966 B/连接，百万连接相对 CLU-184 再少
	  约 61 MiB。五节点 6,000 条持久 mTLS 全成、零错误，1,907.2/s、p99
	  2,309 ms

- [x] **连接进入 480 B 分配档（CLU-186）。** 读游标用有界32位；多帧合并
	  缓冲由 writer 池按 flush 借还；packet ID 计数器移入 QoS sidecar；写失败
	  复用关闭状态位。20,000 条五轮 934--935 B/连接，百万连接再少约
	  30.5 MiB；五节点 6,000 条持久 mTLS 全成、零错误，1,687.3/s、p99
	  2,707 ms

- [x] **可信 TLS 终结外移入口真正落地（CLU-187 / NET-017）。** 裸明文端点
	  不再被当作“已支持外移”：显式 `proxy_protocol: v2` 后，原始 TCP peer
	  必须命中非空 CIDR allowlist，header 缺失、畸形、超长、截断、未知 family、
	  重复/缺失证书 TLV 均 fail closed。私有 `0xE0` TLV 携带叶证书 DER，broker
	  自行计算指纹并完整恢复证书策略上下文；每次 CONNECT 仍按最新热视图复核
	  登记、吊销、Thing 与策略，标准 SSL verified/CN 位不能冒充身份。6000 条
	  单节点 clean 代理档全部建成、零拒绝：16,101.3 CONNECT/s、p99 233 ms、
	  Heap 增量 3,617 B/连接、runtime Sys 增量 4,555 B/连接、stack 2,135 B/连接。
	  后续全新进程轮出现 1,503--2,902/s 与约 2 秒调度长尾，证明 16,101/s 是
	  快轮而非稳定上限，不再宣称建连倍数；最差密度轮仍为 direct mTLS 的约
	  4.9x Heap、4.4x runtime Sys。该数字只算 broker，不包含外部终结器，
	  不能冒充端到端 mTLS 验收。
	  本轮 race 还抓到 CONNECT sidecar 回收与 takeover/吊销读取 `redirectTo` 的
	  竞态；稀有传输扩展已迁入原有原子 QoS sidecar，`conn` 仍为 480 B、20,000
	  条仍为 935 B/连接，定向 race 与全包回归均通过

- [x] **PROXY v2 增加终结器友好的紧凑指纹身份（CLU-188）。** `0xE1` TLV
	  接受 32 B 原始或 64 位十六进制 SHA-256，避免每次 CONNECT 传 DER 并做
	  `x509.ParseCertificate`；与 DER 同时出现时必须匹配。只有指纹时证书 DN 与
	  serial 变量为空，引用它们的策略按既有语义拒绝，Thing/ClientId 策略正常。
	  两轮 6000/6000、零拒绝；本机长尾漂移压过吞吐差异，不宣称提速，但最差
	  Heap 增量仅 717 B/连接，且该格式可由通用终结器直接构造。纯身份投影五轮：
	  DER+x509 为 1,358--1,362 ns、2,400 B、25 alloc；指纹为 38.5--40.6 ns、
	  0 B、0 alloc，确定性消除了约 35 倍 CPU 与全部短命分配

- [x] **Linux 突发建连复核并撤回 SO_REUSEPORT 实验（CLU-189）。** 在同一个
	  Linux aarch64 network namespace 内用 6,000 条 PROXY 指纹连接、2,048
	  并发交替 A/B；单 listen queue 两轮为 41,946.9/41,010.8 CONNECT/s、
	  p99 86/84 ms，8 个 reuseport queue 反而只有 35,465.3/30,957.5、p99
	  105/102 ms。首个冷轮曾给出相反方向，交替复测才排除热机噪声。多 socket
	  pump、配置项和平台分支已撤回，不把“高级手段”本身当优化。单 socket 的
	  1 对 8 acceptor 交替轮同样仅有约 3--4% 且分位方向不一致，旋钮也已撤回。
	  保留压测器注入同一份预构建 Linux 二进制以及跨 BSD/GNU/BusyBox 的
	  mktemp 修复。

- [x] **真实 Linux mTLS 冷连与 ticket 恢复基线（TST-207）。** Docker Linux
	  aarch64、4 vCPU、6.10.14 linuxkit、broker/loadgen 同 namespace，6,000 条、
	  2,048 并发：冷全握手为 5,098.1/s、p99 510 ms；共享 ticket 的第二波为
	  9,923.6/s、p99 297 ms、6,000/6,000 恢复、零拒绝，且仍重新执行 MQTT
	  认证/授权。握手 admission 扫 64/128/256/512 的吞吐为 5,243.5/
	  5,338.4/5,393.9/5,205.6，当前默认 256 已在拐点，512 还把 p99 拉到
	  688 ms，故不调默认。压测器原先两波只等 250 ms，会撞上生产默认的
	  `connect_rate_per_client=1/s`；MQTT 3.1.1 又把 0x9F 映成 0x88，曾造成
	  1,164--1,825 条伪“服务不可用”。现默认显式等待 1,250 ms，不放松服务端
	  防风暴配额，并在失败时打印 AuthFailed/Throttled/ViewStale/StoreFailed
	  归因。原始结果在 `connect-linux-docker.jsonl`；Docker Desktop 仍不是
	  五台独立 Linux，不能替代百万并发最终验收。相同环境扩大到 20,000 条
	  全握手仍 20,000/20,000、零拒绝，3,801.9/s、p99 935 ms；服务端 RSS、
	  runtime Sys、栈增量分别为 25,296/25,293/4,110 B/连接。按 RSS 机械外推
	  20 万条约 4.71 GiB 进程增量，但不含内核 socket，仍只作进入多机验收的
	  可行性判据。

- [x] **Linux密度探针推进到10万直连与20万broker核心（TST-208）。** 多源IP已接入
	  `connect-stage-ab.sh`。真实mTLS冷连的50,000与100,000条轮均全部建成、零拒绝；
	  10万轮为2,033.5/s、p99 2.19s，服务端RSS 22,973 B/连接。15万同VM轮因
	  broker+TLS loadgen占到约6 GiB并换页，只建成142,698、失败7,302；MQTT四类
	  拒绝均为0，失败行保留用于证明该环境边界。可信PROXY v2指纹档用8源IP成功
	  持有200,000/200,000、零拒绝，broker RSS仅5,220 B/连接；它证明broker核心
	  单节点密度，不包含终结器成本。首轮20万还暴露管理HTTP端口被设备socket
	  饿死；新增`-admin-source-ip`及密度脚本`ADMIN_SOURCE_IP`，mqttbench和curl
	  时间线均绑定独立源地址。功能测试与race通过。

- [x] **Linux多broker压测端口按四元组复用（TST-209）。** 五节点RF=3、4源IP的
	  20万轮原先稳定停在112,928条（4×28,232个临时端口），因为
	  `Dialer.LocalAddr`先执行`bind(sourceIP, 0)`并独占端口。mqttbench现对Linux
	  显式源IPv4设置`IP_BIND_ADDRESS_NO_PORT`，失败直接返回；真实socket门禁读回
	  选项值。相同5节点、RF=3、512并发复测为200,000/200,000 held、零错误，
	  38,478.8 CONNECT/s、p99 39.0 ms；159,990个Ownership Claim合成49,194次RPC，
	  全部零错误。该代理轮证明横向路径与端口容量公式，不替代真实mTLS及五台
	  独立Linux的最终百万验收。

- [x] **百万建连过程计数与conntrack预检（TST-210）。** 五节点RF=3代理档继续
	  抬到35万时，新增的5秒进度精确显示前10秒零错误建成261,854条，随后512个
	  在途连接整批停住并按10秒超时；现场`nf_conntrack_count=max=262144`，而
	  socket为524,690（同namespace每条流两端各一条），证明是Docker宿主状态跟踪
	  硬上限，不是broker认证/Ownership拒绝。mqttbench现报告started/completed/
	  held/errors/in-flight/速率；stage-ab实时透传并保存stderr；Linux两套密度脚本
	  开跑前按conntrack剩余量的80%预检，避免再把平台上限误报成broker边界。
	  后续20万快轮还抓到客户端已全部成功后两个broker被环境OOM杀死，而旧脚本
	  只警告“3/5节点有指标”并退出0；现已把全部broker存活和全节点结束指标改为
	  硬门禁。该轮40,032/s原始行保留作失败证据，不计入有效性能结果。

- [x] **Kubernetes GOMEMLIMIT 接线（TST-211）。** StatefulSet 显式经过
      镜像入口脚本，按 cgroup 内存上限设置 Go 内存软限制，并有接线测试。

- [x] **持久建连结束快照等待完整排空（TST-212）。** 6,000 次 CONNECT 的
	  `session_writes_total` 是 6,000，但旧脚本曾在客户端关闭后立即抓到
	  9,667 个 leader logical command；这不是重复提案，而是 6,000 条断开
	  Save 当时只完成了 3,667 条。`connect-stage-ab.sh` 现在等待连接数、Access
	  queued/in-flight 与 leader queued/in-flight 全部归零，30 秒未排空或少一
	  节点即整轮无效，并分别打印 CONNECT 与非 CONNECT 写。五节点 RF=3、8
	  shards、PROXY 指纹的 600 条机制轮精确闭合为 600+600=1,200；Linux 4 vCPU
	  三轮 6,000 条均精确闭合为 12,000、zero errors，CONNECT/s 为 8,514.5 /
	  10,232.2 / 9,888.7，中位 9,888.7，p99 中位 275 ms。它修正的是观测边界，
	  与旧 9,648.3/s 同档，不宣称热路径提速。

- [x] **百万冷连负载机复用只读TLS与拨号配置（TST-213）。** 固定
	  ServerName的冷连不再逐连接`tls.Config.Clone`；恢复轮仍克隆并安装按
	  clientId隔离的ticket cache，动态ServerName也不污染共享配置。默认路径与
	  每个显式源IP各预构建一份并发安全`net.Dialer`，Linux端口延迟绑定Control
	  回调仍随对应源IP保留。Apple M3 Pro三轮机制基准：TLS选择由54.4--59.5 ns、
	  480 B、1 alloc降到1.88--1.90 ns、0 B、0 alloc；源IP dialer由34.4--36.3 ns、
	  192 B、2 alloc降到3.71--3.72 ns、0 B、0 alloc。百万冷连少约641 MiB累计
	  分配和300万个GC对象。Linux五节点4源IP 6,000条真实socket全部成功、零错误；
	  mTLS复用版三轮中位3,914.0/s，而严格旧clone对照3,922.8/s，同档，故只登记
	  负载机GC减压、不宣称broker吞吐提升。1,000台跨节点ticket轮恢复
	  1,000/1,000，认证、Thing/策略与ownership路径仍完整执行。

- [x] **共享LoadBalancer百万验收与Kubernetes拓扑对齐（TST-214）。** 容量
	  overlay只暴露一个`openiotd-mqtt` Service，但旧聚合器硬要求五个不同MQTT
	  地址，并把每个20万loadgen片与一个节点峰值逐片对应；按README运行会被自己
	  的门禁拒绝，即使放宽地址数也会因LB散列而随机误判。密度材料现显式记录
	  `direct`/`shared-lb`：前者仍要求五地址并逐片核对；后者要求同一LB、五个
	  不同内部ADMIN/node_id、同一cluster_id，并以五节点`openiot_connections`
	  峰值之和覆盖一百万held。聚合器机制门禁证明4+6节点峰值可覆盖两个5连接片，
	  4+5会失败，共享LB材料也不能冒充direct；任一节点开跑前连接基线非零同样
	  失败，防止生产存量补足绝对峰值。Kubernetes README已改为可实际执行的
	  shared-lb命令，9090仍不加入公网Service。

- [x] **保持窗口末端逐连接应用层存活验证（TST-215）。** 旧`heldConns`只统计
	  曾收到CONNACK的连接；broker若在保持期内关闭socket，而压测器从不读取，最终
	  仍会把它算作held，服务端历史峰值也无法补上这个事实缺口。密度轮现在于共同
	  绝对终点后，对每条连接完成MQTT PINGREQ/PINGRESP，失败连接计入errors并移出
	  held，JSON写入`heldVerified=true`；五片聚合器拒绝旧材料。`net.Pipe`门禁以
	  8条正常连接和1条断连证明计数、关闭及清理语义；Linux五节点6,000条PROXY
	  指纹真实socket全部通过、零错误，约19,936.8 CONNECT/s；同一4 vCPU Linux
	  容器中的五节点RF=3完整证书认证mTLS复核也达到6,000/6,000、零错误、
	  3,548.1/s，末端PING在51 ms内全部往返。PING扫描每5秒另报
	  `wave=held-verify`进度，20万条
	  验收的最后阶段不再静默。该机制补强证据语义，不替代五台独立Linux的真实
	  mTLS百万终验。

- [x] **mTLS压测不再绕过MQTT证书认证（TST-216）。** 审计发现
	  `connect-stage-ab.sh`的direct mTLS虽然在握手层要求并验证客户端证书，MQTT
	  CONNECT却仍配置`insecure-none`；旧行只能量密码学和socket，不包含证书状态、
	  吊销、Thing与策略热视图。脚本现对direct mTLS与PROXY均显式使用`auth.mode:
	  cert`和通配压测策略，场景标为`mtls-cert-auth`；百万Kubernetes overlay也
	  显式锁定cert模式并加源码门禁，不再依赖默认值。修正后的Linux五节点RF=3、
	  6,000条为3,548.1 CONNECT/s、p99 1,159 ms、zero errors，6,000次末端PING
	  全部成功。跨节点ticket轮也恢复1,000/1,000、5,692.2/s、zero errors且
	  held PING全过，仍经过cert认证。原始文件中的旧`...-mtls-...`两行保留作
	  transport-only证据，不能与新行混用。

- [x] **TLS 密钥交换提供容量优先与后量子两档（NET-018）。** Go 1.24 默认
	  客户端与服务端共同支持时选择 X25519+ML-KEM；百万设备冷连时这笔成本
	  会同时落到 CPU、报文与 GC。设备 TLS/WSS 端点默认显式使用 X25519/P-256，
	  `post_quantum_key_exchange: true` 恢复 Go 默认混合组。Apple M3 Pro 串行
	  mTLS 五轮：混合组 755.8--759.1 us、约 160 KB/握手；容量档
	  673.3--717.0 us、约 147 KB/握手，约快 10%。三轮 6,000 真实 mTLS
	  容量档全部零错误，中位数 1,500.6 CONNECT/s；轮间 1,495.8--2,895.8
	  再次证明端到端须多轮且不能用本机单臂宣称 10% 收益

- [x] **百万连接多压测机使用不重叠 clientId 分片（TST-204）。** `mqttbench`
	  新增 `-client-offset` 并写入结果 JSON；Linux 密度脚本用
	  `LOADGEN_INDEX*CLIENTS` 自动生成编号起点。五台各 20 万时 index 0..4 正好
	  覆盖 0..999999。此前五台都用默认 `linux-density-c000000...` 会互相接管，
	  即使累计发起一百万次 CONNECT，也只能保留二十万并发连接

- [x] **百万连接五片使用共同绝对保持窗口（TST-205）。** 密度脚本新增
	  `START_AT_UNIX` / `HOLD_UNTIL_UNIX`，同步轮强制提前预置；mqttbench 在
	  建连完成后保持到共同终点，错过终点即失败。`verify-million-density.sh`
	  每片另存管理端`/healthz`；聚合校验固定五片、每片20万、五个不同`node_id`、
	  同一`cluster_id`、真实mTLS、Linux内核、窗口、区间、held总数、错误数和
	  服务端连接峰值。直连模式要求五个broker地址并逐片核对峰值；共享LB模式
	  要求一个入口、五个管理节点并核对峰值总和，避免把五次先后发生的20万、
	  地址别名指向同一节点、不同集群、不同分片形状或PROXY核心密度结果冒充验收

- [x] **官方容器按 cgroup 自动设置 Go soft memory limit（TST-206）。** 用户
	  未提供 `GOMEMLIMIT` 时，入口脚本取 cgroup/物理内存较小者的 75%，给
	  socket、page cache、mmap 与非 Go 内存保留 25%；显式数值和 `off` 均优先。
	  真实 shell 门禁覆盖自动、覆盖和关闭三条分支

- [x] **CLU-132：共识库的 tick 间隔接成了配置项，而 A/B 的结论是不要调小。**
      100 毫秒（默认）254.8 / 297.4 条/秒、20 毫秒 253.0 / 241.6、**5 毫秒
      塌到 60.8 / 81.8 并且几百条连接被拒**（tick 循环自己排队，心跳在墙上
      时间里仍然迟到，换届反复发生）。旋钮留着是为了这个结论可复现

- [x] 这一轮翻出来的三处缺陷都已修或已记：顶掉旧持久记录的那次删除从来
      没生效过（CLU-129，门禁固定种子集五个里红四个）、持久会话落盘失败
      仍回成功的 CONNACK（CLU-130，一次 6,000 条的压测里真的出现了 1,321
      条）、epoch 跨节点撞号（CLU-131，已加平手判据与指标，真正的修法要等
      ownership 服务）

## 影子更新的吞吐（CLU-127/154/190，2026-11-22，端到端组提交已实施）

结果表里是单节点 141 条/秒、集群 39 条/秒（阶梯量到的单节点高点是 187，见下）。
机制与 CLU-125 同类但更重，**而且它不走会话分片，所以 CLU-125 没有改到它**：

- `store.ShadowStore.Apply` 落盘用 `kv.Set(key, enc, true)`——`sync=true` 走
  `bbolt.DB.Update`，**连并发合并都没有**（`db.Batch` 才合并）
- `meta.LocalStore` 每条命令还要 `persistRevision(rev)`，也是 `true`
- 两次 fsync 都串在**单个**元数据组的 apply 协程里，每个节点各来一遍
- 那一处注释给的理由是「控制面的写入是人工操作的结果，丢失一次吊销的后果远
  大于一次 fsync」——对吊销与建设备成立，**对影子不成立**：影子是设备流量

- [x] 判定性验证完成（`tests/bench/shadow-attribution.sh`，数据
      `docs/baseline/throughput/shadow-sweep.jsonl`）— 单节点扫并发
      1/5/10/25/50/100：吞吐 132 / 157 / 161 / 165 / 187 / 185 条/秒，
      p50 7.5 / 31 / 61 / 148 / 253 / 526 ms。**并发涨 100 倍吞吐只涨 42%，
      延迟线性增长**，正是「某一级被串行化」的形状；并发 1 时服务时间 7.6 ms，
      恰好是两次 fsync 的量级。机制确认
- [x] 按 CLU-125 的同一招改元数据组的 apply：整批进一个事务，顺带把
      「冷层记录」与「applied index」这两次 fsync 合成一次（现在是分两次写、
      靠顺序保证崩溃窗口无害；进同一个事务则窗口消失）。注意元数据的 apply
      还会改**内存热视图**，而事务回滚不会回滚内存——不过任何 apply 错误本来
      就是致命的（节点会被停掉），所以这一点不构成障碍，但要写明白。另外它
      牵着 CLU-023 的陈旧度判定，范围比会话那处大。现已由 Dragonboat 的
      `Update(ents)` 直通一个同步事务，影子、冷记录与最终 applied index 同时
      提交；Change 与 pending 结果只在提交后交付。64 条真实 bbolt 机制基准
      三轮由逐条约 341--365 ms 降到整批 5.38--6.79 ms（约 50--68 倍）
- [x] 重跑 `tests/bench/shadow-attribution.sh` 并更新结果页。单节点阶梯由并发1
      的53.6/s升到并发400的11,661/s；三节点4分片并发800三轮为
      5,130 / 4,974 / 5,019/s。原始JSONL已入
      `docs/baseline/throughput/shadow-groupcommit-n1.jsonl` 与
      `shadow-prod-n3-sh4.jsonl`。完整 `make bench-e2e` 仍应在下一次发布基线时
      重跑；本轮影子专项和全仓测试已经完成
- [x] **结果表改登阶梯与多轮中位数**（TST-167）：单节点登11,661/s；三节点
      4分片登三轮中位5,019/s，不再引用固定10客户端的141/s或不稳定的旧区间

- [x] **压测器按职责拆文件，接线判定前移（TST-217）。** `tools/mqttbench/main.go`
	  原先 1,875 行一个文件，现拆为 `main`（旗标与结果）、`scenario`、`client`、
	  `stats`、`admin`、`tlscache`、`util`，没有行为变化。真正的修复是那条
	  「测量窗口内收到 0 条就报错」的判定：它同时承担了发现接线错误（扁平主题的
	  精确订阅不跨节点传播，ARCH-017）和刻意过载两件事，于是 `make bench-e2e`
	  在当前机器上**跑不完**——单节点 offered 30 万那一档投递确实会塌到 0，而
	  那正是这一档要记录的东西。现在接线在加压之前用一条带标记的探针判定
	  （跨节点要重试，兴趣与归属靠 mesh 周期通告），通过后记 `wiringVerified`；
	  窗口里的 0 条还原成「全丢」，而「一条都没发出去」仍然失败。`drain` 忽略
	  探针负载——按时间戳解它会得到一个五十多年的延迟样本，表现只是一个离群点。
	  门禁：`TestDrainIgnoresWiringProbe`、
	  `TestMeasureAllowsZeroDeliveryOnlyAfterWiringProbe`、
	  `TestMeasureRejectsSilentPublisher`

- [x] **建连那一栏改为多轮中位数，轮间空出 TIME_WAIT（TST-218）。** 「必须多轮
	  取中位数」此前只写在文档里，靠人记得；入库的 `cluster.jsonl` 里那个单轮
	  70.3 就是忘了的结果，结果页只好用一段话解释它为什么不算数。现在
	  `CONNECT_ROUNDS` 默认 3，每轮进 JSONL，中位数与区间由汇总给出。实装时
	  撞到一处本机限制：第 2 轮 12,000 条里只建成 4,127 条、5,870 个错误、速率
	  从 32,423 掉到 1,999——上一轮关闭的连接还占着临时端口（macOS
	  `net.inet.tcp.msl=15000`，即 TIME_WAIT 30 秒）。轮间因此默认空出 35 秒，
	  并对建成数低于九成九的轮整组作废。压测器本身仍如实记录部分失败：密度
	  验收要的正是失败明细，这条阈值只属于基线那条路径

- [x] **每连接内存测不出时不再给数（TST-219）。** 六次采样取最小值仍可能让
	  前后差为负——1,500 条时汇总表里印出过 −145 字节/连接。现在增量非正就
	  省略每连接那几项并给出说明；不夹到 0，因为那会让「测不出来」和「几乎
	  不占内存」长得一模一样。绝对水位照常记录

- [x] **阶梯可置空，环境记录加负载（TST-220）。** 三个阶梯变量此前写的是
	  `${VAR:-默认}`，而 `:-` 对空值也取默认，于是 README 里「置空则不跑」
	  根本做不到。`env.json` 现在记 1 分钟平均负载：压测器与被测进程共用一台
	  机器，两轮对不上时这是第一个要看的字段

- [x] **阶梯的丢弃列必须与错误列并排读（TST-221）。** 排查「同一档基础级
	  两轮分别丢 0.00% 与 10.83%，而 p50 都是 0.09 ms」时查出来的：出站队列
	  满时 broker 按设计断开慢订阅者（MQTT-035），于是高档位量到的是订阅者
	  死得多快，不是吞吐。单节点 15 万那一级丢 65.89%、同一行 `errors=98`
	  ——100 对里 98 对的订阅者已经被断开。汇总表此前**不显示错误数**，那一行
	  看上去就是一个吞吐拐点。现在错误列与丢弃列并排，有错误的级单独点名，
	  并写明零丢弃上限只能在 `errors=0` 的级里取

- [x] **定速发布者显式错开相位（TST-222）。** 一百个每秒千条的发布者同时
	  起跑会在同一毫秒边界齐发，服务端看到的是每周期一百条的突发。旧实现里
	  这件事是偶然成立的（建连与订阅串行，第 i 个发布者天然晚几毫秒）；
	  TST-217 把全部建连提前到统一探完接线之后，那层偶然性就没了，所以按
	  序号显式分配周期内相位

- [x] **影子吞吐改按并发阶梯登记，并补齐三节点那条曲线（TST-223）。**
	  此前只有单节点阶梯，结论「影子被串行化在 apply 那一级、加并发没用」被
	  当成了整条路径的结论。补测三节点同一条阶梯后形状**相反**：单节点并发
	  1→100 恒在 111–119 条/秒（113.4 / 118.5 / 119.1 / 114.0 / 114.1 /
	  110.9），而三节点从 46.6 一路涨到 672.4，并发 100 时是单节点的 6.1 倍且
	  仍未到顶。历史上公开的 39 条/秒对应三节点并发 1 到 5 之间那一段（本轮
	  同位置 46.6 与 91.1），不是上限——阶梯高点是它的 17 倍。
	  **单节点没有跟着涨**是一处待归因的缺口：它走 `cluster.SingleReplica`，
	  CLU-127 的整批 apply 在上面没有体现；并发为 1 时服务时间 8.73 ms，倒数
	  正好是 114 条/秒，说明并发请求之间没有任何有效合批。
	  `shadow-attribution.sh` 同时修掉三处：硬编码仓库路径改为按 `$0` 定位、
	  macOS 自带 bash 3.2 不支持的负数数组下标、以及**缺少端口预检**——上一轮
	  残留的节点仍占端口时，新节点绑不上即退出而 `/readyz` 被旧进程应答成功，
	  整轮静默压在旧节点上，症状只是一个无线索的 401

- [x] **走共识那两栏改按并发阶梯登记（TST-224）。** 排查「集群持久建连只有
	  1,183 条/秒，是不是框架问题」时发现：那个数是按并发 256 量的，而该并发
	  根本没把这条路径压饱和。同参数（3 节点、8 分片、6,000 条）阶梯为
	  256→1,155.7、512→1,922.1、2048→**3,151.8**，差 2.7 倍；并发 2048 下三轮
	  确认为 2,976.4 / 3,227.0 / 3,269.5（中位 **3,227**，离散 ±5%）。影子同样
	  随并发上升。两栏的发布值现在都把并发写进场景。阶梯里并发 1024 那一级只
	  建成 3,697/6,000、p99 3.47 秒，是降级级而不是拐点——高并发下尾部不稳是
	  真实约束，与仓库里「偶现一条 CONNACK 超过 10 秒」同形状

- [x] **影子专项已在单机三进程环境压出稳定容量（TST-223 续）。** 真正缺口是
	  standalone `ShadowStore.Apply` 绕过 `meta.LocalStore` 组提交，仍然每更新一次
	  同步事务；改用bbolt合并事务后并发50由113.2升到2,129.8/s（18.8倍），
	  并发400为11,661/s。事件时间线原来每个Meta事件另做一次`f.Sync()`，改成
	  100ms/256条有界批同步后，三节点2分片峰值由约2,974升到3,921/s。
	  分片A/B进一步得到4分片三轮稳定约5,000/s，覆盖了当时默认
	  `shadow_api_rate=4,000/s`；8分片虽达到4,010/s但p99为1.09秒，证明同盘上
	  Raft组越多不一定越快。随后解除影子被会话`uint64`结果位图误限的64条leader
	  合批上限，改为影子专用256条；故障路由完成后五节点4分片RF=3、真实mTLS
	  同机两轮60秒长稳达到15,896--16,165/s，约96万次发布均与accepted逐条相等；
	  默认全局配额为8,000/s，按保守轮保留约50%本机长稳余量；聚合型全局速率
	  已按Raft成员数本地等分，五节点不再放大为40,000/s。五台独立Linux磁盘仍是
	  最终外部生产验收项

- [x] **影子生产准入真正按全集群8,000/s分摊（ARCH-032第一阶段）。**
	  `ShadowAPIRate`这类subject为空的聚合型全局速率按当前Raft成员数等分；
	  五节点每节点1,600/s，成员增加时旧桶余额立即钳制，后台每秒刷新成员数，
	  热路径只读原子分母，实际分母由`openiot_quota_global_rate_members`暴露。
	  控制台仍展示全集群8,000而非本地份额。剩余的周期
	  再均衡用于回收流量偏斜下的闲置额度，不影响防止N倍过载这一安全边界；
	  每clientId类全局配额也不能用整数除法解决，仍需一致哈希或协调者

- [x] **补齐真实五机影子生产验收入口（TST-229）。** 新增
	  `shadow-production-linux.sh`直接压已部署集群，不再由本机脚本伪装多机；
	  它核对五个不同node_id、同一cluster_id、4分片/RF=3、唯一leader、全局
	  配额分母、60秒吞吐/p99/零错误/逐条accepted及合批宽度，并保留五节点
	  前后metrics。容量轮要求逐节点overview确认`shadow_api_rate=0`，结束后恢复
	  8,000/s。独立验证器已有接受完整证据、拒绝重复leader与错误RF的假材料门禁，
	  `make bench-verify-test`执行。门禁还强制归档五份主机证据，要求machine-id
	  与数据盘/云卷ID分别唯一，并用假证据覆盖重复主机、重复磁盘与节点错配；
	  不同卷ID仍不能代替底层存储阵列故障域核查。可选的配对
	  `FAILOVER_HOOK`/`RESTORE_HOOK`会进一步从非副本Access
	  持续发压并停止真实leader，门禁5秒恢复、3秒accepted断档、99%成功率、
	  版本1→2与终态守恒，并恢复旧节点、核对身份、分片ready、持久化applied
	  index追平及从恢复节点读到version 2；它不擅自SSH（TST-230）。真实五机结果和
	  独立五机长稳与存储故障域证据仍待外部环境

- [x] **两个归因脚本补齐轮间资源释放（TST-225）。** `connect-stage-ab.sh` 加
	  `TIME_WAIT_GAP`（连续第三轮曾只建成 2,802/6,000、量到 260.9 条/秒，真因
	  是压测端拿不到本地端口而不是服务端）；`shadow-attribution.sh` 的 cleanup
	  改为等端口消失再退出，并加端口预检、`NODES=1|3`、`SHADOW_SHARDS` 与
	  `LADDER` 参数，同时修掉硬编码仓库路径与 macOS bash 3.2 不支持的负数数组
	  下标

- [x] **影子生产门禁补齐可靠响应通道（TST-231）。** 服务端accepted/rejected
	  本来按QoS 1发布，但旧压测器只以QoS 0订阅；高负载下响应可在出站队列被
	  丢弃，形成“Raft提交成功、proposal errors为0、客户端却歧义超时”的假写入
	  瓶颈。`mqttbench`新增独立`-shadow-response-qos`，对所有QoS 1响应（包括迟到
	  token）逐条PUBACK，并在JSON记录口径；生产容量与故障轮固定QoS 1，历史归因
	  默认QoS 0保持可比。Linux同容器五进程的QoS 0严格长稳基线为14,753.3/s、
	  p99 50.58ms、885,744条零错误；24K/s过载档因338--1,034个响应超时已明确
	  标为无效容量证据。进一步分段计数发现压测器的响应期限参数误接到普通
	  QoS ACK循环，影子仍硬编码5秒；修正后歧义超时立即停止该thing写流，生产
	  期限20秒覆盖10秒apply加5秒拨号预算。非leader本地副本也改为直接取leader
	  状态机结果，不再等接入follower追平；读路径已有Barrier。一容器五进程
	  Linux安全长稳档现为800并发、**24,892.1/s**、p99 55.77ms、最大188.57ms、
	  accepted最大断档142.94ms、1,495,660条逐条相等，较旧14,753.3/s严格档提高
	  约68.7%。1,600档虽零错误24,276.4/s，却有9.76秒全局断档；1,200档虽
	  26,987.5/s且合批144.22，却有10.04秒单请求尾部。生产验证器因此同时新增
	  1秒最大断档与1秒单请求最大延迟门槛，并把合批下限128调为96，避免为批次
	  数字把系统推入长尾。阶段指标进一步证明1,200并发复现轮的10秒尾部来自
	  Raft proposal/WAL：服务>1秒11次，proposal>2.5秒5次，而193,677次
	  `WaitCommitted`没有一次超过1秒、最大276.62ms，writer/入队也全为0；真实
	  五台独立Linux/磁盘仍待外部验收

- [x] **补齐集群接线与兼容面的拒绝分支用例，门禁覆盖率回到门槛之上
	  （TST-226）。** 整体覆盖率此前 83.44%，低于 85% 的门槛——缺口集中在这
	  一轮新增最多的两个包（`internal/server` 70.0%、`internal/cluster`
	  79.3%）与兼容面（`internal/awsapi` 66.8%）。补的全是**拒绝分支**：
	  所有权关闭后的四个入口、未启动的组做成员变更、分片号越界、布局不一致、
	  放置表的六种无效输入、兼容面列举与解绑的参数校验、证书状态与角色别名
	  与自有 CA 的读改删、WebSocket 与控制台两处帧解析的十余种畸形帧、
	  PROXY v2 的十六条拒绝、会话 save 的队列三态与 epoch 围栏、expire 的
	  分片归属过滤。后续影子故障路由、恢复观测与全局配额代码一度令整体覆盖率
	  回落到84.4%；补上非副本Access的leader冷解析/缓存失效真集群用例，以及
	  Shadow Raft写入后ready/leader/applied-index指标用例后，当前为**85.3%**。
	  严格档mqtt/authz/shadow分别为98.0%/97.9%/95.6%，`make gate`各阶段全绿。
	  过程中查出两处与覆盖率无关的问题：`forwardSessionRead` 与
	  `forwardOwnershipClaim` 是合批落地后的**死代码**（接收端仍保留，滚动
	  升级时旧节点还会发），以及自己写的两节点用例一度让
	  `TestMultiProcessRaft` 在全量插桩下变红——四套 NodeHost 同处一个测试
	  二进制，已合并为共用一个集群

- [x] **分片布局文件的 rename 之后补上目录 fsync（TST-227）。** 评审
	  `ensureShardLayout` 时发现：它做了临时文件 fsync 与原子 rename，但没有
	  同步目录项，而同仓库 `internal/node/datadir.go` 与 `internal/store/swap.go`
	  的原子写都做了这一步。那个文件是分片放置的不可变锚点，丢了它下次启动
	  会把改过的配置当成首次布局静默接受

- [x] **单机元数据写入改为组提交（CLU-190）。** 排查「单节点影子吞吐不随并发
	  上升」时定位到：`LocalStore.Apply` 全程持 `s.mu`，锁里包着一次同步落盘
	  事务，并发调用一条也合不了批。先量再修（CLU-125 的教训）：探针
	  `TestLocalApplyRate` 给出并发 Apply **160** 条/秒对整批 **2,628** 条/秒
	  ——16.4 倍的余量都在这一层。改为组提交之后 apply 层 160 → **1,318**
	  条/秒（8.2 倍，64 条命令合成 2 个事务），端到端单节点影子
	  115 → **160** 条/秒（+39%），并发 1 的服务时间 8.73 → 5.91 ms。
	  改完这一层时端到端**仍然不随并发上升**（并发 1 到 100 都是 154 到 166），
	  当时记作 `[~]` 并留了「上游还有一处串行、尚未定位」——与 CLU-126 那一轮
	  同一形状（apply 不再是瓶颈，剩下的在上游）。那处已于 2026-11-23 定位，
	  见本条末尾的补记，因此改记 `[x]`。
	  实装中撞到两处必须写下来的约束：**固定合批窗口会让节点起不来**（启动期
	  `Registry.Restore` 逐条串行调 Apply，200 微秒窗口乘以上万条记录直接吃光
	  就绪预算），以及**无条件开写事务会死锁**——`Restore` 在打开的 bbolt 读
	  游标里调 Apply，而写事务扩文件时要拿 `mmaplock`，那把锁要求没有打开的
	  读事务，实测 worker 卡在 bbolt 的 mmap 上。所以只有带记录或带影子的命令
	  才进合批，且这条路径不持久化 revision（与旧语义一致）

	  **2026-11-23 补记：上游那处串行已经定位并修掉**（影子写只在本节点就是
	  shard leader 时才本地 Apply，否则整条转发给 leader，见
	  `internal/server/cluster.go`）。旧路径只判断「有本地副本」，于是接入落在
	  follower 时先把提案转给 leader，leader 提交之后还要同步等**这个
	  follower** 的本地状态机追平——那一步把并发压在了单副本的 apply 速度上。
	  单节点影子阶梯因此从「并发 1 到 100 恒在 154–166 条/秒」变成线性扩展：
	  并发 1 为 61.8、50 为 2,787.6、200 为 10,136.9、400 为 **12,489.9**
	  条/秒（p50 26.8 ms、p99 58.6 ms、零错误、零 proposal 错误）。
	  CLU-190 的组提交是这条路径的前提，两处合起来才有这个结果

- [x] **本轮评审的四处修正（TST-232 至 TST-234）。** 读新改动时查出的，都不改
	  功能：
	  - `internal/broker/pubsub.go` 与 `internal/shadow/replicated.go` 新增的
	    两处 `time.Now` 缺少契约豁免注释（保留主题的服务耗时、`WaitCommitted`
	    的本地副本追平耗时，都属契约列出的「超时」用途），`make contract` 红
	  - `TestShadowLoopAcknowledgesQoS1Response` 有竞争：先发应答再关 `stop`
	    时两条分支的断言不同（TST-232），改为先关 `stop`——被测协程此刻阻塞在
	    `recv()` 上，关它不会打断，而处理完应答回到外层 select 必然看得见；
	    等待上限 2 秒 → 5 秒
	  - `TestMultiProcessRaft` 用「恰好多了一条」断言失去多数派后的转发结果，
	    而歧义写可能二次提交（命令不带 ID，CLU-124），改为「杀节点前记下条数、
	    之后断言未变化」（TST-233）
	  - `make cover-check` 的整体那一跑把 `go test` 输出丢进 `/dev/null`，任何
	    包失败都只剩一行 `Error 1`（TST-234），改为落临时文件并在失败时打印
	    `FAIL`/`panic` 行。另外 `internal/store/shadow.go` 顶上那段注释还写着
	    已经不存在的 per-call sync 标志，按现在的落盘路径重写；`make clean` 与
	    `.gitignore` 补上 `mqttbench` 与 `*.test`

- [x] **影子阶梯重测并更新三处文档（2026-11-23）。** 上一轮登的两个「阶梯高点」
	  都不是高点：单节点停在并发 400、三节点 4 分片停在 800，而两边那时都还在
	  涨。本轮各自向上压到回落为止，并按 TST-218 复测三轮：
	  - 单节点并发 800 为 **14,314.2 条/秒**（三轮 14,314.2 / 14,489.9 /
	    13,670.5，离散 ±3%），p50 53.1 ms、p99 95.4 ms、零错误；并发 1600 吞吐
	    不变而 p50 翻到 110 ms，是排队不是增产，所以高点在 800
	  - 三节点 4 分片并发 3200 为 **15,282.3 条/秒**（两个零错误轮取低值，另一轮
	    15,537.2；第 2 轮 14,415.1 带 367 次 proposal 错误，按 TST-221 整轮
	    作废），p50 198.3 ms、p99 293.0 ms，合批 218–227 条逻辑写／条物理日志；
	    并发 6400 降到 14,371 且 p50 翻到 412 ms
	  - **未启用 `shadow_shards` 的三节点另登一档**：高点在并发 50 的 337 条/秒，
	    此后随并发**下降**（并发 400 为 219、p50 1.4 秒）——单条元数据日志饱和
	    后纯排队。这一档此前没有登过，而默认值就是 0，漏了它读者会以为集群
	    开箱即是上面那一档
	  跟改的文档：`README.md` 与 `README.en.md` 的影子行与读表须知、
	  `docs/baseline/throughput.md`（两张结果表、百万设备余量表、新增一节
	  「影子：单节点 1.43 万/秒，三节点 4 分片 1.53 万/秒」、CLU-127/154 那一节
	  里已过期的三条推论）、`CLAUDE.md` 第 6 节第 19 条、
	  `deploy/k8s/README.md` 的能力表与分片数选择。原始 JSONL 入
	  `docs/baseline/throughput/shadow-leaderroute-{n1,n3-sh4,n3-unsharded}.jsonl`。
	  `deploy/k8s/README.md` 里 4 分片对 8 分片那段 A/B 是合批上限 64 时期
	  的，8 分片未在新代码下重测，所以那段改成「结论是 4 优于 8，而不是那两个
	  绝对值」

- [x] **持久CONNECT换届窗口的确定未发送批次安全重路由（CLU-191、TST-235）。**
	  leader二次合批入队时仍是leader、真正提交前已经转移时，旧代码把尚未调用
	  Dragonboat的一批压成普通`ErrNotLeader`，高并发启动轮会把41--64个物理
	  提案放大成223--357个`StoreFailed`。提交前复查现返回
	  `ErrRequestUnsent`，Access只对这类可证明未发送的请求等新leader后重路由；
	  `SyncPropose`之后的歧义错误不重试。三节点明文两轮4,061.7/4,178.1条/秒、
	  p99 717/648ms；五节点RF=3、真实mTLS跨节点ticket恢复的生产安全档（并发
	  1,600）为3,708.5条/秒、p99 736ms、6,000/6,000且零错误，超过默认全局
	  3,000/s配额。并发2,048虽有3.73--3.92k/s但p99约1.02秒，不登记为安全档。
	  复查有两处且判据一致：合批出队前，以及跨节点转发的接收端入口——后者是换届期
	  最常见的一种，原先仍压成`ErrNotLeader`，白白漏掉。等待侧接受「本副本再次
	  当选」（复查失败最常见的形态是「此刻无leader」，只认换人会白等满applyTimeout
	  才失败，比不重路由更糟），判据是`TestSafeRerouteAcceptsReelectedSelfReplica`。
	  启动期会话过期清理同时容忍`ErrRequestUnsent`：它现在会从`ProposeShard`漏出来，
	  少列一个就把换届瞬态变成启动失败（CLU-118）。

- [~] **持久CONNECT五机生产门禁与换届可观测性（CLU-192、TST-236）。** 会话
	  分片新增逐副本ready/leader/applied-index指标，CLU-191的安全重路由按本地与
	  远程来源计数，使“换届被吸收”不再与proposal error混在一起。新增
	  `connect-production-linux.sh`直接验五个不同node/machine/disk、同一cluster、
	  8分片RF=3与唯一leader，固定6,000条/并发1,600的持久mTLS跨节点恢复轮；要求
	  末端PING全活、冷/热Accepted精确12,000、TLS full/resumed精确6,000/6,000、
	  proposal error为零、至少3,000/s且p99/最大耗时不超过1秒。离线验证器的假证据
	  门禁已覆盖p99超标、恢复不完整、重复leader、错误RF与applied index分歧。
	  生产轮固定不做setup，分页逐项证明6,000台PREFIX设备及策略已预置，并按DER
	  指纹核对证书ACTIVE/策略绑定；RF=3轮还必须实际观测到Claim携带会话快照且远程
	  读/Claim零错误。队列排空后要求每分片三个副本的持久化applied index在30秒内
	  收敛。五台独立Linux实跑仍待外部环境，不能由本机五进程结果替代。
	  最终工作树的本机五进程三轮为4,078.2/3,815.9/3,727.6/s（中位3,815.9），
	  p99 771.7/814.4/931.8ms，最大917.1/1,117.4/1,070.3ms；三轮6,000条末端
	  PING与TLS恢复均为6,000/6,000，proposal/远程读/Claim错误全为零。健康轮仍有
	  极少数1.07--1.12秒样本，所以门禁保持p99≤1秒、单次最大防失控线为1.5秒。
	  **缺的是五台独立Linux/独立磁盘/真实网络的实跑**：脚本与离线聚合器已就绪
	  并由假证据验收，但本机五进程只证明机制与下界，按第2.2节不足以记`[x]`
	  （同种情况的先例是CLU-144那条Linux百万连接入口，它至今记`[ ]`）。

- [x] **持久会话建连：一条 Raft 日志从 64 条加宽到 512 条（CLU-193、TST-237）。**
	  瓶颈不是在途提案数而是**物理日志条数**——同机多进程上它就是 fsync 次数，而
	  一条会话命令只有几百字节。三节点、6,000 条、并发 2,048、同一台机器：64 条
	  上限时 4 分片 4,376 条/秒（12,000 条逻辑命令用掉 204 条物理日志，其中 135
	  条被上限截断）、8 分片 3,791、16 分片 3,166；放到 512 条并把 Access 侧在途
	  批次由 8 提到 32 之后，**4 分片 10,273 条/秒**（3 轮中位数，区间
	  9,963–10,623、p50 147–169ms、p99 316–373ms）、8 分片 7,060（3 轮中位数，
	  区间 6,550–7,976），物理日志由 204 条降到 49–52 条。非持久那一臂不受影响（15,210/13,924，会话写仍为 0，
	  CLU-128 照旧）。64 这个上限的由来是状态机判定结果是一个 uint64 位图；现在
	  按条的位图走 `ShardEntry.ResultBits`，而每个请求自己那一段仍不超过 64 位，
	  所以**跨节点回传的线上协议没有变**。位图回少了位时报错而不是当作「没被围栏
	  拦」（那是静默覆盖）。在途取 32 而不是实测更快的 96：在途乘分片数必须留在
	  对端连接池的 256 条之内，否则退回每条转发一次 TLS 握手（CLU-120）。
	  原始数据 `docs/baseline/throughput/connect-persistent-wide-merge.jsonl`，
	  `make gate` 与 `make cluster-test`（含 TST-160、杀 leader）均已通过。

- [x] **leader 车道的有界流水线：试过，无效，不保留（CLU-194）。** 每分片 4 到 8
	  条物理提案同时在途之后 4 分片从 4,376 掉到 3,262——车道一有空位就把队列打散
	  成小日志（物理日志 204 → 406）。补上「有在途时小批再等一两个周期」只回到与
	  串行持平（7,983/7,449）且峰值在途仅 4 到 5。宽度放开后车道是供给受限，这条
	  路径上不留那套实现，只留结论。

- [x] **全量重测基线并更新四处文档（2026-11-28，TST-163 至 TST-169、TST-221）。**
	  `make bench-e2e` 两组各一次独立调用（`MODE=standalone` / `MODE=cluster`，
	  中间冷却），加持久建连 3 轮与两条影子阶梯：
	  - **第一轮整组作废。** Chrome 的后台进程占着约 0.4 个核，`loadAvg1m` 4.04，
	    结果是基础档 offered 10 万就丢 **9.01%**、15 万那一级丢 31.52% 带 15 个
	    错误、建连掉到 22,116 条/秒。机器静下来（`loadAvg1m` 1.65）之后同一份
	    代码基础档零丢弃、20 万仍零丢弃、建连 24,911。**判据照 TST-169 那条：
	    两轮对不上时先看 `loadAvg1m`，不是先看代码**；作废那一轮不入库
	  - **机器一静，默认阶梯的级距就太粗，上限一度只框得出一个区间。** 单节点
	    `PAIR_LADDER` 是 15/20/25 万：20 万零丢弃零错误而 25 万丢 33.07% 带 33 个
	    错误，于是只知道上限在「≥20 万、<25 万」之间。补跑 22.5 万与 24 万两级才
	    取到：**22.5 万零丢弃零错误**，24 万丢 47.89% 带 52 个错误。集群同节点那
	    一档更极端——`LOCAL_LADDER` 只有一级，**它量到的「上限」必然等于那一级**；
	    补的 17.5 万与 20 万都被污染（40 与 37/80 个错误，按 TST-221 作废），所以
	    **同节点本轮登的是下界 15 万**。跨节点补 13 万（干净）与 14 万（15 个错误）
	  - **入库值**：单节点 QoS 0 零丢弃上限 **225,005 条/秒**（p50 1.30 ms、
	    p99 6.84 ms）、QoS 1 压 10 万 99,997 零丢弃、扇出 100,007、建连非持久
	    **24,911**（3 轮中位数、区间 24,013–35,913）、每连接内存 **2,315 字节**、
	    影子阶梯高点 **13,392**（并发 800、3 轮中位数、区间 12,982–13,467）；
	    三节点同节点 **150,004**（下界）、跨节点 **130,002**（下界）、QoS 1 跨节点
	    4 万零丢弃、跨节点扇出 100,000、建连非持久 **23,185**（区间
	    21,951–23,202）、建连持久 4 分片并发 2048 **10,461**（区间
	    10,380–10,619、p99 255–309 ms、222–240 命令/物理日志）、影子 4 分片高点
	    **16,652**（并发 3200、3 轮中位数、区间 15,691–16,749）
	  - **消息面那几个数比上一版高，而那不是代码**：这两版之间改的是会话合批
	    （CLU-193）与影子落点，消息热路径一行没动。持久建连 10,461 对 11-23 的
	    10,273、影子两栏 13,392/16,652 对 14,314/15,282，都在轮间离散内——**区间
	    重叠就不宣称变化**，这一条同样适用于单节点建连低于上一版的 33,321
	  - 未重测的两档照原样保留并标了日期：`shadow_shards: 0` 的 337 条/秒与
	    8 分片持久建连的 7,060 条/秒（均为 2026-11-23）
	  跟改的文档：`README.md` 与 `README.en.md` 的基准表与读表须知（新增「对机器
	  是否空闲极其敏感」一条）、`docs/baseline/throughput.md`（新增首节
	  「第一轮因机器不静而作废」、两张结果表、三条路径表、建连与影子两节、百万
	  设备余量表、与内存基线那一节）、`CLAUDE.md` 第 6 节第 19 条与第 7.7 节的
	  当前公开值、`deploy/k8s/README.md` 的能力表与建连速率行、
	  `tests/bench/README.md` 的三个阶梯旋钮说明。原始 JSONL 入
	  `docs/baseline/throughput/`：`standalone.jsonl`、`cluster.jsonl`、
	  `standalone-ladder-ext.jsonl`、`cluster-ladder-ext.jsonl`、
	  `cluster-local-ladder-ext.jsonl`、`connect-persistent-rerun.jsonl`、
	  `shadow-rerun-n1.jsonl`、`shadow-rerun-n3-sh4.jsonl`，环境记录
	  `env.json`（单节点，loadAvg 1.65）与 `env-cluster.json`（集群，4.38）

- [x] **门禁在 CI 上的不稳定：2 秒耐心值与两处真实时序假设（2026-11-28）。**
	  症状是「打了 tag 却没有镜像」：`release.yml` 的 `image` 与 `binaries` 都
	  `needs: gate`，而 v0.0.1 那一轮 gate 在 `test-race` 失败，两个任务 skipped
	  ——没推 ghcr，也没建 Release。往前翻，门禁已经红了六天，而**每次红的用例
	  都不一样**：
	  - 11-23 `TestShutdownDuringDeliveryDoesNotPanic`、`TestTakeoverKeepsLiveSubscriptionState`
	  - 11-26、11-28(tag) `TestShutdownDuringDeliveryDoesNotPanic`（tag 那轮 6 轮里红 4 轮）
	  - 11-27 `TestOfflineQueueIsNotRedelivered`（`i/o timeout`）、`TestTLSQuorumSnapshotAndDrain`
	  - 11-28 nightly `TestShutdownDuringDeliveryDoesNotPanic`、`TestApplyBatchMergesConcurrentWrites`

	  失败时长清一色 2.00/2.01 秒——全部撞在同一个值上：**全仓库的测试等待都写
	  死 2 秒**（harness 的读写 deadline、`expectClosed`、各处轮询上限）。这个值
	  在开发机上够，在 CI 上不够：runner 是 4 核共享机，门禁又连着跑 `-race` 与
	  覆盖率两种插桩（`cover-check` 紧跟 `test-race`，资源还没回落——Makefile 里
	  那段注释早就写了这一点）。**本机复现不了**：单独跑、`GOMAXPROCS=4` 加
	  `-race` 连跑五次、带覆盖率插桩跑，全绿。

	  改法：`internal/broker/harness_test.go` 立一个 `testPatience`（默认 30 秒，
	  `OPENIOT_TEST_PATIENCE` 可覆盖），broker 侧 29 处真实时钟等待改走它，
	  `internal/meta`、`internal/server`、`internal/trace` 同形状的 8 处一并改。
	  **注入时钟的 `clk.advance(2s)` 一处没动**——那是逻辑时间，用例靠它跨配额
	  窗口与定时器，混起来改会改变被测行为。放宽耐心值不削弱判据：这些等待要么
	  等到、要么说明真卡住，中间没有「慢一点但仍然正确」需要被拦住的情形。

	  顺带修掉两处真实的时序假设，它们才是「为什么偏偏是这几条」的答案：
	  - **`TestTLSQuorumSnapshotAndDrain` 赌了一个收敛窗口。** `waitLeader` 只
	    保证「有某个节点自认为 leader」，而跟随者转发还要等**它自己**知道
	    leader 是谁；窗口期内 dragonboat 回 `ErrShardNotReady`，`Propose` 按
	    `ErrNotLeader` 回报（`dragongroup.go`），于是报「跟随者提交失败（应转发
	    给 leader）」，看上去像转发没接上。改为按窗口重试，到期仍失败才算缺陷
	    （TST-122 的判据）。
	  - **`TestShutdownDuringDeliveryDoesNotPanic` 的发布协程一死就没人知道。**
	    它遇到任何写失败都静默 `return`，于是流量停了，而测试只会等到
	    「等待投递开始超时」——指向投递路径，而真因可能是第一次写就失败。现在
	    投递开始之前的写错误单独回传并报出来。

	  `make gate` 本机全绿。**真判据是 CI 自己**：这几条在本机从来不红，所以
	  「修好了」只能由 CI 连续绿几轮来证明。

- [x] **nightly 模拟报「CONNACK 不是第一个报文」——已查清（2026-11-28，见下面
	  MQTT-136 那一条）。真因不是这里猜的那个**：不是补发报文与 CONNACK 在写出池
	  里顺序反了，两者都走连接自己的读协程、入队顺序本来就对。真因在更早一步
	  ——`register` 把 clientId 索引指向新连接之后、CONNACK 入队之前，这条连接
	  已经查得到了，于是**别的发布者**把消息投给了它。猜错的方向留在下面，因为
	  它代表一个合理但不成立的假设：「顺序反了」默认两个报文都来自本连接，而这次
	  多出来的那个来自第三方。原文如下。
	  `simulation-nightly` 在两个不同种子上报
	  `connect dev-N 收到 PUBLISH，期望 CONNACK`：`opConnect` 新 dial 一条连接、
	  发 CONNECT、读第一个报文，而读到的是 PUBLISH。MQTT 要求 CONNACK 必须是
	  服务端发出的第一个报文，所以如果成立这是真缺陷。
	  **两个给定种子在本机重放不了**（6 轮 × 4 种子、`-race`、`GOMAXPROCS=4`
	  全绿），说明它依赖真实时序而不是种子——怀疑是持久会话重连时队列补发的
	  报文与 CONNACK 落进写出池的同一次批量写而顺序反了（写出池会把多条消息
	  合进一次 TCP 写）。查的方向：CONNACK 的入队点与 `resume` 补发的入队点谁先
	  谁后，以及两者是否都走连接自己的读协程（契约 ARCH-073 至 ARCH-075）。
	  它不在 `make gate` 里（`make sim` 是 nightly 任务），所以不阻塞发布，
	  但比发布重要。

- [x] **接上一条的更正：2 秒墙只是一半，另一半是 CPU 饿死；而第三件事仍未归因（2026-11-28）。**
	  上一条把门禁的红全归给「2 秒耐心值太紧」，那个判断不完整。放宽到 30 秒之后
	  CI 又红了一次，这次是 `TestQoS0DoesNotTakeInflightQuota` **整整等了 30 秒**
	  ——一条进程内 QoS0 投递等 30 秒不是「机器慢」，所以 2 秒那堵墙曾把别的东西
	  挡在视线外。按证据分成三件：
	  - **CPU 饿死（已修，有 A/B）。** 关键事实是 `make test-race` 在 CI 上
	    **并行跑多个包的测试二进制**（`go test` 的 `-p` 默认等于核数），于是 4 核
	    runner 上 broker 的用例在和 cluster/server/store 抢核。
	    `TestShutdownDuringDeliveryDoesNotPanic` 的发布协程不带任何节流地死命发，
	    饿死的恰好是它要等的订阅者。本机用 `GOMAXPROCS=2` 加四个忙循环复现：
	    节流前 12 轮全红、节流后（每条之间 100µs）8 轮全绿，判据不变（Close 仍
	    落在投递中间）。
	  - **订阅生效晚于 SUBACK（已修，但不能证明是本次 CI 的成因）。**
	    `handleSubscribe` 原先先 `c.send(ack)` 再装路由表，而 `send` 只是入队
	    ——客户端可以先看到 SUBACK 而路由表里还没有这条订阅，窗口期内的发布按
	    「无匹配订阅者」静默丢掉。这是代码读出来的真窗口，MQTT 语义也要求反过来
	    （MQTT-134，已改成先装表再回 SUBACK，retained 仍在 SUBACK 之后）。
	    **但 A/B 不支持把 CI 那次失败归给它**：退回旧顺序后，那四条投递用例加
	    新增的 `TestSubackImpliesRouteInstalled` 在同样苛刻条件下 10 轮全绿
	    ——要命中那个窗口，订阅者的读协程得在整个 CONNECT 往返期间都被挂起。
	    所以这一条按「符合语义的修正」记，不按「已归因」记。
	  - **`TestQoS0DoesNotTakeInflightQuota` 等 30 秒那次仍未归因。** 本机在
	    race、少核、CPU 竞争下十轮以上复现不了；写出池的 `enqueue`/`wake` 配对
	    读下来没有丢唤醒的缝。于是这一轮不再猜，而是让下一次失败自己说话：
	    `rig.diag()` 在等待失败时打印在线连接、写出池的 flushed/writeErrs/
	    timeouts/队列长度/工作协程数，`expect` 的失败路径带上它。四种可能
	    （没发到 broker、没进路由表、进了队列没写出、连接已被驱逐）从此一眼能分。
	    这条照 TST-234 办：查不出原因的红会被当成抖动重跑掉——这一次正是那样。

- [x] **取消定时的长时 fuzz（TST-239 取代 TST-128，2026-11-28）。** 它原先是
	  每天 02:00 的 job，11 个目标 × 5 分钟**串行**约 55 分钟（此前还在推 main
	  时也触发，于是每次推送的 CI 都挂着一小时）。取消的理由不是「fuzz 没用」
	  ——仓库里那两份入库语料就是它抓到的：报文解码的崩溃输入
	  （`" \x02\x01\x85"`），以及订阅树与逐对朴素匹配在 `"0\n#"` 对 `"#"` 上的
	  分歧（**算错**而不是崩溃，没有别的机制会发现它）。真正的理由是**那样跑它
	  买不到东西**：fuzz 是搜索不是检查，收益来自搜索时间累积，而 Go 的工作语料
	  在 `$GOCACHE/fuzz`，CI 上 `actions/setup-go` 的缓存按 go.sum 哈希命中、
	  命中就不回写——于是每晚都从同一批种子重新开始搜，代码没变、起点没变，
	  只有随机数变。
	  **保留的部分**：门禁的 `make fuzz-short`（14 个目标、各 5–10 秒，约 1.5
	  分钟）每次 push 都跑，并且**永久重放已入库的崩溃语料**，所以已知的坑回不
	  来；那三个包的覆盖率门槛（实测 98.0 / 97.9 / 95.3%）与确定性模拟都不动。
	  **代价要写明**：没有机制替你找**新的**畸形输入缺陷了，而这一类的严重度是
	  「解码 panic = 整个进程退出」（非测试代码里 `recover()` 为零处，Go 里任何
	  goroutine 的未捕获 panic 杀进程，而输入是设备可控、可重复触发的）与
	  「策略通配符匹配算错 = 授权判错」。补偿办法是改动 `internal/mqtt`、
	  `internal/authz`、`internal/shadow` 之后手动跑一次
	  `make fuzz-long FUZZTIME=5m`。顺带记一处缺口：`fuzz-short` 有 14 个目标而
	  `fuzz-long` 只有 11 个，`FuzzGlobMatch`（策略通配符匹配）、
	  `FuzzValidateName`、`FuzzClassify` 从来没进过深搜档——哪天手动深搜时要把
	  它们一起跑。

- [x] **门禁在 CI 上红的后两处：空闲端口被发两次，以及读 ci.yml 的用例没跟着改（2026-11-28）。**
	  `race: 通过` 这一行在 11-28 凌晨首次出现——前两条修完之后，被它们挡在后面
	  的两处才露出来：
	  - **`freeAddr` 会把同一个端口发两次。** 「listen :0、读端口、关掉、返回」
	    有一个真实的碰撞窗口：端口关掉后内核可以立刻再分配出去。一旦碰上，
	    dragonboat **自己 panic**（`duplicated address found [{127.0.0.1:41669 1}
	    {127.0.0.1:41669 2}]`，两个副本同一个地址），库 panic 就是进程死、整个包
	    的测试一起没，而失败现场写着 `TestDrainClosesInboundOwnConnections`
	    ——看上去像排空那条路径有并发缺陷。改为同进程内按已发出的地址去重
	    （跨进程那一半仍由 listen :0 本身保证）。
	  - **`TestNightlyFuzzIsScheduled` 读 `ci.yml` 并断言那个 fuzz job 存在。**
	    删 job 的时候没有先查谁在读这个文件，于是门禁红了——这与第 6 节第 3 条
	    记的「门禁测试会读取源码」是同一个形状，只是这次读的是 workflow。已改写
	    为 `TestFuzzWiring`，按 TST-239 钉三件事：门禁必须跑 `fuzz-short`、四个包
	    都要在它里面（少一个那个包的崩溃语料就不再被重放）、`make fuzz-long`
	    不得回到 CI 但目标必须留着。顺带踩到一个判据过粗：第一版按整篇文本匹配
	    `make fuzz-long`，把 ci.yml 注释里「要深搜时手动跑 make fuzz-long」那句
	    说明判成了违规，改为只看非注释行。
	  - **`cover-check` 的失败详情也补上了。** 它原先只打行首匹配
	    `FAIL|--- FAIL|panic` 的行，而 Go 把子用例与断言消息都缩进输出，于是这一轮
	    只留下一行「--- FAIL: TestRemoteFrameReachesOfflineQueue (0.00s)」，连
	    「队列里有几条」都看不到。现在连 `_test.go:NN:` 的消息行一起打（TST-234）。
	  - **那条 0.00 秒的用例本身也是测试的前提错了**：它用 `expectClosed` 等到
	    客户端看见套接字关闭就断言离线队列，而服务端的断开清理跑在连接的读协程
	    上、在关套接字**之后**；没走完时 `lookup(clientId)` 还返回那条将死的连接，
	    于是远端帧走的是「投给在线连接」而不是「入离线队列」。补上装置里早就有的
	    `r.waitConns(0)`。

- [x] **门禁第三轮：三处「拿客户端看见关闭当服务端清理完成」，与一处机会性判据（2026-11-28）。**
	  前两轮修完之后又红两条，形状都已经见过：
	  - **`TestOfflineQueueDeliversAcrossSessions` 等满 30 秒**、
	    `TestOfflineQueueRespectsLimit` 与 `TestRemoteFrameReachesOfflineQueue`
	    同一个前提错误：`expectClosed` 只说明**客户端**看见套接字关了，而服务端
	    的断开清理跑在连接自己的读协程上、在关套接字**之后**。没走完时
	    `lookup(clientId)` 还返回那条将死的连接，于是离线期间的发布走「投给在线
	    连接」而不是「入离线队列」——消息静默丢掉，现象是重连之后收不到。
	    新增 `rig.waitClientGone(clientID)` 按 clientId 等，而**不能数总数**：
	    这些用例里上一轮的发布者按设计还连着，`waitConns(0)` 根本等不到
	    （改错过一次：接管那条用例里新连接也是按设计活着的，那里要的是
	    `waitConns(1)`）。
	  - **`TestApplyBatchMergesConcurrentWrites` 的判据是机会性的。** 它要
	    「64 条并发命令合进少于 64 个事务」，而合批要求几条命令在时间上重叠；
	    CPU 被抢光时 64 个协程可以一次都不重叠，于是退化成 64 个事务、判据当场
	    红而实现没坏。改为**押住第一个事务**直到 64 个调用方都已发起 Apply
	    （`InTransaction` 本来就是注入的），后面那些必然在合批队列里排着——
	    「合批发生了」从此不取决于调度运气。
	  还有一处是我自己的失误，值得记下来：**上一轮声称修好的 `cover-check`
	  诊断其实没落地**。改 Makefile 的脚本在一处断言上失败、两处替换都没写入，
	  而紧跟其后的 `make cover-check` 照常跑过，于是"改好并验证过"这句话是错的
	  ——这一轮的失败详情又被 grep 吃掉一次。现在真的改了（连 `_test.go:NN:`
	  消息行一起打、上限 40 行），并且**用一条临时的探针用例验过**：失败行里能
	  看到 `服务端状态：在线连接 1 [probe]；写出池 flushed=1 ... 队列中=0
	  工作协程=22`。顺带把 `rig.diag()` 接在同一行上而不是换行——换行的续行既不是
	  `FAIL` 行也不带 `_test.go:`，会被按行过滤整行吃掉。

- [x] **断开窗口里到达的消息不再丢（MQTT-135、TST-240，2026-11-28）。** 这是上一条
	  里那个「待评估」项，查下去发现它有**两段**窗口，而第二段是仓库里一处
	  「约定写对了、实现没照做、两者都没有判据」：
	  - **投给将死的连接。** `closedRC` 在 `conn.close`/`conn.evict` 的最开头就
	    置位，而 clientId 索引要等那条连接自己的读循环跑完 `cleanup` 才摘掉；
	    这之间 `deliverTo` 仍查得到它，于是消息既不入离线队列也到不了设备。
	    QoS 1 也救不回来——在途登记只在内存里，而 `persist` 可能已经跑过了。
	    改法：`deliverTo` 查到的连接若 `closedRC != 0`，一律按离线处置。
	  - **断开那次 Save 把队列整份覆盖。** `State.Clone` 无条件把 `Queued` 做成
	    非 nil 切片，而 `SessionStore.Save` 对非 nil 的约定是「先清空再写回」，
	    于是窗口里追加到盘上的那条被抹掉。改法：`persist` 显式传 `Queued = nil`
	    （约定：不碰队列），再把内存里那条尾巴（在途窗口满时 `pushQueued` 压进去
	    的那些）逐条 `AppendQueued`。代价写明：Save 与那几次追加不在同一事务里，
	    进程在中间死掉会丢这条尾巴——换到的是不再静默覆盖并发追加的那一条。
	  - **`session.MemStore.Save` 此前不认那条约定**（Clone 之后整份替换），于是
	    同一个调用在内存与持久两种存储上结果**相反**，而用例大多跑在内存那份上
	    ——「盘上会不会丢」在测试里根本看不出来。按约定传 nil 之后用例当场红，
	    正是它。两处实现现在一致。
	  - `connect.go` 里那句「断开时的 Save 带的是 nil」**当时是错的**，而它写得
	    像是在描述实现。这条到本次修复才真的成立，注释已改为写明这段历史。
	  判据分确定性与概率性两条（TST-240）：确定性那条按仓库规矩验过「把实现改坏
	  它真的会红」（退回旧行为立刻报「盘上的队列被覆盖了，现在有 0 条」）。
	  `make gate`、`make sim`、`make cluster-test`（含 TST-160 跨三节点那一段）
	  全部通过。

- [x] **CONNACK 现在一定是第一个报文（MQTT-136、MQTT-137、TST-241，2026-11-28）。**
	  上一条推上 main 之后 CI 的 `simulation-nightly` 红了：200 个种子里 6 个报
	  「connect 收到 PUBLISH，期望 CONNACK」，而**本机跑同一批种子全绿**（种子是
	  固定的，不确定的是协程调度）。查下去是两段，都在 CONNECT 路径上：
	  - **`register` 到 CONNACK 之间这条连接还查得到。** 索引指向新连接之后，
	    还要落盘会话（集群下是一次复制往返）、驱逐被抢占的旧连接、通告所有权，
	    CONNACK 才入队。而持久会话离线期间订阅**刻意留在路由表里**（离线入队
	    靠的就是它，MQTT-128），于是这期间匹配的发布按 clientId 查到的正是这条
	    尚未握手完成的新连接，PUBLISH 排在 CONNACK 前面写出——出站队列是 FIFO，
	    而 CONNACK 必须是第一个（MQTT-3.2.0-1），真实客户端按协议错误断连。
	    改法：新增 `conn.acked`，`deliverTo` 对它为假的连接一律按离线处置
	    ——与 MQTT-135 的 `closedRC` 判定是同一条规则的两半。消息不丢：持久会话
	    这一条进离线队列，CONNACK 之后的 `flushQueued` 从**存储**取走它。
	    标志位排在 `queued` 之后用掉 `wnext` 之前的对齐字节：`conn` 正好卡在
	    480 B 的 size class 上限（TestConnStructBudget），放在尾部就是 488 B。
	  - **CONNECT 那次 Save 也会把队列整份覆盖**，形状与 MQTT-135 修的那一处
	    一模一样：交给 `Save` 的 `st.Queued` 是 `Load` 回来的快照，而非 nil 的
	    约定是「先清空再写回」，于是 Load 与 Save 之间盘上新追加的记录被抹掉
	    ——而那正是上面那个窗口里入队的消息。改法：这次 Save 传 `Queued = nil`，
	    用 `*st` 的副本而不是改 `st` 本身（`st` 已交给 `c.rt`，管理面在它自己的
	    锁里读这个字段）。快照里那些记录不必补回去：它们还在盘上，而
	    `flushQueued` 以盘上那份为权威。
	  判据是 `TestConnackPrecedesDelivery`（TST-241）：用会话存储的 `onSave` 钩子
	  把那个窄窗口撑成确定的，断言「第一个报文是 CONNACK」与「窗口里那条不丢」
	  两句。两句分别对应上面两段，各自退回旧实现时红在不同的那一句上，已逐条验过。
	  **那 6 个种子刻意没有加进 `defaultSimSeeds`**（workflow 注释里写的那条做法
	  在这里不成立）：它们在开发机上本来就是绿的，失败与种子无关、与调度有关，
	  进门禁换来的是 6 × 5000 步的时间而不是一条判据。真正的回归判据是上面那条
	  确定性用例。`make gate`、`make sim SIM_SEEDS=200 SIM_OPS=5000` 与
	  `make cluster-test`（含 TST-160 跨三节点那一段）通过。

- [x] **两样「搜」都撤出 CI，各留一条手动命令（TST-242，2026-11-28）。**
	  起因是评审 `simulation-nightly` 这个任务到底值不值。结论分两半，因为「有用」
	  与「该挂在 CI 上」是两个问题：
	  - **它确实有用。** 它抓到的 MQTT-136 是一个真的协议违反，而门禁的固定种子集
	    （5 个种子 × 300 步）与开发机都碰不到。它与 TST-239 砍掉的长时 fuzz 不是
	    一回事：fuzz 的搜索空间是**输入**而 CI 语料不回写，所以每晚从同一起点重搜；
	    深扫的种子本来就固定，每次重跑换的是**协程调度**，而那正是本仓库最难自测
	    的那一类。
	  - **但它不该顶着构建状态。** 它的红**不指向刚推的那个提交**——这次就是现成
	    的例子：红在 MQTT-135 那个提交上，而真因是个与它毫无关系的老窗口。而
	    「红了也不一定是你的事」在本仓库是有代价的：门禁连红六天被当成「CI 机器慢」
	    放过去（TST-234、TST-238）。为一个概率性的搜索去磨损「红就是坏了」这条
	    默认，不值得。
	  所以：删掉 `simulation-nightly`，连 `on.schedule` 的那条 cron 一起删（没有
	  别的任务用它），CI 现在只剩 `gate` 与 `vuln`。两样「搜」保持为**两条**手动
	  命令——`make fuzz-long`（改动 `internal/mqtt`、`internal/authz`、
	  `internal/shadow` 后，约 5 分半）与 `make sim`（改动 broker 后，约 3 分钟）。
	  两样都早就是普通 Go 测试用例（`Fuzz*` 与 `TestSimulation`），这次没有新机制，
	  只是把「什么时候该跑」写清楚。
	  **中间试过把两条合成一条 `make deep`，撤回了。** 合集本身能跑（实测 9 分钟
	  全绿），问题在名字：`deep` 是个没有宾语的形容词，而更根本的是**一个名字盖不住
	  两样触发条件不同的东西**——一个跟着解析那几个包走，一个跟着 broker 走，合起来
	  那个名字会把「什么时候该跑哪个」一起遮掉。`search`、`sweep`、`torture` 都比
	  `deep` 准，但都准不过「分开留两条」。
	  **成果能不能入库，两样不同，文档里分开写了**：fuzz 抓到的输入存得住（手工
	  入库 `testdata/fuzz/`，从此进门禁重放集）；深扫抓到的种子存不住（换台机器
	  就不红），只能人工翻成确定性用例——所以那 6 个种子没有加进 `defaultSimSeeds`。
	  **代价写明，不要装作没有**：开发机压不中时序这一类（那 6 个种子在本机 200 个
	  全绿，开 `-race`、限 4 核也全绿）。CI 那台能压中**不是因为配置高，恰恰因为
	  低**——4 核共享虚拟机、还有别的租户抢 CPU，协程在那段代码中间被打断的概率
	  高得多，窗口于是被拉宽。所以深扫的实际有效性取决于有人在**不同的机器**上
	  跑它；只在同一台机器上跑，这类窗口大概率继续看不见。
	  接线由门禁守着：`tools/contractcheck/searchwiring_test.go` 的
	  `TestSearchWiring`（原 `TestFuzzWiring`，更早叫 `TestNightlyFuzzIsScheduled`）
	  钉四件——门禁跑 `fuzz-short`、四个包都在 `fuzz-short` 与 `fuzz-long` 里、
	  ci.yml 的非注释行不许出现 `make sim`/`make fuzz-long`、以及
	  `fuzz-long` 与 `sim` 两个目标都还在（**目标被删或改名之后，文档里那两条
	  「手动跑一次」就指向不存在的命令，而这种缺失没有任何现象**）。禁入 CI 那条
	  按仓库规矩验过会红。
	  **第一版还禁了裸 `schedule:`，已改掉**：那是把一次流程决定当成架构约束
	  ——将来加一个与搜索无关的定时任务（依赖扫描、镜像重建）会被它莫名挡下，
	  而失败信息指向一条毫无关系的需求。禁触发器本来也是多余的：命令不在 CI
	  里，挂什么触发器都不会跑它们。门禁钉准确的不变量，不钉当前的文件布局。

- [x] **外部评审的前两条已处理（2026-11-28）。** 一份静态设计评审指出五处可收敛
	  的复杂度，按收益逐条核过之后处理前两条（其余三条见下面的待办）：
	  - **门禁的范围收窄（评审第 5 条）。** `TestSearchWiring` 原先禁 ci.yml 里
	    出现裸 `schedule:`，那是把一次流程决定当成架构约束：将来加一个与搜索
	    无关的定时任务会被它莫名挡下，而失败信息指向一条毫无关系的需求。禁
	    触发器本来也多余——命令不在 CI 里，挂什么触发器都不会跑它们。现在只禁
	    `make sim` 与 `make fuzz-long` 两条命令。
	  - **配置面去掉没接线的旋钮（评审第 4 条，CLU-195）。** 核实:
	    `view.resync_interval` 有字段、有 30s 默认值、有解析测试、还写在
	    `examples/openiotd.yaml` 里，而**全仓库没有一行代码读它**（CLU-017 属
	    v0.4）。改为配了就拒绝启动，保留字段以给出说得清的错误，段加
	    `omitempty` 免得 `config print` 又把它摆出来；`meta.backend` 退出示例
	    配置但仍接受 `embedded`。**评审把这两个键并列是略微夸大了**：后者至少
	    会拒绝非法取值，不是静默接受。
	    顺带补了一条本该早有的用例：`TestExampleConfigLoads`——**随仓库发布的
	    示例配置必须能通过校验**。缺它漏过的正是这件事：示例里那一行是改成
	    「配了就拒」之后第一个起不来的东西，而两份 README 都把它当上手起点。
	    两条判据都按仓库规矩验过会红。
	  还顺手查清一件评审没点到的事：`SingleReplica` 的 `Voters()`、`Term()`、
	  `CommitIndex()` 除自身测试外**没有任何调用方**，唯一的生产消费者是
	  `meta.LocalStore` 且只用 `.Append()`。所以第 3 条的改名比评审说的更安全。

- [ ] **外部评审剩下三条，待办（2026-11-28）。** 按收益排序，前两条已处理：
	  - ~~**装配期切换包装的绑定前行为不统一（评审第 2 条）。**~~ **已做小的那半
	    （CLU-196，2026-11-28）**：两类行为各自统一——回落本地的那一类不变
	    （`sessionSwitch`、`SwitchableOwnership`，那是正确语义），没有本地等价物
	    的那一类一律回同一个哨兵错误 `errNotBound`。`lateMesh.Forward` 原先返回
	    nil 是**真缺陷**而不只是认知负担：绑定前的跨节点帧被悄悄丢掉并报成功。
	    判据 `TestLateBindPointsFailLoudly`，按仓库规矩验过会红。大的那半（把启动
	    拆成四段）仍未做，理由见下面原文。原始认定如下。
	  - **装配期切换包装的绑定前行为不统一（评审第 2 条，已核实）。**
	    `lateGroup.Propose` 报错、`sessionSwitch` 与 `SwitchableOwnership` 回落
	    本地，而 **`lateMesh.Forward`/`Query` 静默返回 nil**——绑定前的跨节点帧
	    被悄悄丢掉并回成功。这比评审说的更重：它不是认知负担而是潜在缺陷，而且
	    同一个文件里 `OnReceive` 的注释自己写着「回调丢掉的后果是订阅成功但
	    收不到」。**先做小的**：统一成一个有类型的「还没就绪」错误，不许静默
	    成功。**暂不做大的**（把启动拆成四段）：那是 CLU-118、CLU-119 留过疤的
	    代码，而能抓住这类回归的验收（k8s 上删 Pod 后以重启次数 0 回到 Ready，
	    TST-162）不在 CI 里。
	  - ~~**文件注册表与正式注册表并存（评审第 1 条）。**~~ **已收敛（PKI-114，
	    2026-11-28）**：运行期的 `cert issue` / `cert revoke` 都经管理面，文件化
	    注册表退回「首次启动前的一次性预置」。细节与四条实现约束见 PKI-114 与
	    CLAUDE.md 第 26 条，这里只记三件查的时候才看清的事：
	    （1）**两条路径的行为原先对不齐**——管理面要求证书绑定的设备先存在，而
	    文件化注册表里设备是随证书隐含创建的（导入时补建），所以经管理面签发前
	    要「设备不存在就补一条」，否则同一条命令在节点起着时报「设备 X 不存在」、
	    没起时成功。这一条是真机跑出来的，用例里没有。
	    （2）**只有拨不通才回落**，HTTP 层失败一律报错——回落会把令牌配错变成
	    「悄悄写进了文件而节点不知道」，也就是又一次两套来源（判据
	    `TestRevokeDoesNotFallBackOnHTTPError`）。
	    （3）**审计不能两边都记**（OBS-143 修订）：经管理面那条由服务端记，只有
	    离线那条由 CLI 追加；两边都记会在同一动作上留两行而其中一行的发起者是错的。
	    另外，原先两条用例（`TestFirstRunSequence`、`TestCertCommandsWriteAudit`）
	    跑的是离线吊销，现在显式带 `--offline`，并补了「节点没起时默认路径必须
	    报错」这一句。真机验证：起真节点后 CLI 吊销，控制面里立即是 `REVOKED`；
	    CLI 签发的证书不必重启即出现在控制面；审计里每个动作恰好一条。
	    原始认定如下。
	  - **文件注册表与正式注册表并存（评审第 1 条，已核实，收益最大）。**
	    `cert.go` 里那段 12 行的提示就是证据：一个命令需要这么长的免责声明，
	    说明的是设计分裂而不是文案不好。方向认同——运行期 CLI 统一走管理 API，
	    文件注册表退回「只在从未启动过的节点上导入一次」。三点补充：`cert issue`
	    也写文件注册表，所以改的不只是 revoke；`openiotd init` 必须继续写文件；
	    CLI 成功后的审计追加（OBS-143）要跟着改，否则审计里少掉一类记录。这是
	    用户可见的行为变更，要同步 PRD（PKI-030 一带）与 `deploy/` 的文档。
	  - ~~**`SingleReplica` 名不副实（评审第 3 条）。**~~ **已处理，但没按评审建议
	    改名（ARCH-078，2026-11-28）。** 评审建议「改称本地 revision 分配器或合并
	    进 LocalStore」，而核实引用面之后选了另一种：**名字留着，注释与多余的
	    方法改掉**。理由是改名的churn落在不该动的地方——ARCH-057、ARCH-077、
	    TST-223 与两份吞吐基线都按 `cluster.SingleReplica` 这个符号引用，改名会让
	    基线与判据指向一个不存在的名字，而收益纯是理解成本。代之以：类型注释正面
	    写明「它没有日志、不落盘、不收命令，名字是来路」，并**删掉 `Voters()` 与
	    `Term()`**——两个常量方法，除一行测试断言外没有任何调用方，而它们正是这个
	    名字最容易让人误读的部分。顺带写死一条：**不要反过来给它补上日志与落盘**。
	    这一条与评审的分歧已记在 ARCH-078 里，不同意的话改名也只是一次 sed。
	  - **`SingleReplica` 名不副实（评审第 3 条，收益最小）。** 全文 46 行，只有
	    mutex、固定 term 与递增计数器，`Append()` 不收命令。改名为 revision
	    分配器可以，但**别顺手拆掉那条边界**：ARCH-057 刻意让单机也走一条日志，
	    目的是单机与集群共享 apply 路径，注释里那句「不跳过日志直接改视图」要留。

## MQTT broker 协议评审修复（2026-11-28）

- [x] MQTT-138 至 MQTT-142、TST-243、REG-120：已实现并通过定向协议回归、最终 `make gate`（整体覆盖率 85.8%）、200 种子 × 5000 步模拟、设备 SDK 18/18（含保活超时）与三进程集群验收。验收另定位并修复策略扫描嵌套读死锁、旧连接 Save 越过 Clean Start Delete 复活会话的既有缺陷。高频重复模拟与深扫同时运行曾触发本机 TCP 地址分配失败，停止额外高频测试后完整深扫通过。新增用例在 `internal/broker/protocol_regression_test.go`；会话去重访问由 `internal/session/inbound.go` 的锁保护。持久 QoS 2 新增两次写入及崩溃窗口、混合旧节点的消息过期边界已写入 PRD。

## 协议评审第二轮：限速口子、去重表上限、索引锁上的共识（2026-11-28）

- [x] MQTT-143、QTA-112、QTA-113、TST-244：入站 QoS 2 的去重判定移到三道
      限速之后（此前反复重发同一报文可绕开 `publish_rate_per_conn`、
      `throughput_per_conn` 与 `inbound_publish_rate`），并把一直没有读取方的
      `inbound_inflight`（QTA-020）接到去重表上。额度的四个归还点（PUBREL、
      非持久断开、clean start 顶掉活连接、以错误码结束握手）与「恢复按差额
      补占」各有判据，三条用例分别退回旧实现验过。
- [x] MQTT-144、TST-245：会话落盘不再压在 clientId 分片的索引读锁上，排序
      改由每条连接自己的会话写入门给出，等待挪到 register 之后。此前锁内那
      一段在集群下是一轮共识（非持久会话还要加一次可能跨节点的
      `Owners.Release`），而排队的写者会连带挡住投递热路径的 `b.lookup`。
      判据直接量那把锁，而不只量功能。
- 验证：`make gate` 全绿（整体覆盖率 85.8%），`make sim` 200 种子 × 5000 步
      通过。`internal/quota` 的 QTA-020 注释跟着改了语义（它约束的是入站
      QoS 2，不是 QoS 1）。

## 协议评审第三轮：补发挤掉线、过期剩余时间的第二份实现（2026-11-29）

- [x] MQTT-145、MQTT-146、TST-246：两条补发路径（`flushQueued` 与
      `promoteQueued`）各装一道闸，避免离线队列把刚重连的订阅者按慢订阅者
      驱逐（MQTT-035）。停止条件按「谁来解开它」分类：确认解开的两条可以
      安全停下，出站队列积压只在在途表非空时才算停止条件——否则停下来就是
      停死，而那是门禁的 cover 那一轮抓到的（同一份代码 `-race` 那轮是绿的，
      它是竞态而非确定分支）。新增 `session.Runtime.InflightLen`。
- [x] 消息过期的剩余时间收成一个函数（`messageExpiryRemaining`）：此前普通
      投递与 retained 投递各写一份，前者还带着一段 `secs == 0 时置 0` 的死
      代码而注释写得像在做事。过期判定同时移出 V5 分支——一条已过期的消息
      对 3.1.1 订阅者同样不该投，此前靠三处调用方各自先查一遍兜着。行为与
      MQTT-071 一致（剩余不足 1000 毫秒归 0，这是刻意的，不是整除的副作用），
      判据是 `TestMessageExpiryRemaining`。
- [x] `adoptLive` 的 `ReplaceInbound` 不再 `_ =` 丢错误，与同段另外三处
      `Replace*` 对齐（CLU-129 的教训）。
- [x] 重发 PUBREC 的原因码为什么不沿用首次那一个，写在调用处：要沿用就得
      把码跟报文标识一起记进去，而那张表在持久会话下是复制状态。
- [x] 注释补齐：`reserveSendSlot` 的 nil map 时机、`resumePendingInflight`
      为什么不调 `NoteRetry`（它补发的是「该发的终于发了」而非超时重投，
      记成重试会让 `armRetry` 的退避白跳一级）、模拟深扫那段残留会话 dump
      的用途与它为什么刻意不跳过非持久会话。
- 评审里另有两条经核查**不成立**，记下来免得再查一遍：普通投递与离线补发
      **本来就**递减过期剩余时间（`deliver` 里那段是已提交代码，不是这一轮
      才加的），所以不存在「只有 retained 生效」；共享订阅的 mesh 过期
      **已有**判据，`TestMeshDropsExpiredBeforeOnlineDelivery` 是
      `shared ∈ {false,true}` 的子测试表。
- [x] MQTT-147、TST-247：`session.InflightMsg.SentUnixMs` 与
      `InflightMsg`/`QueuedMsg` 的 `Origin`、`Seq` 按「退值不退字段」退场
      （停写 + `omitempty` + 注释改实话）。**不能直接删**：会话记录用严格
      解码，删字段会让已落盘记录全部解不出，而 broker 把读不出持久会话当成
      拒绝连接——升级之后持有持久会话的设备会被锁在门外。顺带摘掉
      `Runtime.NoteRetry` 的死参数（它只用来写那个字段）与
      `redeliverInflight` 里为它而算的一次 `Now()`。`Origin`/`Seq` 在会话
      状态里**一次也没被写过**，而注释声称"消息顺序由 (Origin, Seq) 确定"。
- 未收口的一条观察：2026-11-29 的一次 `make gate` 在 cover 那一步红在
      `internal/server` 的 `TestConsoleMQTTRoundTrip`（30.12s，等于读超时）。
      此后**七轮**与门禁同形的全包 cover（`-coverpkg=./cmd/...,./internal/...`
      跑全部包）、单条用例 6 轮 `-count` 加 3 轮 `-cover`、以及 HEAD 上
      20 轮都没有复现。机理上也接不上这一轮的改动：控制台发布走
      `Broker.PublishConsole` 直接进 `b.route`，不经 `handlePublish`（入站
      QoS 2 的去重与配额都在那里），用例里的设备发布是 QoS 0，而设备那条
      连接是全新 clientId，既不碰补发闸也不碰会话写入门。**按 TST-234 的
      教训不当作抖动放过**：它更像那条用例自己的 30 秒读超时在门禁并发跑
      全部包时被挤掉，需要的是给它一个比"读超时"更有信息的失败判据，
      记在此处待办。

## 协议评审第四轮：接管窗口上的三处（2026-11-29）

外部评审提出三条，**全部复现成立**，已修并各有判据（MQTT-148 至 MQTT-150、
TST-248）。三条的归属要分清，因为它改变了该怎么防下一次：

- [x] MQTT-148（P1，**回归**）：旧连接的 `Router.RemoveClient` 与额度归还被
      MQTT-144 一起搬出了索引读锁，于是新连接接管并装好订阅之后，这次按
      clientId 的删除把新订阅一起删了（新连接收到 SUBACK，随后订阅数 1→0）。
      HEAD 上这个窗口**也是开的**，MQTT-144 之前那一版把整次落盘压在读锁里
      顺带罩住了它——所以这是一处既有缺陷加一次没保住的意外保护。正确分界
      是「锁内只做内存记账、I/O 一律在锁外」，不是「锁内只做判定」。
- [x] MQTT-149（P2，**本轮自引入**）：持久会话断开时刻意不还入站额度，而
      「离线会话被 clean start 清掉」这一侧没人还。修法是 `restoreSession` 里
      紧挨着已有的出站那一行补一行——**那一行早就在，连注释都写着为什么**，
      当初接入站额度时漏看了。顺手写了出站的同类对照用例，它一直是绿的。
- [x] MQTT-150（P3，**本轮加重**）：retained 的写入排在入站额度判定之前。
      落盘失败那条路径在本轮之前就有这个形状，但那条会关连接；入站额度是
      **非致命**拒绝，于是「服务端回了 QuotaExceeded，而新订阅者照样收到那
      条消息」。现在速率判定仍早、写入搬到一切可能拒绝它的判定之后。
- 教训记一条：第二轮评审时我看到了 P1 那个窗口，判断成「既有行为」就放过了，
      而同一轮的改动恰好把罩着它的那把锁拿掉了。**改动一处锁的作用域时，要把
      它当时顺带罩住的东西逐个点一遍**，不能只看它名义上保护什么。
- 验证：`make gate` 全绿（整体覆盖率 85.8%），`make sim` 200 种子 × 5000 步
      通过，三条新用例 `-race -count=3` 无抖动。

## 生产就绪审查修复：第二个真相、搜索接线、审计上限、升级与一条没量过的容量（2026-11-29）

来源是一轮独立的仓库审查（门禁与全部手动验收先各跑一遍，结论见
`docs/production-readiness-2026-11-29.md` 的「独立审查」一节）。七项里只有
第一项是功能缺陷，其余是「记录上成立而实际没有」那一类——而本仓库的教训
恰恰是这一类最贵。

- [x] **控制台用户进复制冷层**（AUTH-093、API-130、TST-253） —
      `internal/registry/consoleuser.go` 加 `PrefixConsoleUser`，`users.json`
      退为一次性预置来源。缺口的形状是本仓库第三次遇到的「第二个真相」
      （前两次是 CLU-072 的策略名映射、PKI-114 的 `cert revoke`）：管理端口
      由一个 Service 分到三个 Pod，而用户记录只在收到请求的那个节点的盘上
      ——建号表现为「登录时好时坏」，**删号则只在一个节点生效，另两个节点上
      那个令牌继续可用**。access key 那一侧 2026-11-18 就进冷层了，三进程
      验收里也早有「a 上发、b/c 上用、a 上停用两边都不认」，用户这一侧一条
      都没有，所以一直没人撞上。**同类里补一半不算补**（UI-030 的同一条理由）。
      判据：`TestConsoleUsersLiveInControlPlane`（单进程三件）与
      `tests/cluster/run.sh` 新增的那一段（TST-253，跨三节点建号与删号）。
- [x] **预置导入必须是「只发生一次」，不是「名字还不存在才导」** —
      这是写完上一条之后由用例抓出来的**自己引入的缺陷**：按名字判的话，删掉
      一个预置用户、重启，它就回来了，而删号的全部意思就是那个令牌从此无效。
      改成冷层里的一个标记，并与那批记录在**同一条命令**里提交（否则留下
      「导入成功、标记丢了」这个中间态，下一次启动又把它导回来）。
      第一版正是按名字判的，`TestConsoleUsersLiveInControlPlane` 的第三段当场红。
- [x] **每个 Fuzz 目标都要被两档各跑一次**（TST-254） — 实测
      `FuzzParseProxyV2TLVs` 不在 `fuzz-short`、不在 `fuzz-long`、也不在 CI，
      而它解的是上游代理送来的字节；同一轮还发现 **fuzz-long 比 fuzz-short 少
      三个目标**（`FuzzClassify`、`FuzzGlobMatch`、`FuzzValidateName`），也就是
      「深搜」搜得比「短档」还少。接上之后第一次跑 proxyv2 那个目标，5 秒新增
      20 个 interesting 输入（原语料只有 2 个）——**这件事本身就是它从未被搜索
      过的证据**。门禁由 `TestEveryFuzzTargetIsRun` 按函数名逐个比对。
- [x] **`make sim` 的默认档改成注释里说的那一档**（TST-255） — 默认值是
      50 × 3000，而注释、CLAUDE.md 第 10 条与第 24 条、几份评审记录都把它说成
      深扫（200 × 5000）。后果不是「少搜了一点」，而是**「深扫跑过了」在记录上
      成立而实际没有**：两档实测 28 秒对 169 秒，而两者都打印 ok。门禁由
      `TestSimDeepScanDefaults` 把注释里的数字与默认值绑在一起。
- [x] **`audit.log` 有上限，丢行看得见**（OBS-161） — 它此前不轮转，而它与
      raft 的 WAL、bbolt 的库在同一个卷上，所以终局不是「审计写不下去」而是
      **复制层写不下去、节点下线**。现在 32 MiB × 8 代；代价写进
      `deploy/README.md`：**audit.log 不是归档**。另一半是丢弃的可见性：审计
      豁免采样但分发非阻塞，而它是全系统最慢的消费者（每行 fsync），队列满就丢
      ——此前只有一个全局计数，于是「少了几行审计」与「控制台 SSE 跟不上」在
      指标上一模一样，而后者是常态。现在 `events_dropped_total` 按 `kind` 分标签，
      队列深度 256 → 8192。判据 `TestAuditLogRotates`，**反向验证过两次**：
      第一版的「上限成立」断言是进不去的（代次后移本来就只写到 .keep，去掉
      「删最老一代」照旧全绿），改成数文件之后换成「往后加新编号」的实现立刻红。
- [x] **升级要协调，清单不得让混版本成为静默常态**（CLU-197） — k8s 清单是
      `latest` 加 `IfNotPresent`：三个 Pod 各自在不同时刻拉过镜像、之后谁重启都
      不再看有没有新的，而 kubectl 里三行镜像名一模一样。在一般项目里只是不整洁，
      在这里是数据问题——会话复制命令会增删，旧版本应用不了新命令。改为
      `imagePullPolicy: Always` 并写明生产要钉版本；`deploy/k8s/README.md`
      加第 5 条铁律说清升级怎么做（顺带修掉「三条铁律」下面有四条）。
- [x] **持久订阅者的 QoS 1 单独登一行**（TST-256） — 压测器的消息面场景一律
      clean session，所以公开的 225,005 / 99,997 条/秒量的是**零会话写入**那条
      路径；而持久订阅者每条出站 QoS 1 要两次会话存储写入。也就是说拿到可靠性
      承诺的那一半配置从来没有被量过，而读者会拿 QoS 0 那个数去规划一个要可靠
      投递的部署。新增 `single/pairs-qos1-persistent` 及其阶梯，数字与原始数据
      见 `docs/baseline/throughput.md`。阶梯不能复用 `run_ladder`（各级共用
      clientId，而持久会话跨级留着积压，下一级重连时服务端会在客户端那次 SUBACK
      之前先补发——合规，但压测器的最小客户端解不了，实测就是这么红的）。
- [x] 顺手修掉的文档失准三处：「现在的边界」里「集群建连每秒一百条上下」
      （已是 23,185 / 10,461，而那一节是 CLAUDE.md 第 8 节指为权威的那一节）；
      `cert revoke 实际上是空操作，未修` 这条开放项（PKI-114 已修，收口只记在
      另一条目下）；PRD `API-119` 仍在规定 `oiot_session` cookie 与
      `DELETE /session`（随 AUTH-080 整条移除，见已废弃的 API-120），照它实现
      会把 cookie 会话重新接回来。

## 持久订阅者吞吐：去掉确认侧的冗余写入（MQTT-162，2026-11-29）

- [x] **确认已被级联覆盖时不再落盘**（MQTT-162） — 会话写入是整份状态，
      `promoteQueued` 投下一条时那次检查点的快照取在移除之后，所以确认自己
      那次是冗余的。判定只认本协程在持 `deliveryMu` 期间的检查点增量：并发
      发布协程的快照可能取在移除**之前**，拿它当「已覆盖」会漏掉这次移除。
      判据 `TestFinalAckSkipsCheckpointAlreadyCovered`，两个方向都反向验证过
      （退回无条件落盘→红在「2 次写入」；一律视为已覆盖→红在「最后一次 0 次
      写入」）。`-race` 下 broker 全量通过。
- [x] **实测收益 11%，而不是预估的 33%** — 这一条值得单独记：按代码路径数
      「窗口满时三次写入」估出来的是三分之一，而分段指标说每条消息的真实写入
      次数本来就只有 **1.136**（改后 1.013），所以这条杠杆的上限只有约 12%。
      端到端 273 → 297–305 条/秒，与写入次数的降幅一致。**教训是「按调用路径
      数写入次数」不能代替量它**——那条路径上有若干分支（窗口没满就不走
      pushQueued、确认落在 RemoveInflight 返回假的那一支）在稳态里占多数。
- [ ] **剩下的一半还没归因。** 每条消息实耗约 330 毫秒，而单次会话写入约
      168 毫秒、每条消息约 1 次，也就是**只解释了一半**。投递路径没有
      `connect_stage_duration_ms` 那样的分段埋点（OBS-148 只覆盖 CONNECT 四
      段），所以下一步是**补埋点**，不是继续按代码猜。在那之前不要再动这条
      路径上的性能——这一轮已经用一次错误的预估证明了猜的代价。
- [ ] **还没做的两个杠杆**（都比这次大，但都要动契约或锁）：
      ① drain 循环的组提交——`promoteQueued` 与 `redeliverInflight` 现在逐条
      检查点，重连补发 k 条就是 k 次写入；改成「先把 k 条在途记录一次写进去、
      再一起发出」仍然满足「发送前已持久」，重连风暴那一档最多省 window 倍。
      它要重构 `trackAndSendLocked`（报文标识分配、额度、`undoInflight` 回滚、
      `errPeerPacketTooLarge`），而那是两轮评审刚加固过的函数。
      ② 放开「一条连接同时只有一次会话写入在途」——这个限制由 `deliveryMu`
      与 `sessionWriteMu` **两处**给出，而后者正是 MQTT-142/MQTT-144 的排序
      凭据。放开它才能把供给从「订阅者数」变成「订阅者数 × 窗口」，也是唯一
      能改变「每订阅者约 3 条/秒」这个常量的办法。
- [x] 试过并且无效：`cluster.replication.rtt` 从 100ms 调到 5ms（273 → 227）。
      结论与判据记在 `docs/baseline/throughput.md`，与 CLU-194 同类。

## CI 抓到的一处回归：订阅晚于接受流量（OBS-162、TST-257，2026-11-29）

- [x] **是 OBS-161 那一轮引入的。** 把审计订阅者队列从 256 加深到 8192 之后，
      那次约 6 MB 的通道分配发生在 `bus.Subscribe` **之前**，而订阅写在
      `watchAudit` 里面、`go` 一返回 `Run` 就继续往下走、监听端口已经在听。
      于是管理面那次写的审计事件没有订阅者匹配，被 `Emit` 静默丢掉——CI 上
      `TestAuditLogRecordsAdminWrite` 等满 30 秒拿到一个空文件。
- [x] **本机复现不了，而这正是它的形状。** 11 核开发机上 `make gate` 全绿、
      单测 `-race` 加 `GOMAXPROCS=4` 连跑 3 次也绿；CI 是 4 核。与 §6.24 里
      MQTT-136 那次同一类：**本机全绿不构成「没有这类缺陷」**。
- [x] **修法是把窗口关掉，不是把缓冲改小再赌一次。** 三个订阅都提到 `Run`
      里、在三个 `go` 之前建立，通道与 cancel 传进消费者。三处一起改而不是
      只改报错那一处（§6.5）：它们的注释写的本来就是同一条意图
      「在开始接受流量之前订阅」。
- [x] **判据只能是源码**（TST-257）。时序用例在开发机上几乎总是赶上，所以它
      证明不了这件事——真实那次回归就是本机绿、CI 红。已反向验证：把订阅挪回
      `watchAudit` 里当场红。
- [ ] **`fuzz-short` 有一处既有的抖动，与本轮无关但要处理。** v0.0.2 的
      release 任务里 `FuzzValidateFilter` 报 `context deadline exceeded`
      ——那**不是**找到了崩溃输入，是 `-fuzztime=5s` 这个墙钟预算包含了
      「baseline coverage」那一步，而那一步要把 `$GOCACHE/fuzz` 里的整份缓存
      语料跑一遍。机器一慢就可能在做任何有效搜索之前先到期。本机
      `GOMAXPROCS=2` 连跑 3 次全绿，仓库里这个目标也没有入库语料，所以本机
      复现不了。v0.0.1 的 gate 是通过的（它挂在镜像构建，另一回事），中间没有
      相关改动，所以这是既有抖动被赶上了。
      处置建议：把 `fuzz-short` 的预算从墙钟改成**迭代数**（`-fuzztime=Nx`），
      于是这一步做的是确定的工作量而不是跟时钟赛跑。门禁抖动在本仓库是付过
      代价的（TST-234：连红六天被当成「CI 机器慢」），但这条要改的是一处
      刻意的设计（现在是 15 个目标 × 5–10 秒），所以先记着、征得同意再动。

## 打 tag 时 release 失败的两处，原因完全不同（2026-11-29）

- [x] **`gate` 挂在 `fuzz-short`：墙钟预算的抖动，已修**（TST-258）。
      `FuzzValidateFilter` 报 `context deadline exceeded`——不是崩溃输入，是
      Go 在「gathering baseline coverage」阶段就把 `-fuzztime=5s` 用光了。
      预算改成迭代数（快档 100 万次、慢档 5 万次，按本机实测 execs/秒分档），
      于是这一步做确定的工作量，不存在时间预算也就不存在那个超时。本机全程
      34 秒（原先约 105 秒），CI 上与改之前相当。反向验证过它还有牙：把
      「`+` 不匹配空层级」种进 `topic.Match`，`FuzzTrieAgreesWithPairwise`
      0.07 秒就红。
- [ ] **`image` 挂在推 ghcr.io：`denied: permission_denied: write_package`。
      这不是代码问题，要在 GitHub 上点一下。** 证据链：包
      `ghcr.io/itmisx/open-iot-core` 在 registry 里**已经存在**（匿名
      `tags/list` 回 200，含 `0.0.1 / 0.0 / latest / 0.0.2`），而 v0.0.2 的
      image 任务**根本没跑到**（gate 先红），所以那些镜像是手推上去的。
      包由 Actions 之外创建时不会自动关联到仓库，于是 Actions 的
      `GITHUB_TOKEN` 写它就是 `write_package` denied——workflow 里
      `permissions: packages: write` 是对的，缺的是包那一侧的授权。
      处置：包的 Settings → **Manage Actions access** → 把
      `itmisx/open-iot-core` 加进去、角色 **Write**。
      顺带记一条：仓库的 `default_workflow_permissions` 是 `read`，而
      workflow 里显式声明了 `packages: write`，所以那一项不是病因；但如果
      将来有哪个 workflow 忘了声明，它会以一条同样难读的 403 失败。

## 打 tag 时 CI 太慢：7 分 48 秒花在模拟器里（CLU-198，2026-11-29）

- [x] **镜像构建阶段缺 `--platform=$BUILDPLATFORM`，Go 编译器跑在 QEMU 里。**
      v0.0.4 的 release 共 17 分 3 秒 = gate 8 分 30 秒**串行**在 image 7 分
      48 秒之前。本机 A/B（`--no-cache`、只建跨架构那一半）：模拟 110 秒对
      交叉编译 53 秒；两个平台合计 163 秒对 117 秒。CI 上那一半是
      arm64-on-x86，通常比本机更慢，所以省得应该更多——**但 CI 的实际数字
      要等下一次打 tag 才有，不要替它填**。判据 `TestDockerfileCrossCompiles`。
- [x] 顺带确认 gate 现在是绿的（8 分 30 秒），TST-258 那条抖动没再出现。
- [ ] **剩下的 8 分 30 秒是 gate 与 image 串行。** 想过的两条都不理想，记下来
      免得下次重新想一遍：
      ① 「这个提交在 ci 那边已经绿过就跳过 release 的 gate」——**对常见流程
      没用**：提交与 tag 通常一起推，v0.0.4 那次 ci 比 release 只早 26 秒，
      查的时候 ci 还在跑。要让它有用就得**等** ci 跑完，而那等于把 gate 的
      时间换成等待的时间，还多一个「等一个不存在的 run」的失败模式。
      ② 「build 与 push 拆成两个任务，build 与 gate 并行、push 等 gate」——
      省得最多（约 8 分钟），但它依赖 buildx 的 gha 缓存在第二个任务里命中；
      缓存未命中时 push 那个任务要整个重建，于是最坏情况比现在更慢。要做的话
      得先量一轮缓存命中率。
      在这两条之前，先把 ① 的前提记清楚：**release 的 gate 不是多余的**——
      tag 可以打在任意提交上，发一个没过门禁的版本比晚发几分钟糟得多。
- [ ] **`fuzz-short` 的 151 秒刻意不动。** 它是 gate 里最大的一项，而把迭代数
      砍半只省约 30 秒、代价是搜索量减半。这一轮刚修掉它的抖动（TST-258），
      不要紧接着再去削它的有效性换 3% 的总时长。

## 设备上下线事件：注释里的第四个消费者（OBS-010、OBS-163 至 OBS-169，2026-11-29）

- [x] **`$aws/events/presence/{connected|disconnected}/{clientId}` 此前不存在，
      而全仓库看起来像有。** `events` 包的包注释、`broker/emit.go` 的文件注释与
      ARCH-035 都写着「一个事件源，四个消费者：**`$aws/events` 保留主题**、控制台
      实时流、审计日志、指标聚合」；主题分类认得这个形状（`topic.Classify` 归为
      `ClassReservedExact`，还有用例钉着它）、路由表容得下对它的通配符订阅
      （`trie_memory_test.go` 拿它当样本）、PRD 把 OBS-010 标为 v0.1——而**没有
      一行代码往上面发过东西**，`docs/TODO.md` 里也一条对账记录都没有。
      于是订阅它**不报错也收不到**，这比直接拒绝订阅更难发现。
- [x] **消费者放在 `internal/server`**（`presence.go`），与被拒日志、审计同一个
      安排：broker 的输出面只有事件总线（契约 11），不该为了发自己的事件去订阅
      自己的总线。发布走 `broker.PublishInternal`——发布侧不做 `iot:Publish` 判定
      （发布者是平台），订阅方的 `iot:Receive` 仍逐条复查，与 AWS 一致。
- [x] **连接事件加了两个字段，各自防一类错**（OBS-163、OBS-164）：
      - `WasOnline`（取 `conn.acked`）：CONNECT 走到创建会话运行时之后才被拒的
        连接（配额超限、`StoreFailed`）同样产出一条 `ConnClosed`，而它从未在线
        ——发出去就是一条**没有对应 `connected` 的 `disconnected`**，而订阅方正是
        靠这两条配对维护「谁在线」。
      - `ClientDisconnect`：客户端发 DISCONNECT 与把 TCP 丢掉**落在同一个原因码
        上**（`NormalDisconnection`），而 AWS 把它们分成
        `CLIENT_INITIATED_DISCONNECT` 与 `CONNECTION_LOST`。它记在 `closedRC` 的
        一个高位上而不是给 conn 加字段（conn 的大小有门禁上限），**置位必须在
        `close` 之后**——`close` 里那一步是 `Store` 而不是 `Or`。已反向验证：
        把置位挪到 `close` 之前，`TestDisconnectEventDistinguishesClientInitiated`
        当场红。
- [x] **跨节点已按三进程验收**（OBS-166、TST-259）：订阅在 b、设备真实 mTLS 连 a，
      收到上下线两条且 `sessionIdentifier` 相同（实测 `a-300000001`）。
      **订阅必须是通配符**：presence 主题是扁平的保留主题，按 ARCH-017 只有通配符
      进兴趣表，`.../connected/<某个 clientId>` 这种精确订阅只能收到本节点的设备
      ——§6.20 那个踩过一次的形状，这次是在写验收脚本之前就按它选的订阅形状。
- [x] **丢失单独可见**（OBS-168）：`presence_published_total{event=...}` 与
      `presence_skipped_total`。不能靠 `events_dropped_total`——那个按事件类型分
      标签，而连接事件还有控制台 SSE 这个订阅者，它跟不上是常态，于是「presence
      少发了」与「控制台的事件流不完整」在那里完全一样。
- [x] **负载照 AWS 的两种形状**（OBS-167），含 `ipAddress` 只出现在上线事件里。
      映射的来路：`sessionIdentifier` = 节点 ID + 所有权 epoch（带节点 ID 是
      因为 epoch 跨节点不可比，CLU-131）、`principalIdentifier` = 证书指纹
      （AWS 的「证书 ID」就是证书的 SHA-256，两者同一个东西）、
      `versionNumber` = **epoch**，以及一个 AWS 只在 exclusive thing 下才带的
      `thingName`（本实现只要证书绑定了设备就带）。QoS 取 1 是本实现的选择而
      不是对齐——AWS 文档没写 lifecycle events 的 QoS。
- [x] **提交前对照 AWS 文档核对了一遍，查出一处真缺陷与四处不准确的断言**
      （OBS-172）。缺陷是 `versionNumber`：第一版取事件总线的 `Seq`，而 AWS
      文档写明**同一次连接的上线与下线带同一个 versionNumber**（按连接递增，
      可能跳号），取 `Seq` 会让订阅方把一次连接读成两次——而用例还反向断言了
      「严格递增」，也就是说**用例在替错误的语义背书**。另四处：`AUTH_ERROR`
      被写成「永不产出」（其实会，AWS 对它注明的前提正是「之前有活着的连接」）、
      QoS 1 被写成「与 AWS 一致」（文档没写 QoS）、`AdministrativeAction` 漏掉了
      AWS 专为「用 API 断开连接」留的 `API_INITIATED_DISCONNECT`、而 `#`/`+`
      的 clientId 的处置其实与 AWS 完全相同却没敢这么写。
      教训与 §6.13 同源：那条说「自对自的用例证明不了签名」，这条说用例
      再多也证明不了「抄对了 AWS 的语义」——判据只能是对方的文档。
- [x] **clientId 拼不出合法主题名就放弃并计数，不转义**（OBS-165）。MQTT 的
      clientId 允许含 `+` 与 `#`，而主题名不许有通配符；转义之后
      `.../connected/+` 又匹配不上它，而「发出去了但没人收得到」比「没发」更难查。
- [~] **AWS 的第三个 presence 主题 `connect_failed` 没有实现**（OBS-171）。
      它报的是**从未上线**的连接尝试，与 OBS-163 的 `WasOnline` 判定正好相反。
      不顺手做掉是因为它带一条独立的安全取舍：把「谁在尝试连、用什么凭据失败」
      送给任何订阅得到该主题的客户端，而本项目的默认策略形状与 AWS 不同
      （AUTH-069 只放行 `$aws/things/<设备名>/*`）。要做之前先把取舍写下来。
- [~] **OBS-011 的订阅事件仍然没有**（`$aws/events/subscriptions/...`，OBS-169）。
      事件源早就有（`emitSub` 的 `KindSubscription`，字段齐备），缺的只是与
      presence 同形的那个消费者。这一条单独记，是因为 OBS-010 落地之后最容易
      发生的误读就是「保留主题事件都有了」。

### presence 的来源约束（OBS-173 至 OBS-176，2026-12-02）

- [x] **`$aws/events` 下的主题只许平台发，策略放行与否不参与判定**（OBS-173，覆盖面见 OBS-175）。没有这一条，
      任何一个拿到 `iot:Publish` 的设备都能伪造「某设备下线了」，而 OBS-167 刻意
      把负载做成与 AWS 逐字段一致，正好让伪造那条也能被照 AWS 样例写的解析代码
      吃下去；retain 为真时它还会留在主题上等着后来的订阅者。五条入口都拦：
      PUBLISH（排在三道限速之后、QoS 2 去重分支之前）、遗嘱、QoS 2 重发续上
      `pending.Topic` 那一支、`PublishData`（403 `AccessDeniedException`）、
      `PublishConsole`。刻意不拦 `PublishInternal`、`DeliverRemote`（拦了等于关掉
      OBS-166 的跨节点）与订阅/接收。判据：`internal/broker/platform_topic_test.go`
      与 `internal/server/presence_test.go`。
- [x] **拒绝事件不装成命中了策略语句**（OBS-174）。`StatementIndex` 只能是 -1，而
      日志与控制台此前把「有策略名」当成「有命中语句」，于是空串会打出
      `命中策略= 命中语句=-1`；更糟的是策略调试器只跑策略求值，对同一个请求答
      Allow 而线上是 Deny。现在 `PolicyName` 填 `<来源约束：平台保留主题>`，日志与
      控制台都按 `StatementIndex < 0` 跳过语句号，「如何排查」改指「这一条不出自
      策略」。仍记 `ExplicitDeny`：策略里很可能真有一条 Allow 命中了它，说成
      `ImplicitDeny` 会让运维去补一条永远不起作用的 Allow。
- [x] **覆盖面是 `$aws/events` 整个命名空间，不是 presence 前缀**（OBS-175）。这个
      命名空间下的消息全部由平台产出（presence、OBS-169 的 `subscriptions`、OBS-171 的
      `connect_failed`），而设备真正要发的保留主题在 `$aws/things/...`，按命名空间收口
      不会误伤。按 presence 收口才危险：那两族实现时只加消费者、不碰判定，新主题立刻
      可伪造**而现有用例照样全绿**。判据两条：`TestPlatformTopicCoversEventsNamespace`
      （正反两组）与 `TestPresenceProducerPrefixesAreGuarded`（把生产方自己的前缀常量
      喂回判定，守卫与生产方因此不是两份真相）。
- [x] **三条入口的可见性对称**（OBS-176）。此前只有 MQTT 那条有授权事件，另两条连
      一行日志都没有——专为「发现伪造」而存在的控制，在那两条路上看不见。分两层补，
      因为两层各自只有一半信息：计数在 broker 的单一出口（`denyPlatform`，
      `platform_topic_denied_total{via="mqtt"|"data"|"console"}`，再加入口时不会漏掉
      埋点），逐次留痕在 `internal/server`（broker 没有 logger，而「谁在试」只有宿主
      这层知道：access key id 由 `awsapi.Actor` 取，控制台操作者在 principal 里）。
      都不走审计——`audit.log` 里的动作应当是已经生效的；也不往授权事件里塞一个假的
      clientId，那两条路上没有设备主体。

### CA 部署适配（2026-11-30）

- [x] 单机 Compose 在主清单中提供自带 CA 环境变量和挂载配置。
- [x] 集群初始化先分发共享 PKI，避免各节点生成后再丢弃临时 CA。
- [x] Kubernetes 准备脚本支持导入自带 CA，并使用独立临时卷。
- [x] 部署文档提供两种 CA 来源的完整步骤，默认 HTTP 管理面使用 CSR 签发示例。
- [x] 集群部署仅保留 Kubernetes，移除 Compose 模拟部署。
- [x] 移除 `pki.enabled` 配置和关闭分支，证书签发始终启用。

### Kubernetes 部署复核（2026-11-30）

- [x] 固定三节点与命名空间，准备脚本显式生成有效复制 CA。
- [x] 生成材料完整后再保存，Secret 仅创建；重试复用材料，冲突不覆盖。
- [x] StatefulSet 使用 OnDelete，文档提供停服统一升级步骤。
- [x] 服务端 TLS 证书从 Secret 读取，支持仅更新服务端证书后重建 Pod。

### 单层 CA 与自带 CA（PKI-014 修订、PKI-115 至 PKI-119，2026-11-30）

记法按本文「状态约定」：`[x]` 要求已实现、有测试覆盖、`make gate` 通过三者同时成立。

- [x] 两级 CA（离线根加在线签发 CA）退场，改为一张自签 CA 直签服务端与设备证书。
      理由不是做不出两级，而是**它换不到对应的安全性质**：自动签发要求签发私钥
      在线，中间 CA 之后在线那把私钥照样能签出任意设备证书。要把私钥挪下线得靠
      「应用自己签发」那条路（未实现）。记在 PKI-014 与 PKI-115。
- [x] 自带 CA（`pki.ca_cert_file` / `ca_key_file`，环境变量同名）：成对校验，证书
      只许一张自签 CA，校验 CA 权限、有效期、自签与私钥匹配；**输入只读**，外部
      私钥不进数据目录（PKI-116）。判据 `TestCustomCATLS`、
      `TestCustomCARejectsInvalidMaterial`（九格）、`TestCustomCAConfigCLI`。
- [x] `init` 对已有 PKI 只有「原样跳过」与「报错」两种结果（PKI-117），修订
      CLU-104 的后半句。推论：编排里拷 PKI 必须原子（k8s initContainer 改成先拷到
      `pki.seeding` 再 rename），且**没有「重签内置服务端证书」这条路**。判据
      `TestInitDoesNotReplacePartialPKI`、`TestInitIfNeededCreatesMissingPKI`。
- [x] 文件名统一为 `ca.pem` / `ca.key` / `server.pem` / `server.key`，设备导出
      `ca.pem`（PKI-118）。五个验收脚本、控制台文案与下载名、三份 SDK 示例、
      教程正文同步；`chainPem` 这个 API 字段名不动（冻结契约）。
- [x] `pki.enabled` 退场，启动必定加载签发 CA，加载不出即拒绝启动；由此
      `Server.ca` 恒不为 nil，管理面与兼容面不再判「CA 在不在」（PKI-119）。
      四个退场键**保留字段并逐条给出说得清的错误**（house style 同 CLU-195），
      判据 `TestRetiredPKIKeysExplainThemselves`。
- [x] 端到端 mTLS 装置（`internal/broker/mtls_test.go`、握手基准）改成单张自签 CA
      ——它此前建的是两级，也就是在验一个生产已经造不出来的链形状（TST-095 修订，
      与第 13 条同一条教训）。`internal/pki.CreateIssuingCA` 保留，用途只剩给
      「只接受单张自签 CA」造反例材料。
- [x] k8s 清单内嵌配置新增一条可加载性门禁（`TestClusterK8sConfigIsLoadable`）：
      它顺带拦「只剩注释的小节」——`pki:` 下面一行配置都不剩时那个键的值是 null，
      而 null 与"没写这个键"在解析器那里不是一回事。
- [x] 门禁外的四项验收在本机跑过（2026-11-30）：`make cluster-test` 全部通过
      （含杀 leader、成员变更、跨三节点的持久会话与离线队列）、`make console-e2e`
      37/37、`tests/aws-sdk/run.sh` 通过、`tests/device-sdk/run.sh` 18/18。
      这几项验的正是改名碰到的面：设备侧的 `ca.pem`、控制台的下载名、
      兼容面与真实 Device SDK 的信任文件。

### 发布工作流的接线门禁（TST-262，2026-11-30）

记法按本文「状态约定」：`[x]` 要求已实现、有测试覆盖、`make gate` 通过三者同时成立。

- [x] **v0.0.8 的 release 挂在冒烟测试最后一行**：上一轮把 `init` 的日志从
      「PKI 已生成」改成「PKI 已初始化」（PKI-115 至 PKI-119），而 `release.yml`
      里那条 `grep -q` 还写着旧的那句。字面量已对齐到源码那一句。
      **gate 与 main 上的 ci 全绿**——那个字符串不在任何 Go 代码里，编译期与
      测试期都没有东西认得它，所以它只能在打 tag 时暴露，而那时镜像已经推到
      `ghcr.io` 并打上了 `latest`。
- [x] **判据进门禁**（`TestReleaseWorkflowWiring`，TST-262）：按非注释行扫两份
      workflow，比对四样——`grep -q` 的字面量在非测试的 Go 代码或 shell 脚本里
      找得到、`-v $PWD/<路径>` 的宿主路径存在、`file:` 的 Dockerfile 存在、
      `make <目标>` 与 `./cmd/...` 都真有。另断言「至少有一条 grep 判据」：
      判据被删没有任何现象，冒烟照样绿，而 `/readyz` 在 PKI 没生成时也返回 ready。
- [x] 三种形状均已反向验证（改回旧措辞、把挂载路径改成已退场的
      `deploy/standalone/`、把 `make gate` 改成不存在的目标，各自当场红）。
      第一版**漏掉了字面量那一条**：这个测试文件自己的注释里就写着「PKI 已生成」
      那句旧措辞，于是用例替自己的注释背了书——现在字面量不在 `_test.go` 里找。
- [ ] 冒烟那一步仍然是「先推镜像再冒烟」。把冒烟挪到推送之前（本地 load 后起
      容器，通过再 push）才能让「镜像起不来」不污染 `ghcr.io`；这一轮没做，
      因为多架构构建下的本地 load 要单独跑一遍 amd64。
- [x] **同一轮重写了 CLAUDE.md：1050 行 / 78 KB → 392 行 / 28 KB。** 它当时的问题
      不只是长，而是**写成了第二份 PRD**：第 6 节那 34 条每条 10 到 50 行，带完整
      战例、实测数与反向验证记录，而这些本来就都在 `docs/prd/` 与本文件里（逐条
      核对过：34 条引用到的 ID 在 PRD 里全都有正文）。第 7 节「实现状态」更直接，
      317 行里大半是 `docs/baseline/throughput.md` 与本文件的抄写。
      现在的形状：第 6 节每条只写「要做什么 + 写错会怎样 + 判据」（1 到 6 行），
      第 7 节只留几件跨包而代码里看不出来的事（`Save` 的 `Queued` 约定、三类主体
      表、各层复制方式表、读基线数的六条）。**34 条的编号与内容原样保留**：仓库里
      有 67 处按号引用（22 处在代码注释里），而且代码注释里直接引号引用的那七句
      原话（「锚点找不到一律 Fatal」「本机全绿不构成没有这类缺陷」等）逐句核对
      仍在。
- [x] 顺带修掉抄写导致的失准：原 §7.7 节头写「最近一次重跑 2026-11-22」而紧跟的
      数字是 11-28 的；`fuzz-short` 写 14 个目标而实际 15（TST-254 已逐个比对，
      所以干脆不写数）；原 §6.19 写「集群建连每秒一百条上下、影子每秒四十条上下」
      而那两个数早已作废（本文 1478 行就记着「已经不是了」）；§3 的包清单缺
      `sigv4`/`awsapi`/`trace`/`baseline`，且把 `registry` 仍写成「v0.1 临时实现」
      （它现在只做预置）。**结论写进文件本身**：性能数字一律指回基线页，不在
      CLAUDE.md 里留副本。
      外部按节号的两处引用（本文件与 `docs/mqtt-reliability.md` 的「§7.7」）已随
      结构改为「§7」。

### 写出池刷写计数的时序断言（TST-263，2026-11-30）

记法按本文「状态约定」：`[x]` 要求已实现、有测试覆盖、`make gate` 通过三者同时成立。

- [x] **推 main 的 ci 在 `make test-race` 上红了一次**：`TestStats` 报「写出池应有
      刷写计数」。不是新缺陷，是一条**在窗口里断言**的用例——`flushed.Add(1)` 在
      `c.nc.Write` 之后，而用例的可观测点是客户端读到 SUBACK。
- [x] 窗口是 CONNACK 改直写那一轮打开的（它不再计数，于是这一栏只剩 SUBACK 那一次
      刷写、零余量）。判据改成 `waitFor` 轮询到计数出现；**没有**把计数挪到 `Write`
      前面（那会把写失败也记成刷写）。
- [x] 反向验证：在 `flushed.Add(1)` 前插 20ms，原断言稳定复现 CI 那条同样的失败
      信息，新断言在同一窗口下通过；去掉注入后 `-race -count=20` 全绿。
- [x] 本机 `-race -count=260`（含 `-cpu=2`）复现不出来——又一次「本机全绿不构成
      没有这类缺陷」（§6.24）。所以**这一类只能靠在报错处等它收敛**，不能靠在本机
      多跑几次确认。

### access key 的命令行发放（API-131、API-132，2026-11-30）

记法按本文「状态约定」：`[x]` 要求已实现、有测试覆盖、`make gate` 通过三者同时成立。

- [x] **`openiotd awskey create --role <reader|operator|admin>`**（另有 `--note`、
      `--validity`、`--data-dir`、`--config`），输出直接给出 `AWS_ACCESS_KEY_ID`
      与 `AWS_SECRET_ACCESS_KEY`。此前只有控制台与手写 curl 两条路。
- [x] **没有离线路径**：access key 只在复制的控制面里（AUTH-086），节点没起时报错
      并指出 `openiotd serve`，不回落到任何本地文件——回落就是第二个真相
      （PKI-114 的同一条教训）。HTTP 层失败（401/403）一律报错，不进回落分支。
- [x] `--role` 必填、无默认值，校验走服务端同一个 `awsapi.ValidRole`；审计只由服务端
      记（实跑确认 `CreateAWSKey` 两把钥匙两行，CLI 没有重复追加）。
- [x] 判据：`cmd/openiotd/awskey_test.go` 四条走假管理面（端点、请求体形状、拨不通
      与 401 两条分支、角色校验发生在请求之前），**外加真节点实跑**：用它发的
      operator 钥匙以真实 SigV4 `POST /api/aws/things/x` 得 200、`GET /things`
      列得出来、reader 的同一请求得 403、改错 secret 得 401。假管理面证明不了
      「请求体是真服务端收的那个形状」（§6.13 的同一条）。
- [x] **顺带修掉教程里一条从来没跑通过的 curl**（API-132）：`expires` 写成
      RFC3339 字符串，而那个字段是 int64——照教程原文执行返回 400
      （`cannot unmarshal string ... of type int64`）。也就是说文档给的两条路里，
      唯一不要浏览器的那条自写下起就是坏的，而 SDK 那一章的代码块有锚点注入
      （UI-080）、手写的 shell 片段没有任何机械判据。
- [x] 同一段里还有一处与 AUTH-092 相反的说法：secret「以加密形式保存，仅在验签时
      解密」。静态加密整条退场之后它是**明文**随复制日志存放
      （`TestAWSKeySecretIsOnDiskInClear` 正面断言它在磁盘上找得到）。这一处比坏掉的
      curl 更要紧——读者据它判断备份的敏感级别。中英两份均已改正，并把命令行那条
      列为第一选择；`make console` 已重建产物（§6.1）。
- [ ] 教程里手写的 shell 片段仍无机械判据。要补就得在验收里真的执行它们
      （tests/aws-sdk 那条已经在跑真 boto3，但它不读教程），这一轮只把当前三处写对。
- [ ] `awskey` 只有 `create`。停用、删除与列表仍在控制台与管理面
      （`PATCH`/`DELETE`/`GET /awskeys`）；要不要给 CLI 补齐这三条没有定论——
      发放是预置动作（常在没有浏览器的机器上做），而停用与删除通常是应急动作，
      那时运维手里一般有控制台。

## 架构 review 后的四项整理（2026-12-02）

起因是一次对整体架构与实现的通读。结论是取舍方向站得住，问题集中在四处：
一处用户可见的静默分歧（保留消息丢一条广播没有自愈）、一处同一协议写了
两遍、两处"一个文件装了几类事"。按从低风险到高风险的顺序做完，门禁全绿。

### 保留消息的摘要对账（MQTT-163 至 MQTT-165、OBS-177、TST-264）

- [x] 这是四项里唯一一条**用户可见**的缺陷：稳态下丢一条广播（队列满或发送
      失败）之后，那个节点一直缺这一条，直到该主题下一次发布或有新对端出现，
      而两边都不报错。表现是"同一个 retained 主题在不同节点订阅拿到不同结果"，
      也是最难归因的那一类。MQTT-125 把它写成边界、补法记为"下一阶段"。
- [x] 摘要在 `router.RetainedStore.Digest`：条数加逐条 `(topic, Counter, Node)`
      哈希之和，顺序无关（map 遍历顺序每次都不同），不含负载（`Version` 唯一
      标识一次写入）。**墓碑与过期项都不算**——两个节点的回收时刻天然不同，
      算进去的话稳态下也持续不等，对账就变成每三轮拉一次全量的永动机。
- [x] 判定三道闸：连续 3 轮不等才动；本地集合这一轮变过就不判定并清零全部
      对端的计数；同一对端两次补齐至少隔一分钟。补齐与"新对端出现"共用同一条
      分片 dump，只拉不推（同一份摘要在两边算出同样的不等）。
- [x] 通告里单独一位标明"带了摘要"：空集合的摘要正是条数 0、和 0，而旧节点
      根本不填这两个字段，混同的后果是新节点把旧节点永远当成空集合。
- [x] 没有做 MQTT-125 原先写的"按主题前缀分桶"。分桶省传输量，而补齐路径就是
      已有的分片 dump、条数受 `topic.Limits` 约束；换来的是一轮额外往返协议与
      每桶状态。触发条件写进 MQTT-163，不是忘了。
- [x] 判据：`retainedsync` 包里的两条自愈用例（丢负载、丢清除各一条，后者走
      墓碑那条路）、三条判定用例、以及 router 的两条摘要性质用例。**四条反向
      验证过**：把墓碑算回摘要 → 摘要用例与跨包的丢清除用例立刻红；去掉"本地
      在变就清零" → `TestReconcilerRestartsCountAfterLocalWrite` 红。
      另两条反向（只去掉 `!stable` 那道闸）**不红**——两道闸互为冗余，判据因此
      钉的是行为而不是机制，这一点记在用例注释里。
- [x] 集群验收加一段（TST-264）：稳态下 `retained_resync_total` 必须为 0。
      它只有真进程钉得住，要的正是三个各自有钟、各自回收墓碑的节点。

### 领导者二次合批合一（CLU-199）

- [x] `store.MergeSessionProposals` 与 `server.mergeShadowShardProposals` 原先是
      同一段循环的两份实现。会话那份带着一串踩出来的守卫（单飞、嵌套校验、
      `consumed==0` 的回退），影子那份是简化副本，而它算出来的 `widths` 因为
      `MergeIgnoresResult` 根本没有消费方。判定收到 `cluster.MergeProposals`，
      两边只留线格式（都是热路径上的拼字节，不并）。
- [x] 顺带补一条**对端输入的宽度上限**：单条输入声明的子命令数超过它那一段的
      位宽（会话 64）时报错，而不是截成 `uint8`。原先这个上限只由发送侧的合批器
      保证——§6.13 的同一形状，一条声明 300 个子命令的输入会让宽度记成 44，
      之后每条的判定位全部错位。
- [x] 两条微基准都变快了（2000 次/档，同机）：会话 328 → 288 微秒/次
      （少了对非批命令的第二次解码），影子 108 → 61 微秒/次（手拼 JSON 取代
      结构体 Marshal）。会话那条每次合并多 27 KB（两个 scratch 从"每条输入一份"
      改成"每次合并一份"，省掉的是每条输入 12 KB 的清零）。
- [x] 判据：`cluster/mergeproposals_test.go` 十条，覆盖空输入、第一条失败整批
      失败、后面失败只提前缀且**不跳过**、单飞在首位与在中间、条数与字节两种
      上限、单条过宽报错、单条不重编码。

### 两处文件拆分（ARCH-079、ARCH-080）

- [x] `internal/store/sessionrepl.go` 1938 行 → `sessionwire.go` 456 +
      `sessionapply.go` 923 + `sessionrepl.go` 614。三类里线格式是**跨进程契约**
      （两边可能是不同版本），apply 只是本地怎么应用——放在一起时这个区别看不出来。
- [x] `internal/server/cluster.go` 2188 行 → `cluster.go` 793（复制组装配与启动）
      + `shadowcluster.go` 563 + `gossip.go` 302 + `fanout.go` 155 +
      `clustermembers.go` 80 + `takeover.go` 66。
- [x] 两次都是纯搬移，判据是拆前拆后的顶层声明集合逐条相同（脚本比对）。
- [x] 保留消息的跨节点同步整体搬成 `internal/retainedsync`（九个方法加七个字段
      原先挂在 `Server` 上）。它只要四样东西：路由器、一个发消息的出口、一个
      冷层、一个时钟；宿主只剩"在通告循环里调三个方法"。判据是用例里有没有
      `Server`——对账的全部判定现在都在不起任何监听的用例里跑，包内覆盖率 87.7%。

### 选择性副本因子的两处收口（CLU-200）

- [x] `shadow_replication_factor` 非零时**也**冻结在线成员变更。原先只查会话那
      一个，于是只开影子 RF 时成员变更照常通过——而影子那一侧同样做过
      `PruneNonLocal`，丢的是影子，现象一样难归因。错误里点名是哪个键。
- [x] 两处互相矛盾的说明统一掉：`cluster.ShardOptions` 的注释写着"生产须等放置
      元数据持久化后再开放"，而配置字段的注释写着"生产建议设为 3"。真实情况是
      它生效、校验齐备，代价是冻结成员变更。
- [ ] "改 RF 要重建数据目录"这条边界还在，缺的是**逐分片的 Raft 副本迁移**。
      放置本身早就落盘了（CLU-140 的 `session-layout.json` / `shadow-layout.json`，
      不一致即拒绝启动）——**本条初稿把它写成"放置元数据仍未落盘"，那是错的**，
      而且与 CLU-140 直接矛盾。错因正是这次 review 要治的那件事：同一个事实
      有两处说法（`cluster.ShardOptions` 上那句"须等放置元数据持久化后再开放"
      写在 CLU-140 落地之前，一直没跟上），而我照着旧的那处写。判据只能是
      代码（`ensureShardLayout`）。四处说法已统一。

### 顺带删掉的死代码

- [x] `cluster.Mesh`（有界的按对端帧队列）唯一的调用方是它自己的用例。生产走
      `MeshTransport` 加 CLU-139 的按对端合批队列，而那一侧的背压另有用例
      （`meshnode_test.go`）。它正是 ARCH-070 自己写下的那个形状——机制有测试，
      不等于它还在被用。
- [x] `SwitchableOwnership.pump` 里一条 `break` 是死语句（它跳出的是 `select`
      而不是 `for`，而后面那条 `break` 才是起作用的那个）。行为本来就对，删掉
      并补上"为什么丢最旧的那条"。
- [x] `internal/cluster/tlsnode.go` 开头那段还在讲 `hashicorp/raft` 的
      `NetworkTransport`——换到 dragonboat 之后没跟上。1247 行的文件，这段是
      读者的入口。
- [ ] 没有加"非测试代码里没有调用方的导出构造函数"这条门禁。它能机械地抓住上面
      第一条，而这类残留以后还会有；没做是因为判定要排除合法的例外（库的公开
      API、只给测试用的构造器），那需要一张豁免表，而豁免表自己又需要测试
      （ARCH-070 的同一条）。

## 顺着"放置是否落盘"查出的一条边界（2026-12-02，CLU-201、TST-265）

起因：上一节写错了一句话（"放置元数据仍未落盘"），改正时去查副本迁移到底
缺什么，结果 grep 出全仓库只有一处 `SyncRequestAddReplica`，而它只对元数据
组调。

- [x] **在线加进来的成员只参与元数据，不承载数据面。** 分片成员在冷启动那一刻
      定下（bootstrap 节点把全部初始副本写进 `StartOnDiskReplica` 的 `initial`），
      `mode=join` 只是"别 bootstrap，从日志里拿成员表"；在线加进来的节点不在
      任何分片的成员表里，也没有任何地方会把它加进去。
- [x] 实测（集群验收里加的那一段）：d 加入后 `/readyz` 回 **503**，`shards`
      分项是「等待会话分区组选出 leader」，MQTT 端口 **拒绝连接**。元数据那一侧
      是好的——`/api/admin/v1/things/lamp-1` 读得到设备与策略绑定。
- [x] **为什么此前不可见**：验收里"新成员 d 追平了既有数据"只走管理面，而元数据
      组确实把 d 加进去了。这正是 §6.13 那条的另一个形状——判据选在了不会失败
      的那一侧。
- [x] 已按边界钉住（TST-265），不是按能力：实现副本迁移之后那一段必须变红，
      那时改成正面断言。两份 README 的限制说明与能力表都写明了"扩容只能带上
      新节点重建集群"。
- [ ] 真修要实现**逐分片的 Raft 副本迁移**：成员变更时按新节点应当承载的分片
      逐个 `SyncRequestAddReplica`，并处理"加到一半失败"（部分分片有它、部分
      没有）与放置布局的重写——而布局当前是不可变的，所以这一步同时要把
      CLU-140 的那条不可变约束放开。它与 CLU-200 是同一件事的两面，不是两件。

## 逐分片副本迁移：底层开始实现（更新于 2026-12-08）

- [x] 语义写进 CLU-202 至 CLU-207 与 TST-266。先定再写的理由是"加到一半"是这
      件事里唯一会静默出错的地方，而回滚路径天生最少被执行。
- [x] 查清了一件原先说错的事：缺的**不是**"少调了 N 次 `SyncRequestAddReplica`"。
      放置现在是三份互不知情的真相——分片的 raft 成员表（冷启动时定）、各节点
      内存里从自己配置算出的 `placement`/`replicaNode`、以及各节点磁盘上的布局
      文件。只补第一份的话，新节点按自己的配置认为自己是每个分片的唯一成员，
      而已有节点连 `replicaNode` 都查不到它——路由不出去、本地读读空，都不报错。
- [x] 定的语义是**收敛而不是回滚**：成员变更 API 改成"声明期望放置"，原子单位
      是那一条日志，之后由各节点的收敛循环按目标幂等推进。"加到一半"于此不是
      需要修复的状态，而是尚未收敛——可观测、会自愈、不需要运维重跑。
- [~] 已增加包内的逐分片迁移底层（CLU-208～210）：非投票加入、目标副本读屏障、
      提升、交接守卫、逐个移除；每轮从真实成员表恢复，无需本地进度标记。
      数据分片启用有序配置变更。**生产管理接口与后台循环尚未接入**，不能用于线上扩缩容。
      单元用例覆盖提交后丢响应、滞后副本、过期配置及交接失败；真实 TLS/Raft 用例
      覆盖新副本磁盘恢复、原 leader 停止后继续迁移及全部目标副本的有序数据校验（TST-267）。
- [x] 本批底层验证：`go test -race ./internal/cluster -run TestReplicaMigration -count=3`、
      `make gate` 与 `make cluster-test` 全部通过，整体覆盖率 86.2%。
      真实进程验收仍验证 CLU-201 的现有限制；它通过不代表新成员已经能承载数据面。
- [~] CLU-202 的初始放置已进入元数据日志（CLU-211、CLU-212）：会话与影子布局
      一起原子播种；状态机事务内判缺失，竞争播种不覆盖已提交布局；join 配置只有
      自身时也从复制记录读取完整放置。数据分片现在在元数据追平与布局加载后启动。
      旧布局守卫仍逐节点验证，未分配的新成员保持不就绪；真实 Raft 重启不重复播种。
      动态目标布局与副本身份分配尚未开放，当前仅接受布局第 1 代。
- [x] 初始复制布局验证（TST-268）：条件写入、竞争播种、join 等待与真实重启用例通过；
      四节点仅配置本地身份的 RF=3 真实 Raft 路由用例通过竞态检查。
      `make gate` 与 `make cluster-test` 全部通过，整体覆盖率 86.0%。
- [~] 动态布局身份模型（CLU-213）：有效/目标布局、分片身份分配上界与代数作为整体；
      新增与重新加入分配新身份，保留副本不变；拒绝并发目标、空分片和溢出。
      已增加恢复与快照隔离测试，以及真实 Raft 同主机删除后重新加入测试（TST-269）。
      初始身份已随版本 2 布局记录播种，旧记录条件升级从权威布局派生（CLU-214）；
      生产动态目标提交、后台调度与路由切换仍待接入，不能据此开放扩缩容。
- [x] 副本身份模型与同主机重新加入验收：`make gate`、`make cluster-test` 通过，
      整体覆盖率 86.1%（此记录对应 CLU-213，后续版本 2 与 HRW 的全量门禁另行运行）。
- [~] HRW 动态目标策略（CLU-215）已实现，并可生成带新身份的迁移目标；
      增删节点低搬迁属性与并发身份升级竞态测试通过（TST-270）。
      旧布局转换仍必须走后续生产迁移，不能直接替换路由。
- [~] 运行时路由改为不可变快照（CLU-216）：读写、ownership、屏障与副本停止
      改为逐分片身份，leader 缓存按快照隔离；初始指纹保持兼容。
      已补交叉身份、并发快照及迟到响应测试（TST-271）；动态发布尚未接线。
- [x] 路由快照阶段全量验证：修复历史测试的快照发布装配后，`make gate` 与
      `make cluster-test` 通过，整体覆盖率 86.0%；生命周期变更另行跑门禁。
- [~] 本地副本生命期（CLU-217、CLU-218）：生产初始 Open 绑定身份；新 learner
      有独立启动和带身份屏障，物化清理/进度/身份同事务提交，关闭覆盖未发布 learner。
      原子失败恢复、同身份重试及真实 learner 启动的竞态用例已通过（TST-272）。
      跨节点 RPC、后台循环、退役及进程重启恢复仍待接入。
- [~] 跨节点控制（CLU-219）：mTLS 启动/身份屏障 RPC 只接受布局摘要引用，
      目标先追平元数据再校验权威记录；已与单分片 Raft 迁移步骤组合。
      权威读取与过期/伪造请求拒绝用例通过；真实跨节点加入、追赶、提升及完成
      的单分片流程连续 3 次竞态测试通过（TST-273）。
      自动调度、动态意图入口、路由交接和安全退役尚未接通。
- [x] 生命周期阶段全量门禁及集群验收通过，整体覆盖率 85.7%；后续 RPC、
      动态恢复与后台控制改动另行进行全量验证。
- [~] 动态恢复与目标提交（CLU-220、CLU-221）：启动读取逐分片当前/目标身份，
      在途 learner 可恢复；会话与影子目标经整条条件记录竞争提交，内部入口已实现。
      恢复与并发意图竞态测试通过（TST-274）；真实服务器带在途会话/影子目标重启
      通过，修正 Dragonboat 初始副本必须保留 bootstrap 参数的恢复约束。管理面尚未开放。
- [~] 后台自动推进（CLU-222）已挂接在设备就绪前：分片 leader 逐轮重读并重试，
      轮转起点避免失败分片长期占住队首；尚未接交接确认、完成提交与退役。
- [~] 路由交接与退役（CLU-223、CLU-224）：目标投票/屏障验证后提交路由阶段，
      服务节点确认新快照后才删除旧 Raft 成员；目标实际成员完全收敛后停止旧实例，
      再条件提交完成布局。已添加真实扩入/交接/缩容连续写入测试（TST-275）。
      完整进程故障、管理面节点退役和 MQTT 端到端验收仍待完成。
- [~] 迁移状态与指标（CLU-225）：只读鉴权布局接口、期望/运行/服务身份及 pending
      指标已接入；真实单节点与鉴权用例已添加（TST-276）。完整故障下的进度验收待完成。
- [~] 动态请求边界（CLU-226）：内部入口仅接受真实获准成员，复制地址取自成员表；
      leader、读屏障、空/重复/未知目标校验已接入，HTTP 写入口仍等待端到端验收。
- [~] 双 Server 后台扩缩容（TST-278）真实 mTLS/Raft 竞态测试通过：每次只提交一次目标，
      后台完成布局，新节点恢复持久会话并补发扩容前的 QoS 1 离线消息。
      修复拨号依赖读屏障及稀疏 join 无法解析 leader 身份的问题（CLU-227）；
      数据副本缩容后仍能从无本地副本节点入队，重新扩入采用更大身份并恢复会话与消息。
      此测试保留元数据成员，整节点退役与进程故障仍待完成。
- [~] CLU-204 的后台收敛与副本生命周期、CLU-205 的指标、CLU-206 的升级播种
      及路由切换确认已接入。下一步补齐独立进程故障恢复、管理面安全退役与
      完整节点退出验收；已移除的分片副本号由单调分配身份保证不复用。
      **上述链路与 TST-266 全部完成之前，不得拆掉 CLU-200 的冻结闸。**
- [ ] 标 v0.4 而不是 v0.1：它要动元数据命令的形状（加一条放置命令），而那是
      跨版本持久的，照 §6.30 属于协调升级。v0.1 的边界由 CLU-201 与两份 README
      的限制说明兜住。

## 摘要对账的一处自带代价：扫描压在发布路径的锁上（2026-12-02，待定）

- [x] 实测（同机，`BenchmarkRetainedDigest*`，50 万那一档单次测量不入 make bench）：
      1 千条 **0.05 毫秒**、10 万条 **4.9 毫秒**、50 万条 **35 毫秒**。
- [~] `Digest()` 是**全表扫描且持 `RLock`**，而发布保留消息走 `apply()` 要写锁。
      于是在 `retained_count` 配额的上限（50 万，QTA-040）附近，每个通告周期
      （默认 1 秒）有约 35 毫秒的保留消息发布停顿，并常驻约 3.5% 的一个核。
      常见规模（≤1 万条）是 0.5 毫秒以下，不是问题。**所以这是一条上限侧的
      代价，不是现在就疼**——但它是对账这件事自带的，不该只留在基准里。
- [ ] 降频不是"把周期调大"那么简单，**两件事是耦合的**：判定要求"本地摘要在
      两次判定之间没变"，而降频会让线上那份摘要最多陈旧 N 个周期。自己陈旧不
      影响自己的判定（集合没变则摘要正确），但**对端**拿着我这份陈旧摘要与它
      自己的新摘要比，就会判出一个只因我陈旧而存在的分歧。要安全降频得在线格式
      上多一位「这份摘要是在本地集合静止时算出来的」，收端只与带这一位的比。
- [ ] 增量维护（写入时 `Sum += h(新) - h(旧)`，加法可逆正是选它而不选异或的
      原因之一）看着更对，但**被过期项挡住**：过期是时间到了就生效、没有任何
      事件，于是增量算不出它何时离开摘要。把过期项留在摘要里又会因各节点清理
      时刻不同而持续不等（MQTT-164 排除它的全部理由）。真要做得给"带过期时间的
      条目"单开一个索引，只扫这一小部分。
- [ ] 结论：**先不改**。两条路各自都要动线格式或加状态，而当前的代价只在配额
      上限附近才显形；先把这条写下来并留住基准，等真有大保留集合的部署再按
      实测决定走哪条。要动的话优先「加一位 stable + 降频」——它比增量维护小得多。

- [~] 动态副本重启角色（CLU-228、TST-279）：真实服务器缩容/新身份重入后的重启
      暴露历史 learner 晋升重放 panic，启动角色已按初始布局身份恢复；新增会话恢复回归。
      最新完整门禁与进程故障验收仍待完成。
- [~] 影子与会话共同迁移（TST-280）：每类两个分片共同扩容、缩容、重入和重启
      竞态用例通过，影子内容及版本连续、无本地副本时转发读写有效；
      影子 MQTT/HTTP 全协议与迁移期间持续负载尚未覆盖。
- [~] 控制面非投票成员（CLU-229、TST-281）：复制层启动/加入接口及成员角色已接入，
      管理面 quorum 改为只统计 voter；真实追赶、离线、重启和移除竞态回归通过，
      bootstrap 拒绝及 HTTP 成员接口角色/多数派回归通过，完整门禁正在运行。
      服务端配置、复制投票上限和数据承载已由后续 CLU-230、CLU-231 接入；自动晋升仍待实现。
- [~] 服务端非投票元数据角色（CLU-230、TST-282）：配置、加入请求角色、本地初始角色
      守卫已接入；投票和非投票两种元数据角色下，会话/影子多分片的完整扩缩容及
      重启竞态回归通过。复制的投票数量上限由 CLU-231 接入，自动晋升策略仍未实现。
- [~] 复制的投票数量上限（CLU-231、TST-283）：初始布局保存上限，join 继承；
      有序元数据成员变更绑定实际计数和成员版本，并发竞争最后名额及管理 API
      达上限后非投票加入竞态回归通过。上限一的双角色多分片迁移/重启回归通过。
      旧集群默认零不追溯限制；自动晋升/替换仍未实现，完整门禁及集群回归正在运行。
- [~] 退役完成前恢复窗口（CLU-232、TST-284）：反向测试确认旧实现重启已退役身份；
      加入按分片/身份持久化的退役记录，控制面仍在途时跳过旧身份，并保留目标路由检查。
      真实 Raft 回归、记录隔离/损坏校验及双角色 MQTT/影子扩缩容重入回归通过；
      未完成迁移不写退役记录，旧路由要求退役身份时拒绝恢复。独立进程故障尚未覆盖。
- [~] 独立进程故障恢复（TST-285）：提交唯一扩容意图后强制终止协调进程，原磁盘
      重启后自动收敛，新节点恢复 MQTT 持久会话及离线消息，真实子进程竞态测试通过。
      该用例只有一个元数据 voter，尚未覆盖协调节点永久离线、多 voter 接管及过期节点围栏。
- [~] 局部分片故障恢复（TST-286）：独立进程仅关闭新增节点影子分片组，会话分片
      继续完成；新节点不就绪、不开放 MQTT，恢复影子后不重发意图即可收敛，MQTT
      会话与离线消息恢复已通过；影子 pending=1、会话 pending=0 及恢复后清零断言
      通过，SIGKILL 和局部分片故障共用装置竞态回归通过。整节点永久离线围栏仍待完成。
- [~] 节点删除前放置隔离（CLU-233、CLU-234、TST-287）：拒绝仍承载数据/迁移在途的
      节点删除；允许删除前先 CAS 提交放置排除记录，规划与重新接纳拒绝被排除身份。
      最后一个 voter 按真实投票集合保护。真实 MQTT/影子已承载节点删除拒绝、无数据
      副本节点排除及重新接纳拒绝回归通过；完整门禁和集群回归正在运行。
      仍须完成设备接入停止、连接排空及退役确认协议。
- [~] 接纳策略与成员版本绑定（CLU-235、TST-288）：实际成员版本先于权威策略读取，
      期间删除成员会使旧加入请求失效，真实 Raft 竞态回归通过；已排除身份不能启动数据面。
- [~] 设备排空确认（CLU-236、TST-289）：复制 mTLS 排空 RPC 读取自身退役授权，设备
      监听与关闭互斥，收到排空成功后才删除元数据成员。未授权/重复停止/禁止重新开放
      回归通过；双角色用例已覆盖活动连接排空和剩余节点恢复，最新完整回归仍在验证。
      门禁曾出现重启后 MQTT 暂时不可用，单独重跑未复现，不能据此记完整通过。
      离线节点围栏、排空失败后的后台自动重试与持久完成状态仍待实现。
- [~] 节点退役后台续跑（CLU-237、TST-290）：元数据 leader 从已复制排除记录重试
      排空与删除，前后台共用串行出口；空成员表不作为完成证据。新增真实节点故障注入，
      验证排空失败不提前删除、故障恢复后无需重发请求；针对性竞态回归运行中。
      已有设备 SDK 验收 18/18、真实进程集群验收通过；新改动之后须重新运行完整门禁。
      被排除节点崩溃重启恢复、离线围栏与独立退役完成状态仍未实现。
      首轮新回归暴露无截止时间的 Raft 查询及退役后重连超时；已补齐查询超时，
      权威成员读取不再回退启动配置，也不接受占位身份。针对性真实 Raft 用例通过，
      最新双角色端到端通过；重复回归保留节点日志以继续定位重连波动。
      本轮真实进程集群验收通过，完整门禁运行中，未将间歇性问题记为解决。
- [~] 退役后重连阻塞定位（CLU-239、TST-292）：重复回归捕获 CONNECT 已 Claim 成功，
      随后同步驱逐旧节点时阻塞在元数据 SyncGetShardMembership 的调用栈；已改为
      使用配置/已验证地址发送尽力通知，并加确定性禁止共识查询测试。真实重复回归运行中。
      另有重启后影子 ReadIndex 返回 shard not ready，尚未解决；不能将全部重启问题归于驱逐。
      驱逐通知确定性竞态测试通过；投票节点完整扩缩容/重入/重启/退役链连续三轮
      竞态测试通过（122.709s），此前捕获的退役后 CONNECT 共识查询阻塞未再出现。
      最新完整门禁及真实进程集群回归仍在运行；重启就绪窗口另列待修，不据此关闭。
- [x] 已排除节点原盘恢复（CLU-240、TST-293）：启动加载排除记录时停止设备面，保留
      控制通道等待后台排空确认；停止后跳过设备监听等待，日志不再误报节点就绪。
      新增非投票节点原盘重启恢复用例；尚不等价于独立进程 SIGKILL。
      原盘恢复针对性竞态回归通过（30.555s），双角色及生命周期两轮竞态回归通过
      （122.513s），设备 SDK 18/18、最新完整门禁和多进程集群验收全部通过。
      前一轮驱逐通知修复完整门禁亦已通过；分片重启就绪窗口仍独立待修。
- [~] 分片重启就绪与瞬时读拒绝（CLU-241、CLU-242、TST-294）：就绪增加当前服务身份
      已恢复为 voter 的检查，阻止 learner 晋升重放前提前就绪；一致性读屏障仅对明确
      瞬时未就绪在原期限内重试，其他错误不变。针对性测试和真实重复回归正在运行。
      瞬时读拒绝/截止时间/恢复身份及真实远端状态查询回归通过（10.395s）；双角色
      各三轮真实扩缩容、重启、退役测试通过（214.576s）。真实进程集群验收与设备 SDK
      18/18 通过，完整门禁仍在运行；就绪不承诺排除其后发生的网络或选主故障。
- [~] 异步放置管理入口（CLU-243、API-133、TST-295）：已挂载鉴权 PUT，202 只表示
      复制意图提交，GET 增加当前/目标身份；拒绝未知、重复、并发目标。内部目标接纳
      改用权威成员查询，禁止配置回退。双角色全流程改走真实 HTTP，针对性回归运行中。
      首轮测试暴露测试助手提前读取未装配节点，已改用存活节点的 leader 查询；新接口
      另以元数据就绪检查保护装配窗口。RF 非零的成员冻结、离线围栏尚未放开。
      真实 HTTP 双角色扩容/缩容/重入、权限与状态冲突回归通过（77.857s）；最新完整
      门禁和真实进程集群验收运行中。上一轮就绪恢复改动的完整门禁已全部通过。
      后续优先补非零 RF 的服务端真实扩缩容验收，再解除对应冻结闸，不能用 RF=all
      的成功链路代替有界数据副本的生产能力证明。
- [~] 有界 RF 的服务端扩缩容（CLU-244 至 CLU-246、TST-296、TST-297）：新增四台
      Server 的 RF=3 HTTP 扩缩容、离线消息、影子版本、重启及退役验收；身份布局
      版本 2 放开选择性 RF 成员变更，旧布局仍拒绝。join 可从复制布局取得 RF，
      不再受自身地址簿长度限制，相关配置回归通过；四节点完整链路单独 race 回归通过（30.763s），完整门禁仍待通过。
      测试还发现首次 bootstrap 等自己当选可能阻塞数据多数派启动，已改为元数据
      屏障通过后用已有转发继续初始化。尚未宣称性能扩展性或永久协调者故障接管完成。
- [~] 多 leader 迁移寻址与动态原盘恢复（CLU-247、CLU-248、TST-298）：控制请求
      使用复制布局地址，缺失本地缓存的真实 mTLS 回归通过；动态迁入节点保留其
      身份校验但不创建初始布局守卫。四节点完整回归通过，最新门禁待验证。
- [~] 迁移中持续写入（TST-299）：RF=3 扩容与缩容时轮换三个接入节点，覆盖全部
      四个影子分片，迁移后逐项核验已确认写入与版本；与 leader 交接修复一起通过真实 race 回归（43.425s），重复回归和门禁运行中。
- [~] 影子写发送前等待 leader（CLU-249、TST-300）：持续写入测试暴露路由切换
      窗口的立即拒绝，已加入原预算内的发送前寻址等待；不重试任何歧义写，边界测试及真实持续写入回归通过，完整门禁待验证。
- [~] 路由发布前领导权交接（CLU-250、TST-299）：持续写入发现目标路由排除了
      仍在任的旧 leader；已加入目标追平后的领导权转移和发布前目标 leader 检查，
      真实持续写入及副本生命周期回归通过；旧完整门禁 race 阶段另暴露一次 RF=3
      重启后的影子读超时，最新完整门禁及重复回归运行中，尚未全绿。
- [~] 持续写入稳定性复测：领导权发布前检查的真实 Raft 回归通过（5.375s），
      TST-299 单轮通过但两轮重复中一次返回 ErrNotLeader（moving-2-2 版本 20）；
      该错误可能来自已发送提案的超时映射，不能无条件重试。失败用例保留，尚未稳定，
      不能据单轮通过宣称迁移期间无写拒绝。最新真实进程集群验收通过，门禁仍在运行。
- [~] 明确丢弃提案安全重路由（CLU-251、TST-301）：日志定位到 leader transfer
      dropped proposal，按 Dragonboat 的 ErrShardNotReady 契约区分未提交与超时；
      修复本副本再次当选时的退避重路由。持续写入重复回归运行中。门禁另发现
      故障测试只等一端视图便断言两端一致，已改为原五秒预算内等待双方收敛。
      新增错误分类后 RF=3 持续写入与完整扩缩容原盘恢复连续两轮通过（51.126s），
      错误分类/真实 leader 故障视图收敛连续三轮通过（16.293s）；最新完整门禁运行中。
- [~] 退役状态查询（CLU-252、API-134、TST-302）：新增鉴权 GET 接口，从复制排除
      与线性一致成员表推导 pending/removed；权威不可读返回 503。真实故障/恢复
      生命周期与权限回归运行中。分片超时不改投的实际协议边界回归已通过（2.323s）。
      退役查询与双角色真实扩缩容/排空失败/原盘恢复回归通过（64.290s）；
      已补 reader 和单机不可用边界，独立回归运行中。旧门禁 race 已通过，整体
      覆盖率运行中；新增接口及超时分类最终版本还需重新执行完整门禁。
- [~] 独立退役控制器（CLU-253、TST-303）：节点排空/成员删除与分片迁移拆成
      两条后台循环，新增五节点 RF=3 受阻退役期间扩入替代节点的真实回归，运行中。
      上一轮完整门禁通过（/tmp/openiot-dropped-proposal-gate.log）；新增退役接口及
      控制器分离仍需最新完整门禁。reader/单机/取消边界回归通过（5.911s）。
      五节点 RF=3 退役受阻/替代节点扩入/持续写入/恢复自动退役真实 race 回归
      通过（44.363s）；最新完整门禁、真实进程集群与 Device SDK 验收运行中。
- [~] 迁移 RPC 协议标识（CLU-254、TST-304）：请求明确绑定迁移语义版本，缺失
      或不匹配时在读取/操作前拒绝。边界与真实控制回归运行中；这不是完整集群能力
      协商，混合版本滚动升级仍不支持，后续需补全接纳前检查及可恢复升级验收。
      当前协议控制回归通过（5.326s），五节点真实链路通过（46.377s）。最新门禁
      发现退役 leader 后查询按约定暂回 503，测试已在固定期限内重查，绝不把
      不可用当作完成；双角色重复回归运行中。完整门禁尚需最终通过。
      退役换届查询修正后双角色完整生命周期连续两轮通过（136.985s）；当前
      协议与退役控制器版本的完整门禁、真实进程集群验收重新执行中。
- [x] 离线围栏服务许可基础（CLU-255、TST-305）：本地许可从授权读取开始计时，
      拒绝迟到/乱序确认，撤销永久生效且重启无授权；确定性/race 与完整门禁通过。
      本项不代表已具备强制离线退役或在途操作围栏。
- [x] broker 服务许可检查（CLU-256、TST-306）：已有连接报文、直写/写出池、
      发布/路由/远端投递/遗嘱入口已接线；专项 race、sim 深扫、Device SDK 18/18
      与完整门禁通过。失效后旧连接下一报文或写出关闭，恢复许可允许新连接。
- [x] 服务端多数派续约接线（CLU-257、TST-307）：固定 30 秒许可与元数据屏障、
      复制布局及 service 就绪分项接通；过期、控制通道保留、恢复与永久撤销回归，
      五节点迁移/退役回归、真实进程集群、Device SDK 及完整门禁通过。
- [x] CLU-258 / TST-308：元数据日志影子服务入口及兼容面 503 映射已覆盖；
      拒绝写入不改变版本，恢复后更新连续。专项 race、长时 fuzz 与完整门禁通过。
- [x] CLU-259 / TST-309：兼容面数据路由统一检查许可；真实多数派丢失后许可
      自然到期，恢复多数派后重新授权。专项 race 与完整门禁通过。
- [x] CLU-260 / TST-310：集群启动清理移到后台，不阻挡许可续约和监听；八分片
      多数派恢复在原启动预算内通过。专项 race、三进程集群、Device SDK 18/18
      与完整门禁通过。以上门禁完成于 2026-12-09，整体覆盖率 87.3%；后续新增
      协议预检查与持续 MQTT 用例仍在单独验收。

- [x] CLU-261 / TST-311：全体新旧数据节点协议预检查已接迁移与路由阶段；定向 race、真实 mTLS、五节点 RF=3 与三进程回归通过，最新完整门禁通过；本项仅协议预检查，持久能力协商与降级保护仍未完成。

- [~] TST-312：五节点 RF=3 扩缩容新增覆盖全部会话分片的跨节点持续 QoS 1 收发；首次运行原盘重启后的影子读取曾超时；补诊断后单轮及连续三轮 race 回归通过（三轮 181.825s），最新完整门禁在覆盖率阶段复现扩容期间订阅端 Server unavailable 断连，已增加会话持久化事件诊断并按覆盖率插桩复跑。断连已定位为安全重路由等待旧放置/未发布目标路由，修复后三轮覆盖率插桩通过（178.909s）；首次重启读取超时仍未解释；最新完整门禁通过，仍保留该未解释问题。

- [x] CLU-262 / TST-313：补齐控制台订阅、入队与 WebSocket 积压消息写出许可检查；专项 race、既有控制台/Tap 回归、静态门禁、Device SDK 18/18 及 sim 深扫（176.223s）通过，最新完整门禁通过。

- [x] TST-314：三独立进程 SIGSTOP/SIGCONT 与多数派丢失恢复专项 race 通过（42.388s），验证暂停前许可不能沿用；静态检查通过，最新完整门禁通过，不替代在途操作围栏。

- [x] CLU-263 / TST-315：布局版本 3 的持久服务围栏候选与续约/重启/接纳/放置校验已接线，专项 race（10.259s）及旧布局/放置竞争/五节点 RF=3 综合 race（82.555s）通过；三进程验收通过，尚无公开围栏操作，也未改变离线迁移确认规则。最新完整门禁通过。

- [x] CLU-264 / TST-316：覆盖率回归复现会话 checkpoint 因非 leader 被拒；修正安全重路由固定旧快照、迁出后仍等本地 Raft，以及目标 leader 暂未进入路由时立即拒绝的问题。定向协议与静态回归通过；仅刷新等待快照的初版仍复现断连，补齐目标 leader 未进入路由和访问节点明确拒绝窗口后，完整三轮覆盖率插桩流量通过（178.909s），三进程集群与完整门禁全部通过（整体覆盖率 87.3%）。

- [x] CLU-265 / TST-317：能力报告与交集校验、整条布局 CAS 保存、阶段变更清除和每轮探测已接线；专项 race、真实 mTLS、原盘恢复（10.484s）、五节点 RF=3 持续 MQTT（80.353s）及三进程集群验收通过；前一轮完整门禁通过（87.3%），执行端、守卫及身份接管补充后的完整门禁通过（87.3%）。仅身份/路由能力，不替代服务围栏能力协商和旧协调者降级保护。

- [x] CLU-266 / TST-318：迁移 RPC 与本地 Raft 变更前接入持久能力授权，首次探测豁免；专项 race 与五节点持续 MQTT 回归通过（89.183s）；身份接管版本完整门禁通过（87.3%）。旧二进制执行端降级保护由后续 CLU-267 补齐原盘启动边界。

- [x] CLU-267 / TST-319：发现 HEAD 94ffeef 的旧服务不读取复制布局，仍可能按本地 v1 启动。已接全部参与者迁移前 v2 本地守卫及新版本恢复；专项与固定 94ffeef 真实旧读取器验收通过；五节点迁移与原盘重启回归通过（80.898s），后补执行端兜底及磁盘守卫断言的专项 race/五节点复验也通过（84.720s），身份接管版本完整门禁通过（87.3%）；固定 94ffeef 完整旧二进制原盘回滚拒绝与新版恢复验收通过（80.43s）。混合版本持续运行仍未验收，此项不提供回滚继续服务。

  TST-319 旧二进制验收补充：首次选新数据节点被旧配置校验提前拒绝；第二次仅调用 Prepare 未走分片启动；两次均不算通过。改用初始节点原配置与旧版 Run 完整启动路径后验收通过；新版原盘恢复的影子与持久 MQTT 也通过。脚本：`tests/cluster/binary-downgrade.sh`。

- [x] CLU-268 / API-135 / TST-320：迁移观测独立于权威布局持久化，并接入放置查询；磁盘恢复、阶段过滤、重复抑制、损坏记录拒绝专项 race 通过（1.431s）；真实分片故障报告/恢复清除与五节点持续 MQTT 综合 race 通过（120.430s），身份接管版本完整门禁通过（87.3%）。

- [x] CLU-269 / TST-321：服务许可/持久围栏通过独立服务层回调声明，基础迁移协议不再需要被外部推断为服务能力；专项 race 与真实重启协商通过（9.660s）。全控制面参与者协商由 CLU-270 接入，在途操作围栏仍缺，不开放离线跳过确认。

- [x] CLU-270 / TST-322：能力报告与守卫准备覆盖未排除控制面成员，执行端重查成员身份集合；控制面专用节点真实 mTLS 拒绝与旧证据拒绝/重启回归通过（5.043s / 10.910s）；首次五节点回归因未解析新成员身份失败；CLU-271 修复后五节点受阻退役/持续 MQTT/重启回归通过（121.419s），身份接管版本完整门禁通过（87.3%），不允许跳过失联节点确认。

- [x] CLU-271 / TST-323：全控制面协商五节点回归复现 `unresolved membership identity`，新增权威地址 mTLS 身份发现及完整握手后缓存；首次专项遇到 Raft NotReady，测试仅对明确 NotReady 重试后连续三轮通过（31.794s）；五节点与服务重启回归通过（121.419s），最新静态与身份接管版本完整门禁通过（87.3%）。

- [x] CLU-272 / TST-324：成员删除改按权威副本号/地址/成员版本，身份发现绑定真实副本号，避免接管 leader 缺接纳者映射；真实多数派接管与旧成员版本拒绝通过（13.994s）；补充地址复用及 TLS 综合 race 后通过（18.987s），服务器扩缩容/故障恢复 race 通过（129.388s），三进程集群验收通过；完整门禁通过（87.3%）。仍不跳过数据迁移或设备排空。

  最新完整门禁 `/tmp/openiot-observations-control-gate.log` 在旧代码的五节点用例复现未解析成员身份失败（其他测试通过）；该进程已结束。身份发现及接管删除修复后的完整门禁已全部通过（`/tmp/openiot-takeover-current-gate.log`，整体 87.3%）；旧失败不被当作通过。围栏等待与单向网络故障测试为随后补充，另启当前版本完整门禁。

- [x] TST-325：新增双向放置规划基准，十种规模各三轮通过（9.682s）；检查 RF、不相关副本身份、单节点最小迁移范围与目标完整性。原始输出在 `docs/baseline/throughput/placement-resize-smoke.txt`，记录见吞吐基线末节；与完整门禁并行运行，只作为基准可运行证据，不作为稳定性能基线。新增基准后的 fmt、vet、contract 通过；围栏等待/单向分区版本完整门禁通过（整体 87.1%）。

- [x] CLU-273 / TST-326：退役入口接入本进程围栏观察等待，重启重新等待完整生产 TTL，等待后仍要求实际排空。单调时钟与重启边界、真实入口及已有围栏/设备排空专项 race 通过（26.297s），静态检查与三进程集群验收通过；入口测试通过注入已接纳离线 non-voter 的围栏/排除记录，验证未满期限返回等待、等待后必须尝试实际排空且失败仍保留成员；不代表真实离线数据搬迁已完成。首版夹具误认为默认无会话分片而被布局校验拒绝，修正后通过。不开放离线强制退役，围栏等待/单向分区版本完整门禁通过（整体 87.1%）。

- [~] TST-327：新增不解密 TLS 的单向入口黑洞代理和三服务真实许可/旧连接/多数派存活/恢复用例，初版 race 通过（58.233s）；补充代理关闭竞争处理、隔离期间多数派影子写入及恢复节点版本核验后两轮 race 通过（100.743s）。静态检查通过；不修改生产网络代码，不替代在途操作围栏验证。

- [~] CLU-274 / TST-328：元数据影子提案附加宿主来源，应用事务检查持久围栏；暂停后迟到写入及真实 Raft 顺序专项初版 race 通过（4.904s）。补充 null 来源拒绝、损坏记录拒绝、测试取消清理及只解码围栏字段后专项 race 通过（9.471s），静态检查通过；既有影子 race 通过（15.430s），三进程集群回归通过，性能回归待执行。此项不覆盖历史无来源提案、分片影子、会话或在途网络写出；当前完整门禁未包含全部此项变更。

- [~] CLU-275 / TST-329：分片日志来源/围栏条目与批事务、快照及副本身份清理已接线；首轮发现元数据快照归属漏保留新键，修复后存储 race（2.200s）与真实分片/合批/原盘重启 race（12.739s）通过；尚未接入授权协调者安装或全参与者能力门槛，不能用于跳过离线确认，分片协议版本三进程集群验收通过；原始接入节点来源由 CLU-276 接入，专项已通过。

- [~] CLU-276 / TST-330：复制通道传递认证发送身份到影子处理器，私有上下文保留到元数据/分片日志；本地来源仍为自身。真实 mTLS race（5.183s）、分片围栏/原盘重启/载荷伪造来源 race（10.131s）通过，静态检查通过；加入来源接线后的三进程验收通过；完整门禁仍待覆盖最新变更。

- [~] CLU-277 / TST-331：元数据围栏/排除与首个分片围栏生效后无来源写入拒绝；围栏之前旧日志仍可重放，快照重复围栏键整份拒绝。批顺序、快照、真实原盘恢复与坏快照原子拒绝专项 race 通过（server 13.969s、store 1.865s），静态检查通过；完整门禁待覆盖最新改动。

- [~] CLU-278 / TST-332：新增影子日志围栏能力声明，后台基于持久授权、全成员能力证据、本地 leader 屏障和实际安装代数执行。首轮真实测试暴露新读屏障缺期限（deadline not set），已修复；后台两分片安装/原盘恢复/无日志抖动 race 通过（11.207s），静态检查通过；最新完整门禁（`/tmp/openiot-shadow-fence-current-gate.log`）运行中，后台安装版本三进程验收已通过（`/tmp/openiot-shadow-fence-reconcile-cluster.log`）。仍不跳过失联参与者，不开放强制离线退役。

- [~] CLU-279 / TST-333：检查会话围栏前发现 RestoreSessionShard 未验证输入键归属，可覆盖其他分片或系统键；已补键格式、归属、重复键和缺少判定拒绝。越界快照原子失败、既有快照与副本身份专项 race 通过（2.509s）；静态检查通过；全存储 race 通过（23.171s，`/tmp/openiot-session-snapshot-store.log`），三进程验收通过（`/tmp/openiot-session-snapshot-cluster.log`），会话日志围栏仍待实现。

- [~] CLU-280 / TST-334：会话来源字段、独立围栏操作码、原子批拒绝/过期计数及快照/身份清理已接线；首轮编译修正 Epoch 为标量，基础回归通过。混合 70 条拒绝位图与来源/快照专项 race 初版通过（1.298s）；补充真正过期记录和真实会话/队列/原盘恢复后 race 通过（store 1.253s、server 9.654s），全存储 race 通过（26.242s），静态检查通过；逐条无副作用断言 race 复验通过（store 1.336s、server 14.139s），三进程集群验收通过。自动安装另见 CLU-281，所有权 Claim 围栏仍未接入。

- [~] CLU-281 / TST-335：会话数据来源围栏接入共享后台协调器与独立能力声明。首轮测试暴露测试启动时指针读取竞态，已改为经设备监听锁等待启动发布；会话/影子自动安装及能力专项 race 复验通过（29.374s），静态检查通过。三进程验收通过，完整当前版本门禁待覆盖；不覆盖 Claim/socket。

- [~] CLU-282 / TST-336：接入 Claim 本地来源检查/分配与围栏应用互斥，以及远端整批 mTLS 来源绑定。首轮排序/真实日志重启专项 race 通过（store 2.486s、cluster 2.924s、server 9.649s）；真实 mTLS 合批伪造来源整批拒绝、围栏拒绝且归属/序号不变 race 通过（4.951s）；三进程验收通过；该轮完整门禁因编译入旧版自动安装去重测试而失败（索引 4→6），修复后完整门禁待重跑。普通业务 apply 使用共享锁，新增非阻塞 Claim 回归通过（1.583s）。自动安装复验发现重启后台 Expire 会干扰 applied-index 去重断言，已隔离后台生产者（同时关闭登记监听器）并连续两轮 race 通过（21.286s）。不声明全局所有权排空。

- [~] TST-337：首轮 RF=2 配置被生产校验拒绝，改为四节点 RF=3、三个 voter 加一个 non-voter 的正式支持拓扑。首轮已到达健康影子写入，但测试错误直调只供分片本地 apply 的 shadowRepl 导致等待；SIGQUIT 栈确认后改走真实 Access 路由适配器并增加写入期限，后续实际缺陷与验证见 CLU-283。

- [~] CLU-283 / TST-337：四节点验收发现被围栏节点仍可留任影子 leader，健康来源转发收到 503。已接入排除围栏节点的 leader 均衡，并在安装完成后请求转移。首轮等待新 leader 超时；补上“已安装且非元数据 leader”分支也必须让出 leader 的路径，改为明确围栏当前影子 leader 后专项通过一次（19.641s）。重复验收观测到数据副本已换为 c，而 Access 协调者仍缓存 b，已停止旧代码复验并补定向缓存失效；缓存专项 race 通过（1.596s），三进程集群验收通过。缓存修复后三轮拓扑 race 全部通过（27.75s、32.05s、22.05s，总计 83.606s），最终静态检查通过；最新完整门禁运行中。

- [~] CLU-284 / TST-338：接入只读 leader 屏障与本地持久来源代数校验，跨组查询前后绑定完整元数据意图；不开放跳过离线退役确认。首轮四节点真实 RPC race 通过（22.238s）、控制协议专项通过（3.622s）；补充未授权未来代数及非 leader 拒绝后的专项 race 通过（cluster 9.669s、server 52.092s），最终静态检查通过，三进程验收运行中；此前完整门禁仍在运行，不作为当前新增协议的完整证明。

- [~] CLU-285 / TST-339：发现 mesh 数据/保留同步/驱逐仍能由已围栏身份送达，接入内存来源拒绝集及有错误返回的接收器；待专项与门禁验证，不声明已排空 socket。

- [~] CLU-286 / TST-340：跨组确认扩展到全部权威接收参与者，安装来源拒绝集并等待已接纳 mesh 处理器退出；前后核对成员集合，待专项及门禁。

- [~] TST-341：完整门禁在 server 包累计 10 分钟被全局 timeout 中断，栈中当前多数派许可场景仅运行 29 秒。已设置 test/race/coverage 整包 20 分钟预算，各场景期限不变，待完整门禁验证。
- CLU-284 后续验收：三进程集群通过；此前完整门禁因上述整包预算失败。
- CLU-285/286 最新证据：mesh 处理器在途排序、真实 mTLS 拒绝、既有 mesh 行为和四节点全接收参与者确认专项 race 通过（cluster 5.151s、server 43.182s）。首轮空 payload 用例被发送端直接跳过，改为非空后 RPC 拒绝专项通过（3.264s）。此前静态检查通过，最终完整门禁待运行。

- [~] CLU-287 / TST-342：检查发现 Release/Evict 走独立所有权 RPC，已接同一来源接收门并覆盖整个处理器；真实有效 epoch 迟到释放/驱逐拒绝、健康归属保持及四节点确认专项 race 通过（cluster 6.536s、server 25.050s），静态检查通过，最新三进程验收运行中。完整门禁尚未覆盖本次接线。
- CLU-285/286 后续验收：mesh ingress 版本三进程集群验收全部通过，20 分钟整包预算下的完整门禁仍在运行。

- [~] CLU-288 / TST-343：专用存活参与者围栏准备与独立能力证据；新增离线来源 RF3 验收及证据隔离测试，等待当前版本完整门禁。

- [~] CLU-289 / TST-344：已接入围栏节点最终元数据退役；只接受数据布局已完全退役、许可期限已过且本轮完整围栏确认的节点，专项与最新门禁验证中。

- [~] CLU-290 / TST-345：已增加迁移期间专用围栏观察及新旧副本 leader 查询，专项和当前完整门禁待确认；尚未作为离线迁移授权。

- [~] CLU-291 / TST-346：已接入独立恢复授权及离线源的兼容/路由/副本退役省略路径；四节点完整故障链路两轮 race 通过（128.120s），证据拒绝测试通过；最新能力重探测/数据保留回归与完整门禁待完成。

- [~] CLU-291 / TST-347：新增恢复期间协调者切换、原协调者原盘返回及旧源原盘拒绝服务的组合故障验收；修复身份恢复缺口后 race 通过（77.047s），完整门禁待完成。

- [~] CLU-292 / TST-348：协调者重启组合测试暴露动态成员身份仅存内存的缺口，已增加持久化与冲突检查；身份单元及发现/接管 race 通过（10.602s），真实组合恢复 race 通过（77.047s）；完整门禁待完成，未覆盖从未学习绑定的新节点加入。

- [~] CLU-293 / TST-349：已接入复制身份预留及 ReadMembers 宿主解析；故障后才启动的新节点替换 race 通过（69.181s），身份边界及成员/布局回归通过（server 16.926s）；当前多进程验收与最新完整门禁待完成。

- [~] CLU-294 / API-136 / TST-350：已接入仅 admin 可写的永久围栏 API、代数/能力预检查及阶段查询；角色/冲突/排空前失联边界 race 通过（14.120s），HTTP 新节点替换通过（76.911s），API 协调者切换与最终状态通过（84.134s）；最新完整门禁待完成。在途迁移围栏的受限扩展见 CLU-295。

- [~] CLU-295 / TST-351：已允许在现有目标排除旧源时，迁出中声明围栏并沿原目标续跑；真实四节点故障 race 通过（70.286s），静态检查通过；最新完整门禁待完成。目标仍保留故障节点的重规划尚未完成。

- [~] TST-352：真实 Raft 未加入副本号墓碑、最新配置号的迟到 learner/voter 加入拒绝、数据分片追赶/原盘重启/leader 故障后墓碑保留，连续三轮 race 通过（27.692s）；格式、vet、契约检查通过。启动/换主时仅对只读成员观察作有期限重试。最新完整门禁待完成；生产故障目标重规划尚未接线。

- [~] CLU-296 / TST-353：迁移状态机已增加独立废弃目标集合，覆盖缺席身份的永久删除、逐轮交接/屏障授权与丢响应恢复；针对性 race 通过（11.866s），格式、vet、契约检查通过。生产布局重规划与公共入口接线尚未完成；三进程集群验收全部通过；当前版本完整门禁运行中。

- [~] CLU-297 / API-137 / TST-354：已应用版本 3 布局、交接前后重规划、废弃集合执行接线、能力/本地守卫及迟到启动保护，已完成临时版本校验并写入主源码，新版完整门禁待完成。布局专项 race 通过（2.674s），协议/既有放置回归 cluster 5.155s、server 30.477s；控制/生命周期专项 5.798s、交接前后真实 Raft 10.438s 通过。新增未加入场景后，两轮布局/路由/生命周期与三场景真实 Raft race 全部通过（34.134s），overlay vet 通过；公开替换入口与整机离线验收见 CLU-298。

- [~] CLU-298 / API-138 / TST-355：主源码已增加原子围栏替换入口、所有组代数检查与幂等替换回执。规划/API 边界及既有围栏 API race 通过（16.926s），五节点 RF3 离线未启动目标的公开 API 替换、数据验证与最终成员退役通过（78.239s）。响应/审计补充后的最终回归通过（97.627s）；健康参与者缺席拒绝、协调者换主/原盘恢复及旧目标重启不恢复服务的组合 race 通过（117.930s）。首次组合测试在普通 60s 上界结束时仍有复制进展；组合场景明确采用 120s 收敛上界后通过，不作为生产时延承诺。已应用主源码，完整新版门禁待完成。

- CLU-297 / TST-354 补充：并发 v2/v3 准备测试首先复现磁盘守卫回退至 v2；临时实现将读改写与关闭串行化，新增关闭后不落盘验证。修复后布局/路由/真实 Raft 生命周期两轮 race 通过（34.723s），已应用主源码，完整新版门禁仍待完成。

- 本轮验证：并发守卫修复后的五节点替换/协调者恢复 race 通过（90.807s）。应用前基线 gate 的 race 通过，但 cover 阶段 TestSourceFenceRecoveryCoordinatorRestart 在 leader 切换窗口的一次性只读围栏确认失败；测试改为有限重试只读确认（不重放放置写入），待回归。基线 gate 未通过，不能计作新版证据。

- 应用后的静态门禁（fmt/vet/contract）及三进程集群验收均通过；新版完整 gate 已启动，尚未计作通过。

- 换主只读确认修复后连续两轮 race 通过（160.736s），覆盖率插桩模式专项也通过（93.410s）。专项覆盖率仅用于复现原失败模式，不作为整体覆盖率门槛证据。
- [~] TST-356：v3 原盘降级验收已在临时测试覆盖版本接线，运行固定历史完整服务二进制；尚待结果及应用。主源码新版 gate 保持运行，未修改其测试输入。

- TST-356 首轮外部验收未通过：v3 场景在降级之前的节点排除遇到整记录 CAS 竞争；临时测试改为仅对 errPlacementBusy 重试幂等排除声明，正在重跑。相同运行中的既有 TestServerBoundedReplicaResize 另在缩容期间报告已确认消息 moving-mqtt-0/175 未送达（60.23s），发生于旧版启动之前，原因待定位，不归因为负载也不记为通过。完整日志 /tmp/openiot-v3-downgrade-stage/result.log。

- TST-356：修复临时测试的排除声明 CAS 竞争后，固定旧二进制 v3 原盘验收 race 通过（106.36s）：设备监听前拒绝、两守卫字节不变、新版原盘本地数据恢复及新写入均通过。测试覆盖版本已应用主源码。既有在线缩容投递超时仍独立待定位，不能由该成功覆盖。

- [~] CLU-299 / TST-357：新增真实双节点反例复现远端 leader 同 ID 恢复时，安全重路由仍等到截止并拒绝请求（7.50s）。临时实现允许已知未发送请求在轮询等待后重试相同身份，保持不确定错误立即退出；专项与在线 MQTT 回归记录见后续，现已应用主源码。与已观察 MQTT 超时的因果关系尚未证明。

- CLU-299 / TST-357 临时修复的同身份恢复/本地重选/明确拒绝与不确定写边界连续三轮 race 通过（55.773s）。未修复版本的三轮 MQTT 缩容诊断中一轮再次失败（整组286.113s）：两端许可正常、publisher 路由仍指向 subscriber、订阅连接在线，消息98超时；这不支持兴趣丢失假设，但尚未证明因果。带修复的两轮 MQTT 回归及失败调用栈诊断正在运行。

- TST-357 补充：远端同身份路径注入不确定应答，验证不会经新连接重放；两轮 race 通过（30.827s），临时实现 vet 通过。真实 MQTT 带修复回归仍待终态；未据此关闭原投递超时问题。

- 本轮完整 gate12782 的 race 全通过（server1174.784s），覆盖率阶段为合入已验证修复而主动结束（exit143），不记完整通过。安全重路由、v3降级装置、CAS冲突测试处理及投递诊断五文件已校验哈希后应用主源码，fmt/vet/contract通过。带修复并行测试两轮未再见投递超时，但一轮后续扩入 e 在90s窗口内未收敛（整组271.937s）；当前在没有其他集群测试同时执行时独立复跑两轮，尚待终态。

- [~] CLU-300 / TST-358：已实现顶层版本4策略、自动候选/排空纯规划与手动放置互斥，正在验证内存规划/CAS边界。尚无公开策略入口、独立能力门槛或后台自动控制循环，自动扩缩容未启用。

- 独立运行的两轮主源码 MQTT 扩缩容 race 已通过（225.000s），未与其他真实集群测试并行；该测试编译于自动策略基础改动之前，证明重路由/诊断版本的回归，不证明自动放置。此前消息超时与并行迁移不收敛的失败记录保留，未宣称所有根因已消除。
- CLU-300 / TST-358：最终规划/整记录 CAS/围栏替换回归 race 通过（1.703s），fmt/vet/contract通过。版本4会保留围栏与策略，固定RF不足、全量RF0自动模式、排空重新入选、非法成员和策略拒绝；公开 API、能力协商、成员稳定观察和后台排空/迁移仍待接线，完整门禁留待功能接线后统一运行。

- [~] CLU-301 / API-139 / TST-359：策略GET/PUT、排空POST、全健康参与者能力门槛、独立3秒稳定观察自动循环及稳定迁出后退役接线已实现。接口及真实RF3自动接纳/排空测试正在运行；首版接口装置使用不允许的RF1已被配置校验拒绝，现改真实RF3装置。尚待端到端结果、重启/换主/旧版拒绝及最终完整门禁，不标完成。

- CLU-301 / API-139 / TST-359：真实四节点RF3自动接纳/数据迁移/排空退役及策略API权限、模式冲突、RF不足、离线健康参与者拒绝的race验收通过（50.616s）。fmt/vet/contract通过。未调用手动放置PUT驱动迁移；新副本本地会话/影子历史数据及后续写入通过。重启/换主、旧版拒绝和最终完整门禁仍待验收。

- TST-359 补充：首次换主装置在新实例元数据装配前读取nil复制组，修正就绪检查后换主/原盘恢复race通过（54.329s）；自动模式下已接纳健康成员离线阻止提交、旧布局可写、成员恢复后自动续跑与数据保留通过（32.842s）。
- [~] TST-360：发现94ffeef没有复制布局读取器，仅顶层版本4不足以拒绝早期原盘降级；策略能力确认后已新增全部健康参与者本地守卫准备，先落盘再提交。政策启用但未迁移场景的固定旧完整二进制验收正在运行，尚待结果及最新回归。

- CLU-301 / TST-359 / TST-360：策略前守卫首轮因未持久化能力证据触发既有授权拒绝（503），未进入旧版启动。现改为全组协商成功→一次CAS保存证据→授权准备守卫→重算策略并CAS，不放松接收端授权；修复后策略API专项通过（7.794s，非race）。旧版原盘与最新自动迁移回归继续验证。此前换主/原盘恢复（54.329s）及离线成员阻止提交/恢复续跑（32.842s）race通过，但均早于此次守卫修复，不能代替最新验收。

- TST-360：授权顺序修复后，固定94ffeef完整旧二进制的策略启用但未迁移原盘拒绝、新版原盘恢复和后续写入race通过（30.948s）；最新fmt/vet/contract通过。自动迁移组合回归、三进程验收和完整门禁仍待完成，保持[~]。

- CLU-301 / API-139 / TST-359：全组证据CAS与守卫授权修复后的策略API、RF3自动接纳/排空、协调者换主/原盘恢复、离线成员阻止提交及恢复续跑组合race全部通过（140.264s）。策略API同时断言每组持久证据合法、全部参与者守卫已落盘；最新完整门禁与三进程验收仍待完成，不标[x]。

- [~] TST-361：新增真实自动扩容在途排空测试，断言排空不改写原目标，之后自动迁出、RF3不变、数据保留及最终成员退役。尚未运行；等待当前完整gate结束后顺序执行，避免重型集群测试资源争用。当前gate日志：/tmp/openiot-auto-policy-full-gate.log，session 41824。此前最新三进程验收已全部通过。

- [~] TST-362：复用已有真实MQTT/全分片影子持续流量装置，新增自动策略变体；自动扩缩及排空受阻时再扩入均不发手动放置PUT。源码已接，尚待当前gate结束后顺序执行race专项。

- TST-361 / TST-362：新增验收源码编译通过（go test ./internal/server -run ^$，1.420s，无用例执行）。实跑仍待当前gate结束。当前gate的server race阶段可能早于新增装置编译，之后必须补跑两项race，不能据本轮gate自动推定新增测试已完成race。

- 自动策略完整gate进展：全仓库race通过，server 1158.327s；严格覆盖率MQTT 98.0%、authz 97.9%、shadow 95.5%通过。当前进入整体覆盖率，cross/fuzz尚未完成。该race编译早于TST-361/362新增装置，不能替代这两项后续专项。日志/tmp/openiot-auto-policy-full-gate.log，session 41824仍运行。

- [~] CLU-302 / TST-363：新增不接运行链的元数据补位纯规划器，保留既有voter，仅按节点ID填真实空缺，排除围栏/排空/退役learner，围栏voter仍占名额。纯规划race正在验证；策略/意图、元数据目标屏障、晋升及恢复尚未实现，不开放自动补位。当前gate编译早于此新增代码，不能代表其门禁覆盖。

- CLU-302 / TST-363：纯规划专项race通过（2.554s，/tmp/openiot-voter-plan.log），没有启动Raft或网络；不等于元数据晋升已实现。

- 自动策略完整gate终态：race通过（server1158.327s），严格覆盖率通过；整体覆盖率执行失败（server1138.408s），唯一失败TestServerAutomaticBoundedReplicaResizeMQTT在启用策略时收到409：新接纳d的能力端点尚未就绪（ErrNotMember）。未进入cross/fuzz，不能标完整通过。已将自动变体改为先启用稳定三成员策略、再在流量区间接纳d，由后台等待其能力就绪；不放松生产协商。完整失败日志/tmp/openiot-auto-policy-cover-failure.log。新增两项race现顺序运行（session96474，/tmp/openiot-auto-followups-race.log）。

- TST-361/362最新race组合失败（102.799s）：在途排空未报告失败，自动MQTT用例55.81s失败于缩容区间，已确认moving-mqtt-0/169在订阅端5秒内未送达。堆栈显示远端投递等待ReplicatedSessionStore.propose/checkpoint；并非策略启动时序问题，不放宽超时、不宣称消息丢失原因已定位。已增加finishProposalBatch/runLeaderProposalLane等堆栈、提案队列与布局诊断，单独复现运行中（session90705，/tmp/openiot-auto-mqtt-diagnostic.log）；完整门禁暂停重跑，先定位此失败。

- [~] CLU-303 / TST-364：诊断复现仍失败（自动MQTT74.252s），捕获finishProposalBatch→proposePlaced→forwardShard→addrOf→元数据SyncGetShardMembership等待，数据转发寻址耦合元数据共识。已将节点/地址共同编入不可变分片路由快照，三条提案转发路径改为使用快照地址并保持mTLS及不可重放边界。真实mTLS反例先失败（1次元数据读取），修复后底层/routing/不确定写入race通过（3.896s）。实际MQTT复验正在运行，尚未确认超时解决；完整门禁待重跑。

- CLU-303 / TST-364 / TST-362：布局直接寻址修复后，真实持续MQTT自动扩缩/新节点原盘恢复/受阻退役再扩容race通过（148.957s，/tmp/openiot-auto-mqtt-address-fixed.log），保持5秒送达判据。静态fmt/vet/contract通过。已补动态及初始地址快照不可变断言，最终底层回归运行中；仍需手动/自动/在途排空重复场景、三进程与完整gate，不据单轮成功宣称所有迁移超时已消除。

- CLU-303 / TST-361 / TST-362组合复验失败（328.544s，/tmp/openiot-address-resize-regression.log）：仅自动MQTT场景在受阻退役期间接纳e后，第4代迁移90秒未收敛；本轮未报告消息送达失败，手动迁移及在途排空无失败。日志含e能力确认与目标追平超时，尚不能归因为资源争用或证明是退役锁耦合。保留90秒判据，新增超时现场的协调器/副本控制堆栈与节点就绪诊断，单独复现session90423运行中。完整gate不重跑，先处理此失败。

- 自动迁移诊断90423失败（93.621s）：本次尚未进入第4代迁移超时现场，先收到Server unavailable断开；事件报告两次session checkpoint ErrNoQuorum。不能据此前单次成功宣称数据面已稳定。已给事件日志增加AtUnixMs，并在收到非PUBLISH响应时同样抓取堆栈/布局/队列诊断，以区分d原盘重启与迁移窗口；下一轮单独复现session60753，/tmp/openiot-auto-migration-timeline.log，原判据不变。

- [~] CLU-304 / TST-365：自动MQTT完整堆栈复现95.441s失败，确认d开始关闭后约190ms远端会话检查点ErrNoQuorum并断开（/tmp/openiot-auto-fullstack.log）。新增优雅排空接收闸门与在途应答计数，服务关闭先在5秒预算内等应答，再关闭Raft；强制Drain保持原语义。旧实现真实TLS反例失败2.704s，新实现专项验证中。尚未证明整个关闭链无中断，消息/迁移判据保持原值，完整门禁待修复后重跑。

- CLU-304 / TST-365 / TST-362：排空真实TLS/强制断连/不确定写回归通过6.495s，含取消等待的专项通过3.297s。自动MQTT仍失败114.257s（/tmp/openiot-auto-graceful-drain.log），缩容阶段5秒送达超时；此次完整堆栈显示影子learner重放占用与会话分片共享的Dragonboat apply worker（默认16个，shadow2/session18及shadow3/session19同槽）。这是待反例验证的阻塞线索，不能称根因已修复。最后优化排空完成通知仅在排空时分配，避免每RPC分配通道；最终专项与静态检查在运行，完整gate尚未启动。

- CLU-304 / TST-365：最终排空/强制断连/不确定写专项race通过6.981s，关闭耗时专项race通过1.747s，fmt/vet/contract全部通过。自动MQTT114.257s失败仍未解决；当前无运行中的测试，不标完整门禁通过。

- [~] CLU-305 / TST-366：完整堆栈提示应用线程碰撞后，真实单NodeHost反例确认阻塞shadow2会阻塞session18（6.474s失败）。配置ApplyShards=80隔离当前支持的1..79分片，保持ExecShards和其他引擎参数；隔离及全编号无碰撞专项race通过6.224s（/tmp/openiot-apply-isolation-fixed.log）。实际自动MQTT扩缩容复验正在运行，原盘兼容和资源成本待补验，完整gate尚未重跑。

- CLU-305 / TST-366 / TST-362：应用隔离后真实持续MQTT自动扩缩容race通过148.927s（/tmp/openiot-auto-apply-isolation.log），覆盖新节点原盘重启、排空及受阻退役期间再扩入e，仍使用5秒送达/90秒收敛。此单轮同时未复现此前第4代超时，但不足以宣布稳定；原默认线程配置原盘升级与自动/手动/在途排空组合正在顺序复验。

- CLU-305 / TST-366：包含默认16线程配置创建的旧目录→新配置打开→继续提交且无重放的专项race通过12.757s（/tmp/openiot-apply-isolation-restart.log）；fmt/vet/contract通过（/tmp/openiot-apply-isolation-static.log）。自动/手动/在途排空组合仍在运行。

- CLU-305 / TST-361 / TST-362 / TST-366：自动MQTT、手动有界副本扩缩容、迁移途中排空组合race全部通过325.324s（/tmp/openiot-isolated-resize-regression.log），自动场景继单跑148.927s之后独立复验通过。已启动三进程cluster-test，随后完整gate；全量门禁尚未通过，不标[x]。

- CLU-304 / CLU-305：三进程make cluster-test全部通过（/tmp/openiot-isolated-cluster.log），包含杀leader后写入、跨节点持久会话、失去多数派拒写及日志落盘。当前启动完整make gate TEST_PACKAGE_TIMEOUT=30m（/tmp/openiot-isolated-full-gate.log）；整包预算用于容纳新增集群用例，单场景5秒/90秒未变。

- 当前完整gate进展：全量race全部通过，server1315.777s、cluster166.335s；严格覆盖率MQTT98.0%、authz97.9%、shadow95.5%达标。整体覆盖率仍在运行，cross/fuzz未完成（/tmp/openiot-isolated-full-gate.log，session64899）；不能标完整门禁通过。

- TST-327 恢复验收修订：隔离应用线程版本完整gate的race通过，但整体覆盖率在单向分区恢复后CONNECT失败；日志显示同一时刻开始会话leader均衡。原测试把shardsReady当成下一次Claim必成功，现以原15秒总期限内成功CONNACK为恢复完成，仅明确Server Unavailable允许新连接重试，超时/其他错误立即失败且不重放影子更新。旧测试相同插桩单跑三轮通过170.294s，表明完整门禁的故障为间歇窗口，不能声称定向复现。修订专项与新版完整门禁待通过。

- TST-327 修订后三轮相同插桩专项通过152.615s，fmt/vet/contract通过；新版完整门禁未运行。
- [~] CLU-306 / TST-367：取消/晋升两顺序及原盘恢复真实race通过12.12s；授权竞争通过，目标准备首轮暴露测试启动期一次性假设，修正为原期限内有界只读探测后组合race通过21.427s。已将五个底层实现/测试文件和准备RPC的两个小接线纳入主源码，未覆盖旧TLS文件。自动补位策略、保留身份CAS、守卫和运行链仍未接线；主源码复验、三进程与完整门禁待通过。

- CLU-306/TST-367：主源码原语race通过20.325s。新增握手黑洞反例确认100ms调用期限被组级3s拨号预算覆盖；dialOwnContext修复后元数据及不确定写不重放组合race通过25.716s。
- [~] CLU-307/TST-368：v5策略/意图/保留身份记录、版本校验、数据策略保留高版本与人工接纳身份冲突拒绝已接线，策略规划与整记录CAS双向竞争race通过5.623s。候选就绪筛选和取消状态纯逻辑纳入主源码。尚无管理入口、全参与者能力/本地降级守卫或后台执行循环，不可宣称自动补位已开放；三进程与完整门禁待最终接线后运行。

- CLU-306/307 后续接线：新增服务层可调用的ReadMetadataMembership/PrepareMetadataPromotion/PromoteMetadataMember/InvalidateMetadataPromotion，身份解析后复核同配置成员快照，包含Removed高水位；公开晋升入口再次执行目标准备。真实授权/准备组合race通过10.802s。候选独立一秒只读探测预算和下一候选继续选择race通过2.649s。运行循环、能力守卫与管理API仍待接线；完整门禁未通过。

- CLU-307/TST-368 意图接线：planMetadataPromotionIntent将真实候选凭据、原配置号、尝试及取消身份一次生成到整记录，metadataIntentMember只恢复相同配置的原候选。真实单节点Raft接纳non-voter取得凭据，内存CAS验证与人工接纳冲突、关闭进入取消、在途覆盖和伪造凭据拒绝，race通过6.610s。该验收未绕过生产能力守卫启用策略，后台执行链仍待实现。

- CLU-307/TST-368 恢复规划：observeMetadataPromotion只从权威配置凭据判定未决/晋升已提交/旧尝试失效；planMetadataCancellationCompletion把意图释放和显式最终动作组成一次记录变更，保留取消号并拒绝旧配置、缺失最终动作或改写取消结果。真实屏障前后读取及内存CAS围栏/迟到请求race通过5.300s，尚非运行期响应丢失/换主验收。

- [~] CLU-308/TST-369：本地守卫读取器支持v4，prepareLayoutVersion拒绝不支持版本；新增prepare-metadata-voters控制操作、接收端授权回调及全报告参与者准备方法。授权拒绝不写盘/旧请求不降版/新版原盘读取/关闭拒绝组合race通过2.556s。服务层回调、能力声明、全参与者真实mTLS及旧完整二进制降级验收尚未接线，完整门禁待通过。

- CLU-308/TST-369 服务授权接线：session/shadow的PrepareMetadataVotersAuthorize回调已检查元数据读屏障、全组持久能力证据、当前参与者、目标布局和授权前后整记录一致；围栏节点自身拒绝，存活者用FenceAgreements。纯证据拒绝及真实单节点控制请求能力不足不写v4组合race通过6.158s。尚未声明自动补位能力，也无启用管理入口；完整多节点成功准备、旧完整二进制及后台执行仍待完成。

- CLU-307/308 后续执行接线：共用confirmPolicyCapabilities按所需能力协商全部组，保存完整证据后选择普通或补位v4守卫；内部requestMetadataVoterPolicy在准备后重算策略并CAS，能力声明/路由仍未开放。能力不足无部分记录及既有策略回归race通过12.526s。advanceMetadataPromotion单步执行原配置晋升/取消，提交前核对完整原记录和意图；尚未持久化的取消授权拒绝且真实配置不变，race通过5.905s。后台循环、外部排空/围栏取消接线和成功自动执行仍未完成。

- [~] CLU-309/TST-370：reconcileMetadataVoters单轮流程已实现但尚未启动后台；manual/能力拒绝/底层意图回归race通过10.816s。prepareMetadataNodeCancellation固定原记录推进取消屏障并读回，requestPlacementDrain已将取消释放与排空最终记录合并CAS，既有策略/授权/最终CAS回归通过15.364s。尚未验证真实在途晋升与排空竞争，围栏/排除入口未接线，后台及管理能力未开放。

- CLU-309/TST-370 围栏/排除接线：commitMetadataNodeAction先确认候选旧配置失效，再把完成后的投票策略嵌回已经校验的原围栏/排除计划，仅提交最终CAS；缺少实际排除动作拒绝合并。requestNodeFenceReplacement和excludePlacementNode已使用该入口。原计划一致性、无动作拒绝、成员最后voter保护、围栏API回归race通过14.371s。真实在途晋升与这些外部入口竞争仍待验收，后台和管理能力尚未启动。

- CLU-309/TST-370/API-140 运行接线：后台每秒触发、单轮15秒，发布当前节点阶段/错误/时间；声明metadata-vacancy-fill-v5，GET/PUT策略API已挂载，默认manual。真实四节点从API启用fill、接纳d non-voter、自动晋升/意图清理和切回manual，连同缺失持久能力拒绝测试race通过24.517s。API角色/输入专项待完成。满额、换主/原盘恢复、响应丢失、在途外部动作竞争、旧完整二进制与最终完整门禁仍待验证，不宣称整体目标完成。
- API-140 输入/未知字段/过期代数、reader拒写、operator启用、GET及同代无变化专项race通过6.093s；运行接线fmt/vet/contract通过。仍待完整集群恢复与门禁。

- TST-370 验收条件校正：晋升后原盘重启的Raft日志已恢复voter；此前通用start要求设备Ready而失败，原因是数据策略仍manual，CLU-211要求未分配节点保持不就绪。测试改为10秒内恢复元数据、断言设备入口关闭，再启用数据自动放置并在既有90秒期限内验设备就绪；组合race正在验证，尚未记录通过。

- [~] CLU-310/TST-371：换主验收新增全部节点Ready检查，发现固定四节点HRW把a的两个shadow副本全部迁出后，其session仍承载但就绪检查永久拒绝。已增加受另一数据组正常就绪约束的远程路由检查，保留两组均未分配拒绝；真实回归、降级验收及完整门禁待通过。

- CLU-310/TST-371/TST-370：修复后晋升/原盘恢复、协调者换主、满额不抖动三项真实集群race组合通过93.122s；包含全部节点Ready、所有数据组迁移settled、空本地shadow组节点5秒远端写入成功。fmt/vet/contract通过。仍待旧完整二进制guard4验收、更多外部取消故障场景及完整门禁，不标[x]。

- 新guard4与原guard2的完整旧二进制原盘降级组合race通过49.881s（/tmp/openiot-voter-guard4-downgrade.log，45493 exit0）。旧版均在MQTT挂载前拒绝，守卫文件未变；新版策略、历史会话及后续写入恢复成功。开始顺序make cluster-test（/tmp/openiot-voter-cluster-test.log），完整gate尚待运行，外部动作在途竞争和响应丢失仍待覆盖。

- 88999 make cluster-test exit0，三真实进程成员变更、持久会话/离线队列、杀leader和失去多数派验收全部通过（/tmp/openiot-voter-cluster-test.log）。已顺序启动make gate TEST_PACKAGE_TIMEOUT=30m，日志/tmp/openiot-voter-full-gate.log；尚未取得终态，不得标记完整门禁通过。门禁期间不修改Go源、不并行重型集群测试。

- 最新完整gate在cluster race发现TestMetadataPromotionCancellationConfigBarrier/promotion-wins重启后首次成员只读请求ErrShardNotReady（当选后当前任期屏障尚未可用）；cluster包失败165.608s。已保留失败日志并停止剩余门禁（90345 exit143），不是门禁通过。测试改用既有retryReadBarrier，仅在原10秒期限内重试明确未就绪的只读，不重发配置写。真实外部取消三场景测试已由暂存稿加入主源码，专项待跑。

- TST-367重启读屏障修复三轮race通过36.037s；TST-370真实pending晋升与排空/围栏/排除三种生产入口竞争race通过31.742s，验证配置推进、最终意图释放、marker保留、旧授权拒绝与多个协调周期无再晋升。新增“角色已提交但意图未释放时停协调者”验收待跑，用于证明已提交未确认状态恢复；不将其等同于传输层丢响应。完整gate仍待重新跑。

- TST-370已提交未清理恢复窗口：观察真实voter晋升且意图仍在后停协调者，接管与原盘恢复后意图清理，Attempt和成员Configuration保持观察值；随后数据自动放置、所有节点Ready及远端shadow写入。最终增强断言race通过51.974s（首轮44.945s早于增强断言），fmt/vet/contract通过。该测试覆盖已提交未清理恢复，不声称真实传输层丢响应；取消期间多数派丢失等仍待补齐。完整gate尚未重跑。

- [~] TST-372：增加逐轮推进的真实四节点Server装置，保留实际复制、布局、能力协商、守卫和协调方法，不启动后台ticker以精确设置故障边界。取消意图落盘后停两个voter、无多数派记录不变、恢复一个原voter继续取消并保留marker，race通过17.354s。晋升/取消提交后调用边界结果不可用、换主及原盘恢复正在验证；完整gate待重跑。

- TST-372真实提交后调用边界结果不可用的promotion/cancellation两分支race通过23.071s：丢弃成功结果只返回DeadlineExceeded，意图保持原字节，协调者退出后由新leader读取真实配置完成；配置号、Attempt不重复增长，角色及marker正确，原协调者原盘恢复保持最终记录。fmt/vet/contract通过。正在复验共用装置的完整Run模式；最终完整gate待重跑。

- 共用装置完整Run回归（自动RF3接纳/排空、元数据晋升/原盘恢复/数据放置）race通过84.460s。已顺序启动新完整gate TEST_PACKAGE_TIMEOUT=30m（/tmp/openiot-voter-fault-full-gate.log），尚未取得终态；TST-372等保持[~]。

- 新完整gate进展：cluster全包race通过159.037s；server及后续覆盖率/交叉编译/fuzz仍未完成，不标整体通过。对齐审计确认零本地数据副本的合法参与者仍不能接入，具体状态/验收约束已记录docs/design/scale-out-access-admission.md，尚未实现。

- [~] CLU-311/TST-373：零副本接入开发暂存于`/tmp/openiot-access-v6-stage-434i49bk`，尚未应用主Go源码。已完成v6授权记录、同CAS规划、全组证据/guard5、手动/自动入口与多数派后资格缓存接线；纯函数及守卫race通过，真实运行尚未验证。HRW测试确定`access-4`在session16和shadow2（各1分片、RF3、初始a/b/c）均无副本，编译及纯计算race通过1.627s；真实MQTT持久会话/离线队列/影子验收已编写但未运行。主gate59526仍运行，为避免重型并发暂未启动新集群。换主、恢复、退役、故障、降级及最终门禁仍待完成，不标[x]。

- CLU-311/TST-373暂存进展：新增GET placement同快照dataAccess观测，区分历史身份与永久排除后的authorized=false，专项内存装置race通过2.485s。真实零副本两模式验收已增加原盘重启、影子读取及正常排空退役；仍未运行，不标[x]。

- 完整gate59526已exit2：cluster包通过，但server失败于TestSourceFenceRecoveryCoordinatorRestart（exclude时不是leader）、TestSourceFenceFreshReplacement（关闭15秒超时）及TestResizePartialShardFailureRecovers（部分迁移失败过早Ready）。最后一项确认CLU-310空组兜底未排除在途Target，已在主源码和v6暂存同步加上已完成布局限制，真实多进程回归正在运行；其他两项待定位。完整门禁未通过。

- CLU-311/TST-373：已按逐文件SHA256基线核验将27个Go文件改动应用主仓库，无冲突，暂存副本停止作为开发源。修复显式资格掩盖未交接本地Target后，手动/自动零副本全链与部分迁移真实进程组合race通过57.691s；包含MQTT持久会话/离线队列、影子读写、切manual、原盘恢复和正常退役。fmt/vet/contract通过。guard5旧二进制测试已接入降级脚本但尚未实跑；剩余围栏、换主/故障组合及完整门禁仍待验证，保持[~]。

- 新成员装配等待与当前leader只读复核后，两项旧门禁失败TestSourceFenceRecoveryCoordinatorRestart/TestSourceFenceFreshReplacement真实race组合通过167.387s。退出超时此次未复现；测试保留15秒限制并增加节点身份/阻塞栈诊断。主仓库guard5/全组证据/状态API/未交接Target边界专项race通过cluster2.699s、server3.002s。旧完整二进制guard2/4/5组合验收已启动，尚未终态。

- guard2与guard4旧二进制拒绝/新版恢复分别通过7.85s、17.18s；guard5在配置兼容初始成员原盘上按布局守卫拒绝（非配置拒绝），随后新版恢复初始成员及零副本接入、会话/影子/退役通过，测试17.47s、包20.303s。已启动现有六项扩缩容/补位/持续MQTT兼容回归；完整gate仍待重跑。

- 三项兼容失败修复后真实race通过239.908s：metadata晋升节点原盘恢复只读快照、手动RF3有界迁移、持续MQTT自动扩缩容。新成员组装配等待及guard5精确断言已验证；业务5秒、迁移90秒不变。已顺序启动零副本换主/多数派恢复/永久围栏与API协议五项组合，尚未终态。

- CLU-311/TST-373五项真实race组合通过121.537s：零副本协调者换主、多数派失效/恢复、永久围栏原盘防复活，以及首次授权/幂等/不可达参与者拒绝和在途冲突API。少数派使用原30秒许可TTL，恢复后SessionPresent与影子内容保持，资格/布局无重复推进；未降低业务/迁移期限。新make cluster-test已顺序启动，完整gate及真实SDK仍待执行。

- CLU-311/TST-373主仓库集群端到端验收全部通过（/tmp/openiot-access-cluster-test.log）；真实设备SDK默认验收exit0，报告18/18，其中可选WITH_KEEPALIVE保活超时用例未启用，不能作为该项通过证据。已顺序启动当前源码完整make gate TEST_PACKAGE_TIMEOUT=30m（/tmp/openiot-access-full-gate.log），尚未取得终态，相关条目保持[~]。

- 当前完整gate（/tmp/openiot-access-full-gate.log）已exit2，server race1457.308s失败；八项测试涉及新成员能力协商前装配、换主后权威读屏障、v6首次相同目标202及离线fixture前提。cluster race158.339s通过，但覆盖率/交叉编译/fuzz尚未执行，不能标完整通过。已修订上述测试前提并启动八项失败专项race复验（/tmp/openiot-access-gate-failures-regression.log），尚未终态；未放宽业务5秒/迁移90秒，未重放结果不确定写。九节点草稿仍在临时目录，未运行。

- 八项失败复验221.927s仍有三项失败，其余五项本轮未报失败。两项围栏目标测试仍采用“目标停机后协商”的旧装置，已调整为在线真实准备全部能力/守卫→停止无副本目标→提交一次准备好的CAS，验证准确故障窗口。进程SIGKILL恢复在持久MQTT重连收到ServerUnavailable，尚未确定根因，新增失败时子进程日志以定位；未改为盲重试连接。剩余三项专项已启动，尚无终态。

- 两个围栏替换用例在修正故障窗口后通过；剩余SIGKILL恢复已用临时overlay定位为b→a所有权请求复用旧池连接收到EOF，并非已证实的Raft多数派故障。生产保持结果不确定写不重试；TST-285改为真实客户端在明确ServerUnavailable CONNACK后退避至少1秒，原5秒总恢复期限内重新CONNECT，仍核验SessionPresent、离线补发和后续新消息，业务发布不重放。无overlay的SIGKILL/局部分片故障组合复验已启动，尚未终态。

- SIGKILL恢复/局部迁移故障组合race通过32.479s（无诊断overlay）。[~] TST-374：九节点自动扩缩容历史验收草稿已应用主树，仅新增独立测试文件，未改原四节点装置；纯账本反例已验证，九节点真实流程即将首次运行，完整gate仍待重跑。

- [~] TST-374：九节点首次修正为通配订阅后，三节点历史通过，3→6会话路由交接仍超90秒；shadow已收敛，九节点尚未通过。
- [~] TST-375：交接全量确认改为每批4 worker有界并发，保留新鲜确认及原期限；专项及九节点验证中，完整gate未通过。

- TST-375首轮有界并发后九节点仍失败（114.515s）：会话分片已出现complete，但routing每轮context deadline exceeded。进一步改元数据leader轮转副本推进/全组交接，保留单轮5秒，待实跑。

- TST-375诊断轮121.459s失败，出现114次普通leader均衡且长期停在“目标副本尚未接管leader”。就绪驱动的普通均衡现改为该组存在Target时暂停，交给迁移控制器完成领导权交接；独立围栏撤离路径保持。待复验。

- TST-375暂停旧路由均衡后，诊断已无普通均衡争抢，剩余超时明确为“旧副本退役”（116.249s失败）。独立旧副本退役改同样4 worker有界执行，每个接收端仍新鲜确认全部目标、保留本地生命周期锁及永久退役记录；部分成功不提前提交布局。待复验。

- TST-374：13188九节点race182.274s失败；3→6首次66.175s收敛（session迁移14/16、shadow4/4，累计32条已确认消息），6→9仍在90秒到期时session未清理Target。将每轮独立兼容性确认与各节点守卫准备也纳入4 worker，保留每轮重新协商及持久守卫，待复验。

- TST-374：51204九节点174.804s失败；3→6为57.567s，6→9大量时间仍花在逐片提升/交接，最后才进入收敛。AdvanceReplicas改为4 worker推进独立Raft分片，保留每分片每轮至多一次变更、真实leader检查、全量新鲜handoff和共享5秒截止时间，待验证。

- TST-375：独立分片并发后33584失败167.070s，3→6为48.983s；6→9进入收敛/退役但共享5秒仍耗尽。网络能力报告改为有界读取后串行校验（ValidateFor不启worker、不跨轮缓存），接收端退役对各目标的fresh settled也有界并发，待复验。

- TST-375：54909九节点172.361s失败，3→6为56.701s，6→9在最后阶段超90秒。发现新节点和无本地leader的跟随者也每轮全组协商；现仅元数据leader或实际运行分片leader发起主动轮次（仍全量响应），避免空控制流量随节点数平方增长，待复验。

- [~] TST-374/TST-375：82716完整九节点race首次通过，207.74s用例/209.455s包。3→6 38.823s、6→9 49.604s、逐个排空9→6合计88.309s；16持久会话64条已确认历史与四影子分片累计字段、新副本本地队列及实际RF/角色/退出身份核验通过。未放宽原90秒迁移/5秒业务限制。此为同进程多Server一次运行证据，不是跨主机吞吐结论；完整gate仍待通过，故保持[~]。

- TST-375完整门禁13244失败：cluster race通过164.737s；server有5项围栏恢复/目标替换不收敛，随后整包30m超时，coverage/cross/fuzz未执行。冻结源码哈希核对无变化。普通迁移的无leader空轮次优化现排除永久围栏恢复，恢复所有存活节点主动观察授权及独立TTL等待；原90秒迁移/5秒业务期限不变，待专项复验。

- [~] TST-341：随着真实围栏/九节点验收增加，13244在30分钟仍运行后台扩缩容用例；整包默认预算改为60分钟，保留各场景原期限及全部用例。此调整不解决也不掩盖本轮5项功能失败，修复后须重新通过完整gate。

- OBS-178/TST-376：上一轮完整门禁的 server 包在覆盖率档失败于 TestAutomaticMetadataVoterRecoversCommittedPendingIntent（PUT placement-policy 得 503）。单独重跑通过 47.353s，加负载（覆盖率插桩 + `internal/cluster` race 并行）后首轮复现 38.80s；新增的失败日志直接给出原因「cluster: 节点 c 能力协商失败: timeout」——协商应答方的权威布局读屏障超时，不是布局逻辑缺陷。按既有标准把零副本接入那处的只读前置等待抽成 `waitPlacementCapabilitiesReady` 并补到两处原盘重启之后的策略写入；未重放结果不确定的写，未放宽 90 秒/5 秒期限。同装置 `-count=3` 连续通过 327.931s，`internal/cluster` race 单独通过 164.796s。完整门禁重跑中，终态未定，不标 [x]。

- SHDW-076/OBS-179/TST-377：第二轮完整门禁在覆盖率档暴露一个真缺陷（非瞬态）。TestServerBackgroundResizeConverges/metadata_non_voting=false 在节点以新身份原盘重启、`节点已就绪`之后 60ms 内写影子得到「请求未发送」；同一刻日志有「影子分片 leader 开始均衡 转移数=1」。原因是影子写在服务层自己解析 leader，对 `cluster.ErrRequestUnsent` 直接把失败交给调用方，而会话那条路一直在 `proposeAfterLeaderChange` 里重新寻址——于是每次分片 leader 均衡窗口里的第一条影子写必定失败一次，真实设备同样会撞上。已改为只对该错误清 leader 缓存后重新寻址重发（预算仍是调用方那一份、退避 10ms），超时与 ErrNoQuorum 一次都不重发，预算耗尽仍返回「未发送」而不是 ctx 超时；新增 `shadow_write_reroutes_total` 与失败数分栏，并改掉已过期的 help 文案。单元三条 TestRetryUnsentShadowWrite 通过，`Metric|Shadow` 全组 37.736s；真实用例带覆盖率插桩 `-count=3` 在 `internal/cluster` race 负载下通过 369.185s（此前同装置首轮即失败）。CLAUDE.md 第 19 条补上这个唯一例外。完整门禁第三轮已启动，终态未定，不标 [x]。

- TST-327：第三轮完整门禁在 race 档失败于 TestServicePermissionAsymmetricIngressPartition（`Connection rate exceeded`）。网络恢复后的 CONNECT 重试每 25ms 建一次新连接，而同一 clientId 的连接速率是 1/秒（QTA-028），用例自己的重连风暴把 CONNACK 变成 ConnectionRateExceeded 并被判成「非暂时原因拒绝」，真正的恢复路径没被验到。按 resize_process_test.go 已有的标准改为明确 ServerUnavailable 后退避 1100ms，并在剩余预算不足再退避一次时直接失败；15 秒总恢复期限与「成功 CONNACK + 读到隔离期间已确认影子」不变，TST-327 的需求文本已补上这条。`-race -count=3` 在 cluster race 负载下通过 160.168s，cluster race 168.315s。完整门禁第四轮待跑。

- TST-313/TST-347：第六轮完整门禁 fmt/vet/contract/race 全过（第五轮 race 整包已通过，server 1932.662s），覆盖率档失败于 TestSourceFenceFreshReplacement：`requestPlacement` 返回「已有分片迁移在途或布局已被其他请求修改」。后台迁移观测写入与放置请求共用同一条布局记录，覆盖率插桩把这个 CAS 竞争从偶发变成常见。按 automaticplacement_test.go 的标准抽出 `requestPlacementSettled`（只重试明确的在途/整记录 CAS 冲突，每次尝试仍用原 10 秒预算，外层 30 秒前置窗口，重试撞 ErrPlacementUnchanged 算目标已就位），补到四个同类调用点。五项围栏用例 `-count=2` 带覆盖率插桩在 cluster race 负载下通过 980.602s；cluster race 168.111s、broker race 16.801s。完整门禁第七轮待跑。

- TST-327/TST-285：第八轮（独立会话跑的那次）走完 race 后失败于 servicepartition_test.go 的 `期望 CONNACK，读取失败: i/o timeout`。每次集群 CONNECT 都必经一轮所有权 Claim 的写语义 RPC，由分片 applyTimeout（默认10秒）兜底，所以刚从单向黑洞恢复的节点上这一步可能慢于测试客户端固定的 5 秒读超时——用单次读超时判失败等于把产品允许的慢路径记成缺陷。随后 `-count=4` 加压又在同一族挖出 TestServicePermissionQuorumLossAndRecovery 的两处单次尝试（三节点刚就绪的首次 CONNECT、恢复一个 voter 后的 CONNECT）同样拿到 Server unavailable。按 CLAUDE.md 第 5 条收口为共用装置 `connectDeviceWithin`（慢 CONNACK 按剩余预算等、明确 ServerUnavailable 退避 1.1 秒换新连接、其他拒绝与非超时读错误立即失败、预算不延长不重放业务写），三个调用点统一改用；TST-327 的需求文本已写明 CONNACK 允许慢于单次读超时而判据是 15 秒总期限。TestServicePermission 全组 `-race -count=4` 在 cluster/broker race 负载下通过 389.405s。完整门禁下一轮待跑。

- 完整门禁通过（gate9）：fmt/vet/contractcheck 通过，race 整包通过，严格档 mqtt 98.0%/authz 97.9%/shadow 95.5%，整体覆盖率 **87.2%**（门槛 85%），cross 三平台通过，fuzz-short 通过，退出码 0。这一轮门禁共清掉五处：三处是用例自身的前提或判据不对（全组能力前置等待、放置目标 CAS 冲突重试、恢复期 CONNACK 判据与重连退避），一处是负载相关瞬态，**一处是产品缺陷**（SHDW-076 影子写不对「可证明未发送」重新寻址）。因为影子写是生产路径改动，按第 12 条仍须重跑 make cluster-test 才能改状态标记。

- 三进程集群验收通过（31 项全过，含杀 leader、成员变更、跨节点持久会话与离线队列、多数派丢失、retained 跨杀 leader 保留、新成员只进元数据组时不挂 MQTT 端口）。影子写改动的真实多进程证据由此成立。

- [x] OBS-178/TST-376：放置策略提交失败记真实原因（动作/对象/原始错误，不入审计、不改响应语义），策略写入前的全组能力只读前置等待抽成共用装置并补到两处原盘重启之后；单测与真实用例（加压 `-count=3` 327.931s）通过，完整门禁通过。

- [x] SHDW-076/OBS-179/TST-377：影子写只对 `cluster.ErrRequestUnsent` 清 leader 缓存后重新寻址重发，超时与 ErrNoQuorum 一次不重发，预算耗尽仍返回「未发送」；新增 `shadow_write_reroutes_total` 与失败数分栏。TestRetryUnsentShadowWrite 三条、真实 resize 用例加压 `-count=3`（369.185s）、完整门禁与三进程集群验收均通过。

- [x] TST-327/TST-285：恢复期连接判据收口为共用装置 `connectDeviceWithin`（CONNACK 按剩余预算读、明确 ServerUnavailable 退避 1.1 秒换新连接、其他拒绝与非超时读错误立即失败），三个调用点统一；TestServicePermission 全组加压 `-race -count=4` 通过 389.405s，完整门禁通过。

- [x] TST-341：整包 60 分钟预算下完整门禁已通过（gate9），各场景期限未放宽、全部用例保留。

- [x] TST-374/TST-375：九节点 3→6→9→6 验收与有界并发交接的最后一项缺口（完整门禁）已补齐：gate9 全绿、整体覆盖率 87.2%，三进程集群验收 31 项全过。原有范围限制不变——这是同进程多 Server 的一次运行证据，不构成跨主机吞吐结论。

- [x] CLU-312 至 CLU-317 / MQTT-166 / TST-378 至 TST-382 / TST-385：节点退役移交离线订阅、收完在途转发、DISCONNECT 与遗嘱在撤销许可之前发出。评审时实测的两处缺陷：最后连在被缩节点上的离线设备此后收不到新消息；排空与优雅关闭时 MQTT 5 设备只看到连接被掐断。实现中另外查出并修掉三处：归属移交后立即停机会丢掉对端队列里已 PUBACK 的积压；空兴趣快照经 gob 变成「没带」，对端永久保留旧兴趣；重装相同的来源拒绝集会等待在途处理器，慢帧连带挡住通告与许可续约。四节点真实用例（退役期间持续发布约 150 轮逐条核对）、`make sim`、真实 Device SDK 18/18、三进程集群验收 31 项均通过。第一轮完整门禁 race 全过，覆盖率档失败于 TestDataAccessZeroReplicaQuorumRecovery（退役 90 秒未完成）：不是用例时限问题，而是 `TLSGroup.Close` 会漏掉还在握手的入站连接，已关闭的旧实例一直应答 `ErrDraining`，重启后的节点收不到那个对端的通告，CLU-316 的等待不结束；已按 CLU-317 / TST-382 修复，先红后绿。其后并行门禁又撞出一处：优雅关闭时连接自己已经在关、正停在会话落盘里，随后的驱逐只关套接字，`0x8B` 发不出去；已按 MQTT-166 / TST-385 修复，先红后绿，`make sim`、真实 Device SDK 18/18 与三进程集群验收在修复后重跑通过。门禁各项在同一份代码上全部通过（分项执行）：race 与覆盖率两档 server 包均为 321/321，整体覆盖率 87.3%。
- [ ] 节点**重启**后离线会话的订阅不会重新装进路由表 — 路由只在 CONNECT 恢复与 SUBSCRIBE 时安装，所以重启过的节点要等设备重连才恢复离线入队，与 MQTT-128 条目里「那个节点恢复之后恢复正常」不符（仅当进程没有重启时成立）。由读代码得出，未写用例验证；CLU-312 的接管机制可以复用。
- [x] CLU-318 / TST-383 / TST-384 / TST-386：门禁的 server 包改为多进程并行（`-race` 一档约 34 分钟降到约 16 分钟），九节点用例独占。其间 TST-374 的用例暴露迁移控制的活锁：一轮的全部确认共用 5 秒，九节点下正常就要 4 至 5 秒，超出后整轮作废、从头再来，独占运行也会失败（卡在 9→8 的最后一步空转约 65 秒）。已改为 5 秒约束单次操作、整轮 30 秒。并行初版每轮随机红一到三条，主因是 macOS 的 fsync 刷整块盘、各进程互相排队：多节点用例限为一半并发位，用例数据改放内存盘（TST-386）；另修掉用例自身的几处竞争（换届空档里只看一眼 leader、把「忙」当失败、重复停止同一节点），期限均未放宽。门禁结果同上一条。
- [x] TST-387 / TST-388 / TST-374 / TST-362：门禁提速。server 包的竞态与覆盖率合成一遍（原来两遍合计约 30 分钟，现 777 秒，4 路并行），移除 8 条被更严用例包含或没有断言的用例，九节点用例只排空一台；自动扩入在退役受阻时仍推进的判据并入 `TestServerBoundedReplicaResize`。门禁各项在同一份代码上通过（分项执行）：server 313/313，整体覆盖率 87.3%，三进程集群验收全过。旧版本降级验收里一条过时断言（守卫版本 3，实为 5）一并改正，该脚本五条均通过（分两次执行）。
- [x] TST-391：并行门禁不再留空位，`make test` 走同一条并行路径。原先固定两路跑单节点用例，约 100 秒跑完后一直空着；现由多节点用例接手，长的先跑。server 一段由 777 秒降到 594 秒与 579 秒（两轮完整运行均 313/313）；`make test` 全程 527 秒，其中 server 362 秒、313/313。另有一轮因合盖休眠一个多小时作废（两条跨越休眠的用例超时）。未重跑完整 `make gate`：产品代码与用例没有改动，只改了编排。真实磁盘（Linux CI）仍按原有限制，不在此次提速之内。
- [x] CLU-321 / TST-392：会话与影子分片的选举、心跳刻度按实际 RTT 折算。此前写死为 10 与 1，`rtt` 取 5 毫秒时真实分片 68 与 79 毫秒即当选。用例先红后绿；`internal/cluster` 整包 race（166 秒）、三进程集群验收（含杀 leader）与 server 313/313 均通过。
- [x] TST-393 / TST-394：`internal/cluster` 并行且竞态与覆盖率合成一遍（原两遍各约 166 秒，现 53 秒，205/205）；测试进程的服务许可期限取 6 秒（server 314/314，508 秒），生产仍为 30 秒并保留一条真实运行；新增 `make test-quick`（实测 83 秒，跳过 56 条多节点用例）。门禁各步均通过，整体覆盖率 87.3%：首次执行在 cluster 一步停下，6 条用例本身通过，是并行进程同时写同一个覆盖率元数据文件撞名，改为各写各的目录后从该步续跑，续跑部分 649 秒。其余包的竞态结果多数来自缓存，冷跑会再长一些。
- [ ] CLU-132 的 A/B 重测（`tests/bench/connect-stage-ab.sh`，5 与 20 毫秒两档）：原数据量在 CLU-321 修复之前，归因不成立。
- [x] CLU-319 / CLU-320 / TST-389 / TST-390：重跑门禁时查出的两处偶发失败，均为产品缺陷而非负载。一是线性一致读只问一次，应答在对端重启或分片换主时丢失就空等满 5 秒，恢复越过 60 秒期限、影子读取超时；二是协调者移除自己时，后台先完成会让管理接口把已成功的移除报成「不是 leader」。修复后两条相关用例各在并行负载下再跑 4 次全过，期限均未放宽。
- [x] API-141：成员变更遇到数据迁移在途时由 400 改为 409，与放置、排空、围栏接口一致；状态码映射用例先红后绿。
- [x] TST-395：第二批重复用例合并，移除 8 条、缩短 2 条，独有断言先并入保留的用例。
- [x] CLU-322 / TST-396：失去多数派时节点关闭不再等成员读逐次超时，零副本节点由 15 秒以上降到 1.6 秒。用例先红后绿；只给就绪探测接上关闭信号时仍要 15 秒，卡点换成兴趣通告循环，所以改为在成员读的唯一入口统一叫停。三进程集群验收（含杀 leader）与完整门禁通过：cluster 206/206，server 310/310，整体覆盖率 87.3%，全程 10 分 3 秒。
- [ ] 关闭时的会话检查点没有总期限：`stopDeviceServing` 等每个在线持久会话写完断开检查点，失去多数派时一次写入等 10 秒（`applyTO`），先判定未发送再等换主还会叠加一轮，且不受 `ShutdownTimeout` 约束。完整门禁里 `TestNodeDrainHandsOffOfflineSubscriptions` 的收尾因此超过 15 秒一次；用例已改为趁多数派还在先断开设备，产品行为未改。缩短等待会让断开前最后的会话状态更容易丢，须先定取舍。
- [x] CLU-323 至 CLU-326 / TST-397 至 TST-401：继续缩短门禁，用例与期限均不减。迁移控制循环由固定 1 秒改为按进展推进，`TestServerBackgroundResizeConverges` 由 113 秒降到 34 秒；控制请求复用连接、布局记录不重复解析，九节点用例单独运行由 141 秒降到 60 秒，不再独占。提速后的并行运行查出一处原有缺陷：没有多数派时过期清理逐分片等满 10 秒，节点关闭超过 15 秒；已改为关闭时放弃等待，相关用例再跑 3 次全过。完整 `make gate` 通过，全程 418 秒（原 603 秒）：cluster 207/207，server 313/313（251 秒，原 463 秒），整体覆盖率 87.3%；三进程集群验收（含杀 leader）通过。以上为本机数据；4 核 CI 仍为串行，server 一段由 1625 秒降到 1135 秒，九节点用例在那里也由超时变为通过。
- [x] CLU-327 / TST-402 / TST-403：设备换节点重连时在途消息丢失。由 CI 上 `TestNodeDrainHandsOffOfflineSubscriptions` 缺一条消息引出，本机以固定时序在真实集群里三次全部复现（CI 那次的日志不足以证明是同一条路径）。修复后两种情形均收到，关掉修复新用例全红。真实 Device SDK 18/18、三进程集群验收与完整门禁通过。`make sim` 第一次红一条、重跑 200 个种子全过，红的见下一条。
- [x] TST-413：模拟的合法拒绝清单缺一种。旧连接的断开落盘恰好夹在新连接读会话与登记之间时，CONNECT 按设计回 `Server unavailable` 让设备重试，模拟不认，`make sim` 因此偶发失败。现在只在存储层确实报了检查点已变、旧连接已关、退避重连三次内上线时才放过，真的写不进去仍报错。两路深扫各 205 个种子全过，且各真实撞上一次；完整门禁通过（395 秒）。
- [x] `internal/server` 的 `freeAddr` 不再重复发同一个端口（`internal/cluster` 早有此处理）。CI 上 `TestPlacementPolicyAPIAndPermissions` 因两个节点拿到同一地址失败过一次。
- [x] CLU-328 / CLU-329 / TST-404 / TST-405：分片换主期间设备建连等待新 leader（上限 3 秒），非副本节点拨不通首选副本时继续问其余副本；登记之后再核对一次证书。由 CI 上 `TestDataAccessZeroReplicaCoordinatorFailover` 的一次 `Server unavailable` 引出：那次没有留下拒绝原因，本机 67 次未复现，**不能证明是同一条路径**；同类拒绝在真实分片上以固定条件复现，用例先红后绿。该用例失败时现在会打出服务端记下的原因。完整门禁（486 秒，cluster 208/208，server 313/313，整体覆盖率 87.4%）、`make sim`、Device SDK 18/18 与三进程集群验收通过。
- [x] MQTT-167 / TST-406：CONNACK 发出之前被踢出的连接不再先发 DISCONNECT。由 TST-405 在 CI 上首跑即红引出（本机 20 次未现），固定时序后先红后绿；为原有缺陷。首版修复漏了「CONNACK 已写出、尚未标记」的空档，会丢断开原因码，CI 上由 `TestMTLSRevocationDisconnects` 抓到，已补并另加固定时序用例。
- [x] `TestSessionFenceReconcileInstallsAndRestartsWithoutLogChurn` 的前提随 CLU-326 更新：停机不再等过期清理的结果，已发起的那一条可能落进测量区间，本机门禁因此红过一次。固定时序后旧用例必红；现允许这至多一条，重复安装每次都写日志时仍必红。
- [x] CLU-330 / TST-408 / TST-409：副本从 2 缩到 1 时恰有一笔读未确认，之后加入的新副本再也收不到 leader 的消息，迁移永久停住。由 CI 上 `TestServerBackgroundResizeConverges` 引出，根因在 dragonboat，为原有缺陷。慢机器模式下修复前 51 次里 7 次停住，修复后 80 余次全过；固定时序的用例先红后绿。完整门禁通过（412 秒，cluster 210/210，server 313/313）。慢机器复跑在把成员读改走 `syncMembership` 之前做的，判据未变。
- [x] MQTT-168 / TST-410：重传定时器同时到点、重连重投整张在途表，都会灌满出站队列，设备被误当慢订阅者以 0x97 断开；会话未丢，重连后续投。由本机门禁里 `TestNodeDrainHandsOffOfflineSubscriptions` 缺 10 条引出，新旧两版交替复跑确认是原有缺陷。固定时序后先红后绿，`make sim` 通过。完整门禁与 Device SDK（18/18）通过。
- [x] CLU-331 / TST-411：退役偶发 90 秒内完不成，停在「等待在途转发清空的对端 剩余=1」。不是磁盘慢本身：一批转发帧的处理时间超过 12 秒的问答期限后，发送方整批重发、接收方从头再做，队列永远清不空，平时的跨节点转发同样会停住；为原有缺陷。三套集群抢同一块真实磁盘时，修复前 6 次里 3 次完不成，修复后跑到退役的 12 次全部完成（其间另有因别的原因红的，见下一条）。固定时序的用例先红后绿。完整门禁（417 秒）与 `make cluster-test` 通过。
- [x] CLU-332 / TST-412：节点短暂失去服务许可期间，对端转来的消息被丢掉却照样应答「已收」，发布者已拿到 PUBACK，离线设备收不到；为原有缺陷。由 CLU-331 的复跑引出，逐个丢弃点打日志证实。改为拒收，发送方保留并从停下的那一帧重发。退役期间反复注入许可中断，旧行为 2 次都丢，新行为 2 次一条不丢；三套集群抢真实磁盘 13 次无缺消息（其中 1 次在退役之前因重连被按设计拒绝而红）。完整门禁（421 秒）、`make cluster-test`、Device SDK（18/18）通过。`make sim` 首跑 200 个种子红 2 个，均为上面「合法拒绝清单缺一种」那类现象，旧代码复跑同样出现；单独复跑两遍全过。
- [ ] 许可仍有效而单个会话分片等满 10 秒仍无多数派时，对端转来的离线消息仍会丢（CLU-332 的边界）。一直等会让一个坏分片挡住发往该节点的全部消息，要修得按分片分开排队。
- [x] TST-407：CI 分到多台机器（server 四份、cluster 一份、其余检查一台、汇总一台）。此前全部排在一台 4 核机器上，约 28 分钟。分份与汇总在本机验证过；CI 首跑 6 分 34 秒，各份只红一条（CLU-330 那个缺陷）；修复后全绿，8 分 22 秒（run 52927241302）。`release.yml` 见 TST-414。
- [~] TST-414：`release.yml` 的门禁改为直接调用 `ci.yml`，不再在一台机器上串行跑 `make gate`。接线由 `TestReleaseWaitsForGate` 比对，四种改坏的方式都会红；actionlint 通过。缺 GitHub 上的实际运行（手动触发演练，只构建不推送）。
- [x] CLU-333 / TST-415：单向断网（收不到、发得出）的节点反复竞选，存活的多数派可能十几秒选不出 leader；为原有缺陷，由门禁里 `TestServicePermissionAsymmetricIngressPartition` 偶发变红引出。元数据组与全部分片打开预投票。固定用例关掉即红。那条用例同时改为在原 5 秒期限内重试，此前 24 次红 4 次，之后 77 次全过。完整门禁（411 秒，cluster 213/213，server 313/313）与 `make cluster-test` 两遍通过。
