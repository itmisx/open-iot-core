# 16 可观测性

## 1. 单一事件源

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-001 | 所有可观测事实以结构化事件产出，单一事件源服务四个消费者：`$aws/events` 保留主题、控制台实时流、审计日志、指标聚合。禁止为各消费者分别埋点。 | v0.1 |
| OBS-002 | 事件携带单调序号 `(NodeID, Seq)`，不依赖墙上时钟排序。 | v0.1 |
| OBS-003 | 事件总线为进程内 ring buffer 加 fan-out。采样率可配，连接事件与授权拒绝事件默认全量。 | v0.1 |
| OBS-004 | 控制台订阅跨节点事件时由 Admin 层扇出各节点并合并。 | v0.4 |
| OBS-005 | 事件总线满时的策略须明确：丢弃最旧并计数，不得阻塞产出方。 | v0.1 |

## 2. 保留主题事件

| ID | 事件 | 状态 |
| --- | --- | --- |
| OBS-010 | `$aws/events/presence/{connected\|disconnected}/{clientId}`，含断连原因 | v0.1 |
| OBS-011 | `$aws/events/subscriptions/{subscribed\|unsubscribed}/{clientId}` | v0.1 |
| OBS-012 | 注册表事件，见 REG-050、REG-056 | v0.2 |

## 3. 指标

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-020 | 暴露 Prometheus 指标端点。取代 CloudWatch。 | v0.1 |
| OBS-021 | 连接：当前连接数（按协议版本、认证方式、节点）、连接速率、断连速率（按原因）、握手耗时分位、握手失败（按原因）。 | v0.1 |
| OBS-022 | 消息：入站与出站速率、字节速率、按 QoS 分布、在途未确认数、重投次数、丢弃数（按原因）。 | v0.1 |
| OBS-023 | 路由：订阅总数、订阅树节点数、路由耗时分位、跨节点转发速率与队列深度。 | v0.1 |
| OBS-024 | 授权：判定速率、拒绝数（按动作与原因）、策略编译耗时。 | v0.1 |
| OBS-025 | 元数据：视图 revision、视图落后量、最后确认追平时间、apply 耗时、命令速率。 | v0.1 |
| OBS-026 | 集群：Raft 各组 leader 身份、term、commit index、落后副本、quorum 状态、成员变更次数、ownership 接管次数、epoch 拒绝次数。 | v0.1 |
| OBS-027 | PKI：签发速率、吊销数、按状态的证书计数、即将到期计数、因证书原因的拒连数。 | v0.1 |
| OBS-028 | 运行时：GC 暂停分位、堆大小、goroutine 数、订阅树 GC 扫描耗时。 | v0.1 |
| OBS-029 | 配额：各配额的命中与拒绝计数，按 key 维度可下钻。 | v0.1 |
| OBS-030 | Shadow：请求速率、冲突率、分区健康度。 | v0.2 |

## 4. 追踪

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-040 | 支持 OpenTelemetry 追踪导出。 | v0.1 |
| OBS-041 | 追踪范围：控制面请求、跨节点转发。 | v0.1 |
| OBS-042 | 消息数据面默认不追踪（量级不允许），可按主题过滤器与采样率有限开启。 | v0.2 |
| OBS-043 | 支持 MQTT 5 user property 携带的 trace context 透传。 | v0.3 |

## 5. 日志与审计

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-050 | 日志为结构化 JSON 行格式。取代 CloudWatch Logs。 | v0.1 |
| OBS-051 | 审计日志独立于运行日志，含完整的授权判定上下文、操作者身份、请求摘要。 | v0.1 |
| OBS-052 | 审计范围：Admin 面全部写操作、证书签发与吊销与注册与轮换、策略变更、成员变更与 Raft role 变更、客户端踢出、抓包开启。 | v0.1 |
| OBS-053 | 审计日志保留期可配，支持导出。 | v0.2 |
| OBS-054 | 日志与审计中不得出现私钥、secret、完整 SigV4 签名、设备 payload 内容（除显式开启的抓包）。 | v0.1 |

## 6. 单设备时间线

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-060 | 提供按 thing 或 clientId 聚合的时间线查询，串联连接、认证、授权、订阅、影子、作业事件。 | 超集 v0.1 |
| OBS-061 | 时间线保留期可配，默认 7 天。超出保留期的事件须已导出或丢弃，不得无界增长。 | v0.1 |
| OBS-062 | 时间线为控制台 UI-011 的数据源，不得为 UI 另建数据通路。 | v0.1 |

## 7. 不做

| ID | 项 | 替代 |
| --- | --- | --- |
| OBS-070 | CloudWatch Metrics 与 Logs 集成 | Prometheus 与 OTel 是自建场景的等价物且更通用 |
| OBS-071 | CloudTrail 集成 | 本地结构化审计日志 |
| OBS-072 | Device Defender 的 ML 异常检测 | 接收 `$aws/things/{t}/defender/metrics/{json\|cbor}` 并经 sink 转发到用户的检测系统（v0.4 待议） |

## 被拒连接的日志（实现期补充）

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-100 | 被拒的连接须写入日志，字段含 clientId、thing、原因文案、原因码、来源地址、证书指纹与通用名、认证方式。凑齐这几项之后，多数接入问题不必再去翻别的地方。 | v0.1 |
| OBS-101 | 该日志由 `internal/server` 订阅连接事件后产出，而不是在 broker 里直接打。broker 的输出面只有事件总线（契约 11），它不该知道日志的存在。 | v0.1 |
| OBS-102 | 被拒日志须限速（当前每秒 10 条），被压制的条数与原因分布定期汇总上报。一个配置错误的设备会以秒级频率重连，每次都写一行会让它刷满日志，真正的问题反而被埋掉。 | v0.1 |
| OBS-103 | 成功的连接**不**写日志——量级太大，它属于指标。放行的授权判定同理。 | v0.1 |
| OBS-104 | 授权被拒同样须写入日志，字段含 clientId、thing、动作、资源、判定（ExplicitDeny/ImplicitDeny）、命中的策略与语句号、以及**策略变量的求值结果**。最后一项是关键线索：多数"策略看起来写对了却被拒"都是某个变量求出的值与预期不同（AUTH-035）。 | v0.1 |
| OBS-105 | 日志里的动作用策略文档的拼写（`iot:Subscribe`），不用事件内部的短名（`Subscribe`）。运维要能直接拿这个串去 grep 策略文件或贴进调试器——日志该说策略的词汇。 | v0.1 |
| OBS-106 | 连接拒绝与授权拒绝共用同一份限速预算，而不是各自一份。授权拒绝的量级可比连接拒绝高几个数量级（一个循环发布的设备），分开计数会让它把连接拒绝挤出日志。 | v0.1 |

### 由来

两次真实排障，同一个缺口的两层：设备连接返回 `NotAuthorized`、随后订阅
返回 `0x87`，两次服务端日志都一行都没有。原因只在事件总线上，而运维不会
先去订阅事件流，他会先看日志。

第二次尤其说明问题：第一层补完之后，缺口只是下移了一层。因此覆盖面要按
"设备可能被拒的全部环节"来定，而不是按碰到的那一个来补。

这与 AUTH-067 并不冲突：对**外**，"未登记"、"已吊销"、"策略不允许"共用
同一个原因码，使外部无法据此探测；对**内**，日志与事件把真实原因说清楚。
安全来自不对外区分，可运维性来自对内区分，两者在同一处实现。

## 事件流的回填与前端接线（实现期补充）

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-110 | 事件总线须保留最近 N 条事件（默认 512，约 0.4 MiB）供订阅时回填。事件流最有价值的时刻恰恰是"出问题之后"，而运维是在出问题之后才打开控制台的；没有回填他看到的是空面板，而空面板与坏掉的面板无法区分。 | v0.1 |
| OBS-111 | 回填**只能是显式的**：`Subscribe` 不回填，另有 `SubscribeWithRecent`。被拒连接的日志协程用 `Subscribe`，若它拿到历史事件，每次重启都会把旧的拒绝重新打一遍日志。 | v0.1 |
| OBS-112 | 注册订阅须在快照之前。先注册后快照可能让一条事件既进快照又进通道（重复），先快照后注册会让这期间的事件两边都没有（丢失）；重复可用 `Seq` 过滤，丢失无法补回。 | v0.1 |
| OBS-113 | 回填的事件须带 `backlog` 标记，并在回填结束时发一条 `sync` 事件。一段历史上的连接拒绝若不加标记，看起来就像正在发生的一场风暴，会把人引向错误的紧急判断。 | v0.1 |
| OBS-114 | 环形缓冲须用独立的锁，不得复用订阅者的 `RWMutex`。后者在 `Emit` 里是读锁，多个发布者可以并发分发；改成写锁会把热路径上的 `Emit` 完全串行化。 | v0.1 |
| OBS-115 | 事件结构中不得出现设备载荷（NFR-041）。这是环形缓冲能安全驻留内存的前提——否则它会把业务数据留在进程里。 | v0.1 |

## SSE 的命名事件（实现期补充）

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-120 | 服务端给每条 SSE 事件写 `event: <Kind>`，客户端**必须**为每个类型 `addEventListener`。按 SSE 规范 `onmessage` 只接收类型为 `message` 的事件，即没有 `event` 字段的那些；只挂 `onmessage` 会一条都收不到。 | v0.1 |
| OBS-121 | 须有门禁测试把服务端的 `events.KindNames()` 与控制台的 `KINDS` 钉在一起。服务端加一种事件类型而控制台忘了加，后果是该类型被静默丢弃，而连接本身成功、状态灯仍显示"实时"。 | v0.1 |
| OBS-122 | `events.KindNames()` 是穷举事件类型的唯一入口，消费者不得各自维护会漂移的副本。 | v0.1 |

### 由来

控制台的事件流**从未显示过任何事件**。它只挂了 `es.onmessage`，而服务端
每条事件都带名字（`Conn`、`Authz`…），从不是 `message`。

这个故障的形态值得记下来：连接是成功建立的，状态灯显示"实时"，面板只是
空的。于是它看起来像"功能还没做"，而不是"坏了"——没有任何报错、没有任何
日志、没有任何测试失败。Go 端的测试断言 SSE 原文，那部分一直是对的；
缺的是把两端钉在一起的那一个断言，即 OBS-121。

"一个成功的连接 + 一个空面板"是最难发现的一类故障，因为它和"本来就没有
数据"在界面上完全一样。OBS-110 的回填与 UI-030 的空状态都是针对这一点：
前者让面板在有历史时不空，后者让它在真的没有数据时**说出来**。

## 指标实现（实现期补充）

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-123 | 指标**不得**由事件流推导。流有两处失真而指标不能失真：采样（OBS-003）会让速率按分母偏小，丢弃（OBS-005）会让读数变成一个幅度随负载变化的下界。因此计数器由 `Emit` 自己在**采样闸门之前**累加。这不违反 OBS-001——埋点仍只有 `Emit` 一处，只是指标消费者读总线累积的状态，不读流。 | v0.1 |
| OBS-124 | 指标维度全部为有界枚举，用定长数组而非 map：无分配，可放在热路径；基数在编译期封死，不会因某个字段混进 clientId 而爆炸。**不得**按 clientId、thing、主题拆分——需要按设备下钻时用事件流。 | v0.1 |
| OBS-125 | 维度的上界常量须由枚举名字数组的长度推出，不得手写数字。两者脱钩时新增的枚举值会静默落进 0 号桶，而那是个看起来正常的错误。须有测试钉住（`TestEnumBoundsMatchNames`）。 | v0.1 |
| OBS-126 | 文本暴露格式自行实现，不引入 `prometheus/client_golang`。后者引入 32 个模块而本项目全部依赖为 12 个，且带进 protobuf、oauth2、jwt、httprouter、kingpin 等一个 broker 不需要的东西。格式本身稳定（version 0.0.4），编码它不到两百行。 | v0.1 |
| OBS-127 | 直方图用固定桶边界，不可配置。边界随配置变化会让不同节点的直方图无法相加，而 Prometheus 侧的聚合依赖边界一致。 | v0.1 |
| OBS-128 | 直方图的 `_sum` 以整数累加，不用浮点。浮点累加在观测次数很大之后会把小样本直接吃掉，使 `_sum` 偏小——而平均耗时正是 `_sum/_count`。 | v0.1 |
| OBS-129 | 握手耗时只统计成功的连接。被拒的连接可能在握手完成前就断开，混进分布会把分位数拉向零，从而掩盖真实的握手变慢。 | v0.1 |
| OBS-130 | 被拒的订阅须产出 Subscription 事件，携带真实原因码。不产出的后果是：非法过滤器导致的订阅失败既不进 Subscription 事件（被放行分支跳过），也到不了授权判定（根本没走到），于是客户端拿到 SUBACK 0x8F 而服务端的事件、日志、指标三处全是空的。 | v0.1 |
| OBS-131 | 订阅拒绝的日志须排除授权拒绝。后者已由 `KindAuthz` 记过，且带策略名、语句号与变量求值结果，信息远多于此；两条都打会让同一件事在日志里出现两次，而第二条更没用。 | v0.1 |
| OBS-132 | `/metrics` 须要求管理面令牌。API-082 豁免 `/healthz` 与 `/readyz` 的前提是"不泄露任何信息"，而指标泄露设备数、证书数、拒绝原因分布与运行时细节。Prometheus 原生支持 `bearer_token_file`，要求令牌不影响可用性。 | v0.1 |
| OBS-133 | 未配置令牌时 `/metrics` 不挂载，与 API-081 同一处理。 | v0.1 |
| OBS-134 | 集群指标在单机下仍须暴露且值为真（成员数 1、本节点为 leader）。不暴露会让"从单机扩到集群"变成一次仪表盘重做；暴露成假值则更糟。 | v0.1 |
| OBS-135 | 零值样本不导出（HELP 与 TYPE 仍导出）。全维度展开是数百行恒为零的样本，而 Prometheus 对"指标消失"与"指标为零"的处理相同。 | v0.1 |
| OBS-136 | 证书状态分桶须保留 `unknown` 一桶。若存储里混进拼错的状态值，指标上要能看见——证书状态决定能不能连接，一个数不上来的状态值是安全问题。 | v0.1 |

## 审计日志（实现期补充）

写操作进事件总线的 `Audit` 类型，由订阅者写成数据目录里的 `audit.log`。运行日志不承担这件事。命令行与节点不是同一个进程，成功的签发和吊销直接追加同一份文件，见 OBS-143。设备时间线读的是同一条事件总线落下来的 `events.jsonl`，见 OBS-145。

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-137 | 管理面与 `/api/aws` 上已经生效的写操作只通过 `Emit` 进入审计。失败的请求不记。采样配置不得丢掉 `Audit` 事件。 | v0.1 |
| OBS-138 | 审计文件与运行日志分开，每行一条 JSON，含操作者、来源地址、方法、路径、动作和目标。管理面的操作者记为 `admin`，兼容面记为访问密钥编号。令牌、密钥、私钥、策略正文和设备负载不进入这行。 | v0.1 |
| OBS-139 | 集群成员与角色变更沿用已有的 `Cluster` 事件写入同一份审计文件，不再另埋点。 | v0.1 |
| OBS-143 | 命令行 `cert issue` 与 `cert revoke` 在操作成功后把一行追加进同一份 `audit.log`。操作者记为 `cli`。目标只含指纹、设备名或吊销原因，不含私钥。失败的命令不记。命令行没有事件总线，所以这一行不经过 `Emit`；字段与总线上的审计行相同。 | v0.1 |
| OBS-144 | 控制台测试客户端成功的订阅、退订和发布各记一行审计。操作者是 `admin`，方法是 `WS`，路径不含查询参数。目标只含过滤器或主题，不含负载。失败的命令不记。 | v0.1 |
| OBS-145 | 连接、订阅、授权、元数据和配额事件追加进数据目录的 `events.jsonl`，模式 0600。文件超过 8MB 时轮转成 `events.jsonl.1`，只保留上一份。设备时间线读这两份文件，不另建一张表。影子更新和删除成功后记一条 `Meta`，原因分别是 `shadow-update` 和 `shadow-delete`。拒绝的影子写入不记。 | v0.1 |

## 追踪导出（实现期补充）

默认关闭。启用后把 span 以 OTLP/HTTP JSON 发到 `endpoint/v1/traces`。不引入官方 SDK：它和当初被拒绝的 Prometheus 客户端库一样，会带进一大批模块，而这里要导出的只有控制面这一种流量。消息数据面按 OBS-042 不追踪。

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-140 | 追踪器的时间取自注入的时钟，不直接读墙上时钟。未启用时不导出，也不给响应加 `traceresponse`。 | v0.1 |
| OBS-141 | 管理端口上的每个请求一条服务端 span，记录方法、匹配到的路径和状态码。查询串、请求头和正文不记。`traceparent` 合法时沿用它的 trace id。签发再挂一条 `pki.issue`，只记设备名和证书指纹。属性名里带凭证字样的，以及值为私钥正文的，丢掉。 | v0.1 |
| OBS-142 | 跨节点影子转发经 `OnForward` 包一条 `shadow.forward`，记下目标节点和设备名。单机不进入这条分支。 | v0.1 |

## 集群可观测性（实现期补充）

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-146 | `/node` 须暴露本节点热视图的 revision。集群运维要靠它看出哪个节点落后了：三个节点的这个数字不一致，说明有人没追上已提交的日志。 | v0.1 |
| OBS-147 | `/cluster/members` 须给出当前成员、各自的复制地址、哪一条是本节点，以及**多数派所需票数**。运维要据此判断「还能掉几个节点」，而那个数字在成员变更之后不再等于配置里的 voters。 | v0.1 |

## CONNECT 路径的分段埋点（实现期补充，2026-11-21）

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-148 | CONNECT 路径须按**四段**暴露耗时（`connect_stage_duration_ms`，标签 `stage` 取 `auth` / `session_load` / `owner_claim` / `session_write`），并单独暴露「一次建连提了几条复制日志」（`session_writes_total`，分母用 `connections_total{result="accepted"}`）。理由是归因：此前这条路径只有一个端到端数字，于是 CLU-125 修完 apply 侧、端到端只涨 18% 之后，剩下的 25 至 48 倍无从下手——而四段里前三段都是本地操作，只有第四段在集群下是一轮共识，**分段的全部意义就是把这一刀切出来**。配套的还有提案侧三项：按发起时本节点是否为该分片 leader 分类的提案数（`session_proposals_total{leader="local|remote|unknown"}`）、提案耗时（`session_proposal_duration_ms`）与提案失败数。埋点仍然只有事件总线一处（契约 11、OBS-001）：四段耗时是连接事件的字段，由 `Emit` 在采样闸门之前累加；提案侧那三项是分片组自己的 `Stats()`，与既有的 `router.Stats()` 同一种读取。两条约定：**走完全程的连接才记**（被接受的，以及因为会话写不进去而被拒的 `StoreFailed`——后者那一段恰恰是最慢的一次，排除掉会让复制层出问题时分位数反而变好看），而半路返回的拒绝一律不记；**真的是 0 也要记**，否则各段的 `count` 之间不可比，而那是定位瓶颈时第一个要看的东西。 | v0.1 |
| OBS-149 | CLU-134 之后 `session_writes_total` 表示 CONNECT 发出的**逻辑会话写**，而 `session_proposals_total` 才是物理 Raft 提案数。多个逻辑写可以合成一条日志，两者不得再当成同一计数。合批系数用前者除以后者；非持久会话的前者仍必须为 0。 | v0.1 |
| OBS-150 | RF 小于节点数时须分别暴露非本地 session cell 的逻辑读取数 `session_remote_reads_total`、物理批量 RPC 数 `session_remote_read_batches_total` 与失败的逻辑请求数 `session_remote_read_errors_total`。CLU-147 的读合批是否生效只能由前两者的比值判断；只看 CONNECT/s 无法区分读取合批、ownership 合批和会话写合批。 | v0.2 |
| OBS-151 | 配额层须暴露 `quota_rate_buckets` 与 `quota_rate_buckets_swept_total`。前者在重连风暴结束并经过一轮回收后应回到仍在消耗速率额度的活跃主体数量，而不是历史上见过的 clientId 总数；若只看 Go 总堆，map backing buckets 未压缩的问题会被其他连接对象淹没。 | v0.2 |
| OBS-152 | CLU-137 之后 OBS-148 中「前三段都是本地操作」的描述已过时：`auth` 是本地，RF=3 非副本节点的 `session_load` 可走远程读或 Claim 携带，`owner_claim` 是可合批的分片 leader 内存 RPC（零 Raft 日志、零 fsync），`session_write` 才是一轮共识。读四段时必须区分 ownership RPC 背压与 session Raft 写入背压。权威 epoch 下的 stale session write 会拒绝 CONNECT 并记入 `StoreFailed`，不再是「只记数后接受」。 | v0.1 |
| OBS-153 | `session_remote_reads_total` 仍统计全部非本地逻辑读取；其中由 Claim 应答直接携带、没有另发 SessionRead RPC 的数量须由 `session_remote_read_claim_piggyback_total` 单列。独立读取的合批系数应为 `(remote_reads - claim_piggyback) / remote_read_batches`，否则 Claim 携带比例高时会把“省掉 RPC”误报成超大合批。 | v0.2 |
| OBS-154 | 启用影子分片时须暴露 `shadow_shard_count`、`shadow_proposals_total{leader}`、`shadow_raft_proposals_total`、`shadow_proposal_errors_total` 与 `shadow_proposal_duration_ms`。逻辑请求与物理 Raft 条数的差额用于验证 leader 二次合批；RF=3 后 remote 比例用于发现接入流量与 leader 放置失衡。 | v0.3 |
| OBS-155 | Shadow RF=3 须分别暴露远程逻辑读、物理读 RPC、副本回退、最终读错误、远程写与远程写错误。读可依次回退到其他放置副本；写在结果模糊时不得换副本重试，因此两者不得共用一个 retry 计数。 | v0.3 |
| OBS-156 | Ownership Claim 须暴露逻辑远程请求、物理 RPC、最终错误、入队时已饱和数，以及当前 queued / in-flight logical / in-flight RPC gauge。`remote_claims / claim_rpcs` 是合批系数；queued 与 in-flight RPC 上限同时顶高表示对端或网络背压，不得只用 `owner_claim` 端到端直方图推测。 | v0.3 |
| OBS-157 | TLS listener 须在 MQTT CONNECT 之前单独暴露全握手、ticket 恢复、TLS 失败、握手限流、当前在途、历史在途峰值和 admission 容量。`handshake_duration_ms` 只能看到最终走到 MQTT 连接事件的成功握手，无法发现握手失败、限流或握手后不发 CONNECT 的客户端，因此不得用它代替 listener 计数。 | v0.2 |
| OBS-158 | Access 侧 session proposal pipeline 须暴露饱和入队累计值、当前 queued / in-flight logical / in-flight batches、历史 queued / in-flight batches 峰值及有界缓存量；shard leader 二次合并另须暴露当前和历史的 queued / Raft in-flight。只有 Access 在途达到上限或 leader 排队增长，才能把 CONNECT 尾延迟归因到相应层；压测结束后的当前 gauge 为零不能替代峰值。 | v0.3 |
| OBS-159 | 运行时指标须暴露 `runtime_memory_limit_bytes`，Linux 密度时间线必须采集它。仅在部署说明或环境变量中写了 `GOMEMLIMIT` 不足以证明运行进程实际生效；容量报告须同时给出该值、runtime Sys、RSS 与 cgroup/物理上限。 | v0.2 |
| OBS-160 | session leader 二次合批须累计已消费 Access 批数、逻辑命令数和物理日志数，并把物理日志分为装满 64 条、未满但队列快照耗尽、未满且被下一 Access 批/字节上限/维护命令截断三类。仅有 `session_raft_proposals_total` 无法区分“到达不足”与“块太大装不下”，也无法评估 Access 分块上限。 | v0.3 |
| OBS-161 | **`audit.log` 要有上限，而丢行要看得见。** 两件事此前都不成立。① 它只有 `O_APPEND` 加逐行 fsync，**不轮转**，一直长到把盘写满——而它与 raft 的 WAL、bbolt 的库在同一个卷上（k8s 的 `volumeClaimTemplates` 就一块盘），所以终局不是「审计写不下去」而是**复制层写不下去、节点下线**；事件日志那一侧早有轮转，审计这边漏了。现在单份 32 MiB、留 8 代（约 256 MiB），代次按 `.1` 最新滚动。代价要写明：**`audit.log` 不是归档**，要留存必须有人把它采集出去，这一句进 `deploy/README.md`。② 审计事件虽然豁免采样，但总线的分发是非阻塞的（契约 11 不许 `Emit` 阻塞在订阅者上），而审计是全系统最慢的消费者（每行一次 fsync），队列满就丢——此前丢弃只有一个全局计数，于是「少了几行审计」与「控制台的 SSE 订阅者跟不上」在指标上一模一样，而后者是常态，也就是说前者永远不会被人注意到。现在 `events_dropped_total` 按 `kind` 分标签，`kind="audit"` 非零即表示 audit.log 少了行；队列深度同时从 256 提到 8192（深队列只能让它罕见，不能让它不可能——批量预置是最可能压非零的场景）。逐行 fsync 保留：审计要回答的是「崩溃之前那次写操作发生过吗」，攒批会让最后那几行恰好在最该相信它的时候不在盘上。 | v0.1 |
| OBS-162 | **事件消费者的订阅必须在启动它的协程之前建立，不能留在消费者函数里面。** `Run` 里那三个消费者（审计、拒绝日志、事件日志）的注释写的本来就是「在开始接受流量之前订阅」，但订阅写在 `watchXxx` 内部，而 `go` 一返回 `Run` 就继续往下走、监听端口已经在听——订阅还没建立的那段窗口里发出的事件**没有任何订阅者匹配**，而 `Emit` 是非阻塞分发：丢掉不报错、不重试、不进任何一条可见路径（唯一的痕迹是 `events_dropped_total`，而它只在有订阅者但队列满时才加）。这条窗口此前靠「新协程通常先被调度」侥幸成立。**OBS-161 把审计队列从 256 加深到 8192 之后它就失手了**：那次约 6 MB 的通道分配发生在订阅之前，足以让协程被抢占——CI 上 `TestAuditLogRecordsAdminWrite` 等满 30 秒拿到一个**空文件**，而本机 11 核跑同一份代码全绿。缓冲大小只是把概率推过阈值，缺陷是那件事当时只是概率上成立。现在三个订阅都在 `Run` 里先建立、通道与 cancel 传进消费者（§6.5：标准一旦立下对全部同类生效——三处的注释写的是同一条意图，只修报错的那一处就是双标）。判据见 TST-257。 | v0.1 |

## 设备上下线事件（实现期补充，2026-11-29 实现，2026-11-30 对照 AWS 文档定稿，2026-12-02 补来源约束）

| ID | 需求 | 状态 |
| --- | --- | --- |
| OBS-163 | **OBS-010 落地：`$aws/events/presence/{connected\|disconnected}/{clientId}` 由事件总线的第四个消费者产出**，也就是 OBS-001 里那个「`$aws/events` 保留主题」——在此之前它只在注释里存在：主题分类认得这个形状（`topic.Classify` 归为 `ClassReservedExact`）、路由表容得下对它的通配符订阅，而**没有一行代码往上面发过东西**，于是订阅它不报错也收不到，比直接拒绝订阅更难发现。消费者放在 `internal/server`（与被拒日志、审计同一个安排）：broker 的输出面只有事件总线（契约 11），不该为了发自己的事件去订阅自己的总线。发布走 `broker.PublishInternal`，即「平台自己发布」那条路——发布侧不做 `iot:Publish` 判定（发布者是平台），而每个订阅者的 `iot:Receive` 仍逐条复查，与 AWS 一致：后端应用要收这两个主题，策略里必须有对应的 `iot:Subscribe` 与 `iot:Receive`。**产出规则有两条边界**：① `connected` 在 CONNACK 写出之后产出（`emitConn` 的位置），因此它不可能排到那个客户端自己的 CONNACK 前面（MQTT-136 那条的同一侧）；② `disconnected` 只对**真的上线过**的连接产出，判据是连接事件新增的 `WasOnline`（取 `conn.acked`）。第二条不能省：CONNECT 走到创建会话运行时之后才被拒的连接（配额超限、会话写不进去 `StoreFailed`）同样产出一条 `ConnClosed` 事件，而它从未在线——发出去就是一条没有对应 `connected` 的 `disconnected`，而订阅方正是靠这两条配对来维护「谁在线」。 | v0.1 |
| OBS-164 | **`disconnectReason` 须区分「设备自己走的」与「连接掉了」，而这个区别在原因码上看不出来。** 客户端发 DISCONNECT 与把 TCP 丢掉都落到 `NormalDisconnection`（`handleDisconnect` 与 `closeGraceful`），所以 `CLIENT_INITIATED_DISCONNECT` 与 `CONNECTION_LOST` 必须另有依据：连接事件新增 `ClientDisconnect`，由 broker 在 `closedRC` 的一个高位上记（`connClientDisconnMask`，不新增字段是因为 conn 的大小有门禁上限），**置位要在 `close` 之后**——`close` 里那一步是 `Store` 而不是 `Or`，提前置位会被整个覆盖掉且不报错。其余映射：`KeepAliveTimeout`→`MQTT_KEEP_ALIVE_TIMEOUT`、`SessionTakenOver`→`DUPLICATE_CLIENTID`、`NotAuthorized`/`Banned`→`FORBIDDEN_ACCESS`（证书吊销后的踢出走前者）、`BadUserNameOrPassword`/`BadAuthenticationMethod`→`AUTH_ERROR`（AWS 对这个值注明的前提正是「设备在此之前有一条活着的连接」，而那也是这里唯一走得到的情形）、速率与配额类→`THROTTLED`、协议与报文类→`CLIENT_ERROR`、`AdministrativeAction`→**`API_INITIATED_DISCONNECT`**（管理面的「踢出连接」走这个码，而 AWS 专门为「用 API 断开某条连接」留了这个值，描述完全对应；2026-11-30 按文档补上，此前错并进了 `SERVER_INITIATED_DISCONNECT`）、其余服务端主动类→`SERVER_INITIATED_DISCONNECT`、不可用类→`SERVER_ERROR`，认不出的一律 `UNKNOWN`（宁可如此也不猜：猜错会把订阅方引向错误的排查方向）。**两个 AWS 取值本实现产出不了**：`WEBSOCKET_TTL_EXPIRATION` 指的就是 NET-023 那件事，但到期时发的原因码与正常关闭、管理面重定向撞在一起（`NormalDisconnection` 或 `UseAnotherServer`，见 `armLifetime`），要产出它得让那条路径带自己的信号；`CUSTOMAUTH_TTL_EXPIRATION` 对应的自定义授权器凭据 TTL 本实现没有。 | v0.1 |
| OBS-165 | **clientId 拼不出合法主题名时放弃并计数，不转义。** MQTT 的 clientId 允许最长 65535 字节的任意 UTF-8，**含 `+` 与 `#`**，而主题名里不许有通配符（MQTT-4.7.0-1）；长度也可能把主题名顶过 `MaxNameLen`。所以 `prefix + clientId` 要按 `topic.ValidateName` 校验，不合法的落进 `presence_skipped_total` 并放弃。不转义是因为转义之后 `$aws/events/presence/connected/+` 这个订阅就匹配不上它了，而那是唯一有用的订阅形状——「发出去了但没人收得到」比「没发」更难查。含 `/` 的 clientId 放行：那只是多分一级，而 `+` 订阅确实匹配不到它（这一条写进边界，不拦下来）。**AWS 的行为与此相同**：其文档写明「含 `#` 或 `+` 的 clientId 收不到 lifecycle events」（2026-11-30 核对），所以这不是本实现的取舍，是对齐。 | v0.1 |
| OBS-166 | **presence 事件由设备接入的那个节点产出，跨节点只对通配符订阅成立。** 后端应用连在哪个节点上无法约定，所以这件事必须跨节点；而 presence 主题是扁平的保留主题，按 ARCH-017 只有**通配符订阅**进兴趣表——`$aws/events/presence/+/+` 与 `.../connected/+` 跨节点，而 `.../connected/<某个 clientId>` 这种**精确订阅只能收到本节点的设备**（§6.20 那个踩过一次的形状：扁平主题的精确订阅跨节点根本不投）。生效窗口是一次 mesh 转发，不是零。判据必须是跨节点的那一档（§6.19）：`tests/cluster/run.sh` 里订阅在 b、设备连 a 的那一段（TST-259）。 | v0.1 |
| OBS-167 | **负载字段照 AWS 的两种形状产出**，连 `ipAddress` 只出现在上线事件里这一点也一样——订阅方多半是直接拿 AWS 的样例写的解析代码。字段映射已按 AWS 文档逐条核对（2026-11-30）：`principalIdentifier` 是证书指纹，而 AWS 的「证书 ID」本身就是证书的 SHA-256，两者是同一个东西；SigV4 接入时为空串——access key 不在连接事件里，而填设备名会让它看起来像一个可用于审计的凭据标识。`sessionIdentifier` 是「节点 ID + 所有权 epoch」：AWS 把它定义为「在会话存续期内全局唯一」，而 epoch 正是本项目里「一次会话所有权」的标识（契约 01）；带节点 ID 是因为 epoch 跨节点不可比（CLU-131）。它是**不透明串**，格式随实现变，不要去解析。**`versionNumber` 必须取 epoch，不能取事件总线的 `Seq`**：AWS 文档写明「同一次连接的上线与下线两条消息带**同一个** versionNumber」，它按**连接**递增（可能跳号、不保证加一），供订阅方推断连接之间的先后；取 `Seq` 就是每条事件一个号，于是按 AWS 样例写的订阅方会把一次连接读成两次。第一版正是取了 `Seq`，而且用例还反向断言了「严格递增」——这是整轮里唯一一处真的兼容性缺陷，由提交前对照 AWS 文档查出。偏差写明两条：epoch 是否跨节点可比取决于 ownership 实现（`ShardOwnership` 下由分片 leader 用真 Raft term 发放、全局有序；回落 `LocalOwnership` 时跨节点重连可能拿到更小的值，CLU-131），而 AWS 那边也不是无条件单调（断开约一小时后重置为 0）。另外本实现**多带一个 `thingName`**：AWS 只在 exclusive thing 特性下带它，这里只要证书绑定了设备就带——本项目的注册表以设备名为主键，没有它订阅方得再查一次才知道是哪台设备；多一个字段不会破坏按 AWS 样例写的解析。**QoS 取 1，而这是本实现的选择，不是对齐出来的**：AWS 的文档没有写 lifecycle events 用哪个 QoS（只说明消息可能重复、可能乱序，与至少一次语义一致）。QoS 1 让订阅方自己按 `min(订阅 QoS, 消息 QoS)` 决定要不要可靠投递，发 QoS 0 会把这个选择替订阅方做掉；代价是订阅方用持久会话且离线时这些消息进它的离线队列，集群下每次入队一条会话分片的 Raft 日志——与任何 QoS 1 主题一样，只是 presence 的速率跟着建连速率走。 | v0.1 |
| OBS-168 | **presence 的丢失必须单独可见，不能靠 `events_dropped_total`。** 那个指标按**事件类型**分标签（OBS-161），而连接事件同时还有控制台 SSE 这个订阅者——它跟不上是常态，于是「presence 少发了」与「控制台的事件流不完整」在那里完全一样。所以另加 `presence_published_total{event="connected"\|"disconnected"}` 与 `presence_skipped_total`：前者与 `connections_total{result="accepted"}` 对账，差额就是丢掉的条数加上 skipped。队列深度取 1024 而不是审计那样的 8192：审计那个要深是因为它每行一次 fsync、是全系统最慢的消费者，而这个只做主题名校验、一次 JSON 编码与一次路由，前两步本机量到约 360 ns（一次性测量，不入库），1024 条的积压毫秒级排空；深度本身要付内存——每条事件 **864 字节**（`unsafe.Sizeof(Event{})`；`internal/events/bus.go` 里那个 728 是旧值，已一并修正），1024 条约 0.8 MiB，而 OBS-162 那次失手正是一次 6 MB 的通道分配造成的。**另一条依赖要记住**：presence 走在采样闸门**之后**，而 `mustKeep` 对连接事件只豁免被拒的那些（OBS-003 规定连接事件默认全量，且目前没有任何配置项能改它）。给 `KindConn` 配上采样就等于按比例丢上下线事件，而订阅方看不出来。 | v0.1 |
| OBS-169 | OBS-011 的订阅事件（`$aws/events/subscriptions/{subscribed\|unsubscribed}/{clientId}`）**仍未实现**。事件源已经有了（`emitSub` 产出的 `KindSubscription`，字段齐备），缺的只是与 presence 同形的那个消费者，因此不要把 OBS-010 的落地读成 OBS-011 也落地了。 | v0.1 |
| OBS-170 | **节点关闭时不补发 `disconnected`，订阅方因此不能只靠 presence 维护在线表。** 机制是 `shutdown` 的顺序：先 `bgStop()`（取消全部后台协程），再 `brk.Close()`（逐条驱逐连接，断开事件在这一步才产出）——那时 presence 消费者的 ctx 已经取消，它在下一次 select 就退出了。改成「活到 broker 关完」要把这个消费者从 `bgStop` 的范围里挪出去，而那正是 `shutdown` 里「不先取消就会把 `wg.Wait` 拖到超时」那段注释拦的事情；代价也不对称：本节点的订阅者此刻也在被驱逐，真正收不到的只有**别的节点上**那些，而换来的是在关闭路径上做一笔与连接数同阶的发布（五十万连接就是五十万次路由加离线入队）。更根本的理由是这件事无论如何补不齐：硬杀（SIGKILL）与机器掉电本来也不会有这些事件，所以「谁在线」不能只由 presence 的两条事件配对决定，必须另有超时或心跳判定——AWS 自己也把 lifecycle events 定为可能丢失、可能乱序。两份 README 的已知边界里写了这一条。 | v0.1 |
| OBS-171 | AWS 的第三个 presence 主题 `$aws/events/presence/connect_failed/{clientId}`（负载带 `connectFailureReason=AUTHORIZATION_FAILED`，形状与上线消息同类但没有 `versionNumber`）**未实现**。它与 OBS-010 的两个主题是同一族，但语义正好相反——它报的是**从未上线**的那些连接尝试，而 OBS-163 的 `WasOnline` 判定刻意不发它们。事件源已经齐了（`ConnAuthFailed`/`NotAuthorized` 的连接事件，字段含原因码与证书指纹），缺的只是在 presence 消费者里加一支。单独记而不是顺手实现：这一轮的范围是上下线两个主题，而「被拒的连接要不要向数据面广播」是一条独立的安全取舍——它把「谁在尝试连、用什么凭据失败的」送给了任何订阅得到该主题的客户端，而本项目的默认策略形状与 AWS 不同（AUTH-069 只放行 `$aws/things/<设备名>/*`，没有默认放行保留主题这一说）。要做的时候先把这条取舍写下来。 | v0.1 |
| OBS-172 | **AWS 文档核对是这类「对齐外部契约」的功能的必做步骤，不能靠记忆。** 本轮按记忆写出的实现有一处真缺陷（OBS-167 的 `versionNumber` 语义）与四处不准确的断言（`AUTH_ERROR` 说成永不产出、QoS 1 说成「与 AWS 一致」而文档根本没写、`AdministrativeAction` 漏掉了 AWS 专门为「用 API 断开连接」留的 `API_INITIATED_DISCONNECT`、`#`/`+` 的 clientId 的处置其实与 AWS 完全相同却没敢这么写），全部在提交前（2026-11-30）对照 `docs.aws.amazon.com/iot/latest/developerguide/life-cycle-events.html` 查出。这与 §6.13（签名这类须由对端复现的规则，自对自的用例没有证明力）是同一条教训的另一面：**那一条说的是测试，这一条说的是需求来源**——用例再多也证明不了「我们抄对了 AWS 的语义」。 | v0.1 |
| OBS-173 | **来源约束优先于策略：客户端与管理面都不许往 `$aws/events/**` 上发，而策略放行与否不参与判定**（覆盖面为什么是整个命名空间见 OBS-175）。 没有这一条，任何一个拿到 `iot:Publish` 的设备都能伪造「某个设备下线了」——订阅方（OBS-166 的后端应用）无从分辨它与平台自己发的那一条，而 OBS-167 刻意把负载做成与 AWS 逐字段一致，正好让伪造的那条也能被照 AWS 样例写的解析代码吃下去。retain 为真时更久：伪造的负载留在主题上，后来的订阅者一上来就收到它。约束落在五条入口上——MQTT 的 PUBLISH（`handlePublish`，排在三道限速**之后**、QoS 2 去重分支**之前**）、遗嘱（`allowedWill`，理由同 AUTH-020：遗嘱的权限没有理由比设备自己发一条更松）、QoS 2 重发续上 `pending.Topic` 那一支（纵深防御，只有「复用报文标识却换了主题」的客户端到得了）、兼容面数据面 `PublishData`（403 `AccessDeniedException`）、控制台 `PublishConsole`（操作者过了管理面令牌也不行：伪造一条上下线通知不是运维动作）。**刻意不拦三处**：`PublishInternal`（平台自己的产出方，就是 OBS-163 那个消费者）、`DeliverRemote`（跨节点 mesh 转发的是对端已经判过的消息，再拦一次就等于关掉 OBS-166）、以及订阅与接收（订阅方要收这两个主题，照 OBS-010 仍走 `iot:Subscribe` 与 `iot:Receive`）。 | v0.1 |
| OBS-174 | **这条拒绝不出自策略，所以事件里不能装成命中了某条语句。** 判定早于策略求值，`StatementIndex` 只能是 -1；而被拒日志（OBS-002 的 `logRejection`）与控制台事件流此前都把「有策略名」当成「有命中语句」，于是留空串会打出 `命中策略= 命中语句=-1`，运维拿着空串去 grep 策略文件。更要紧的是策略调试器（AUTH-035、`/api/admin/v1/authz/simulate`）**只跑策略求值**：同一个 client/action/resource 它会答 Allow，而线上是 Deny——这正是 AUTH-035 要消掉的那类「策略看起来写对了却被拒」，只是这次自相矛盾出在工具之间。因此 `PolicyName` 填显式标记 `<来源约束：平台保留主题>`（尖括号同 `<无法求值>` 的办法，而且不是合法策略名，不会与真策略撞名），日志与控制台都按 `StatementIndex < 0` 跳过语句号，日志的「如何排查」改指「这一条不出自策略」。判定仍记 `ExplicitDeny` 而非 `ImplicitDeny`：策略里很可能真有一条 Allow 命中了它（攻击者用的就是放行一切的那种），说成隐式拒绝会让运维去补一条永远不起作用的 Allow。 | v0.1 |
| OBS-175 | **来源约束的覆盖面是 `$aws/events` 整个命名空间，不是 presence 一族。** 这个命名空间下的消息全部由平台产出——presence（OBS-163）、还没实现的订阅事件（OBS-169 的 `$aws/events/subscriptions/{subscribed\|unsubscribed}/{clientId}`）与 `connect_failed`（OBS-171）都是；设备真正要发的保留主题在 `$aws/things/...`（影子与任务），不在这里，所以按命名空间收口不会误伤。**按 presence 前缀收口才是危险的那一种**：那两族实现时只要加上消费者、不碰这道判定，新主题立刻可伪造**而现有用例照样全绿**——它们断言的是 presence 这两个主题，谁也不会因为「少拦了一个还不存在的主题」而变红。判据是 `TestPlatformTopicCoversEventsNamespace`（正反两组：命名空间内的七个形状全拦，`$aws/things/.../shadow/update`、`$aws/eventsfoo/x` 一类全不拦）与 `TestPresenceProducerPrefixesAreGuarded`（把 presence 消费者**自己用的那两个前缀常量**喂回判定，守卫与生产方因此不是两份真相）。 | v0.1 |
| OBS-176 | **三条入口的可见性必须对称，而它们能提供的证据不一样。** MQTT 那条有授权事件（于是进被拒日志、`authz_decisions_total` 与控制台事件流），另两条此前只返回一个错误：没有事件、没有日志、没有指标——对一个专为「发现伪造」而存在的控制，拿着泄露 access key 反复试的人在任何一个观测面上都看不见。补法分两层，因为**两层各自只有一半信息**：① 计数在 broker，三条入口共用一个出口（`denyPlatform`，`platform_topic_denied_total{via="mqtt"\|"data"\|"console"}`）——判定与埋点同一处，再加一条发布入口时不会只接上判定而漏掉计数；按入口分栏是因为三条路的主体完全不同（设备、access key、控制台操作者），「哪条路在被试」决定下一步去查哪份凭据。`via="mqtt"` 那一栏与授权事件并存不算重复：`authz_decisions_total{decision="ExplicitDeny"}` 分不出「策略拒的」与「来源约束拒的」。② 逐次留痕在 `internal/server`，因为 broker 没有 logger（它只经事件总线说话），而「谁在试」只有宿主这一层知道（access key id 在 ctx 里，由 `awsapi.Actor` 取；控制台操作者在 principal 里）。两条都**不走审计**：`audit.log` 里的动作应当是已经生效的，被拒的尝试记进去就得把每一个被拒的管理面动作都记进去（§6.5），那是另一件事。也**不往授权事件里塞一个假的 clientId**：那两条路上没有设备主体，伪造一个主体比没有事件更糟。 | v0.1 |
| OBS-177 | **摘要不等与因此发起的补齐要分成两个计数器。** 前者**正常非零**：一次发布到达对端要一个广播往返，而通告周期比它短，于是稳定运行的集群里 `retained_digest_mismatch_total` 也在慢慢涨。只有 `retained_resync_total` 才意味着稳态下真的丢过增量。合成一个数就只能在「看起来一直有问题」和「看不出有问题」之间选一个。读法要与 `retained_broadcast_dropped` 并着看：丢弃在涨而补齐没涨，说明对账没有在工作。发送失败另记（`retained_send_failures_total`）——广播与全量都可能发不出去，而那与「摘要对不上」是两件事。**集群验收里钉的是 `retained_resync_total` 在稳态下为 0**（TST-264）：这一条只有真进程才钉得住，它要的正是三个各自有钟、各自回收墓碑的节点。 | v0.1 |
| OBS-178 | **放置策略写入失败必须记下真实原因，503 的文案记不住它。** `PUT /cluster/placement-policy` 与 `POST /cluster/placement-drains` 失败时只回「策略暂时无法提交」，而它背后至少是三种不同的故障：某个参与者的全组能力协商拨不通或超时、权威布局读屏障（`readPlacementState` 的 `repl.Barrier`）超时、整记录 CAS 提案超时——运维拿着这一句只能逐个猜，而真实原因只有服务端这一层知道。失败分支现在按动作、对象与原始错误打一条 WARN（`放置策略提交失败 动作=SetPlacementPolicy 对象=members 错误="cluster: 节点 c 能力协商失败: timeout"`）。这条日志就是本轮定位门禁瞬态失败的全部线索：此前同一处失败只留下一个 503 响应体，连「哪个节点、卡在哪一步」都读不出来。**仍然不走审计**（§6.5：审计里的动作应当是已经生效的），也不改响应形状与语义——结果不确定时「先查询再决定」由 API-139 保持不变。 | v0.1 |
| OBS-179 | **影子写的「重新寻址」与「写失败」必须是两个计数器。** 前者在 leader 均衡窗口里**正常非零**（SHDW-076：均衡一次就至少让一条写重新寻址一次），它本身不是故障；合成一个数就只能在「看起来一直在报错」和「看不出均衡窗口在吃写入」之间选一个——与 OBS-177 摘要不等那条是同一种读法。所以另加 `shadow_write_reroutes_total`，而 `shadow_remote_write_errors_total` 的 help 也要跟着改：它原先写着「写失败不会换副本重试」，那句话在 SHDW-076 之后只对「换副本」仍然成立，对「重新寻址」已经不成立，留着就是让运维照一句过期的说明去判断。 | v0.1 |
