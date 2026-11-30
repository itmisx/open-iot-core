<div align="center">

# open-iot-core

**在自己的基础设施上运行兼容 AWS IoT Core 的设备接入与管理平面。**

MQTT broker、设备注册、证书 PKI、Device Shadow、IoT Policy、AWS 兼容 API
与管理控制台装在同一个静态二进制中，不依赖 Redis、PostgreSQL 或回调服务。

[![license](https://img.shields.io/badge/license-Apache--2.0-blue?logo=apache&logoColor=white)](LICENSE) [![go](https://img.shields.io/badge/go-1.26-00ADD8?logo=go&logoColor=white)](go.mod) [![mqtt](https://img.shields.io/badge/MQTT-3.1.1%20%7C%205.0-6600cc?logo=mqtt&logoColor=white)](#-能力矩阵) [![cluster](https://img.shields.io/badge/cluster-dragonboat-4c6ef5)](#-架构) [![image](https://img.shields.io/badge/image-ghcr.io-2496ED?logo=docker&logoColor=white)](https://github.com/itmisx/open-iot-core/pkgs/container/open-iot-core) [![ci](https://img.shields.io/github/actions/workflow/status/itmisx/open-iot-core/ci.yml?branch=main&logo=githubactions&logoColor=white&label=ci)](https://github.com/itmisx/open-iot-core/actions/workflows/ci.yml)

**简体中文** · [English](README.en.md)

<sub>Apache-2.0 · 单机与集群同一制品 · linux/amd64、linux/arm64、darwin/arm64</sub>

</div>

![open-iot-core 运行概览：节点状态、事件统计与全部生效配额](docs/images/02-overview.png)

<p align="center"><sub>Web 控制台总览</sub></p>

## 为什么是 open-iot-core

| 场景 | 得到什么 |
| --- | --- |
| **从 AWS IoT Core 迁出** | 设备继续使用 AWS IoT Device SDK；`boto3` 与 `aws` CLI 只需改 endpoint |
| **内网、离线或数据不出境** | broker、身份、授权、影子和管理面全部本地运行，不回调云端服务 |
| **不想拼装一套 IoT 平台** | 一个进程内建 MQTT、PKI、注册表、策略、影子、审计、指标与控制台 |
| **需要开源集群能力** | Apache-2.0；元数据、影子、持久会话与离线队列可跨节点复制 |

### 可验证，而不只是一张功能清单

| 验证面 | 仓库内的判据 |
| --- | --- |
| **真实客户端兼容** | AWS IoT Device SDK、`boto3` 与 `aws` CLI 对临时节点实跑 |
| **集群故障恢复** | 三个真实进程，强杀 leader 后重新选举并继续写入；持久会话与离线队列跨节点恢复 |
| **协议与并发正确性** | race detector、确定性模拟、短时 fuzz；MQTT、授权、影子三个严格包覆盖率不低于 95% |
| **控制台可用性** | 真实 Chromium 执行 37 项流程，整轮不允许浏览器错误或未处理的 Promise rejection |
| **合并门禁** | 格式、静态分析、架构契约、race、覆盖率、交叉编译与 fuzz 统一由 `make gate` 执行 |
| **性能数据** | 吞吐、延迟、建连与每连接内存由 `make bench-e2e` 一条命令产出，脚本、环境记录与原始数据全部入库 |

> [!NOTE]
> 项目目前是 **pre-1.0**，可接入真实设备，但尚无公开生产部署案例。
> 这不是“production ready”声明；正式部署前请阅读[已知边界](#-已知边界)。

## 核心能力

| | |
| --- | --- |
| 📦 **单一二进制** | 无 CGO，控制台经 `go:embed` 编入同一文件。不依赖 Redis、PostgreSQL 或规则引擎侧车 |
| 🔌 **沿用既有 SDK** | `boto3`、`aws` CLI 与 AWS IoT Device SDK 将 endpoint 指向本节点即可使用，无需修改客户端代码 |
| 🔐 **默认即安全** | 强制 TLS、强制鉴权、视图陈旧时对新连接 fail-closed。不安全选项须经三道独立确认闸 |
| 📖 **标准优先** | QoS 2、`sensor/#` 匹配 `sensor`、通配符订阅收 retained、DUP 标志 —— 以上 AWS 未支持或偏离规范之处，本项目均按 OASIS 规范实现 |
| 🧩 **三个直接依赖** | `bbolt`、`yaml/v3`、`dragonboat`。控制台只有 `react` 与 `react-dom` |
| 🪪 **Apache-2.0** | 非 BSL / SSPL / ELv2；集群能力不额外收费 |
| 🔍 **授权可解释** | 策略干跑给出判定结果、命中语句下标、各策略变量的求值结果与放行建议，无需接入真实设备即可验证 |

## 快速开始

使用 Docker Compose 启动单节点，不需要预先执行 `init`：

```bash
git clone https://github.com/itmisx/open-iot-core.git
cd open-iot-core/deploy/standalone/compose
docker compose up -d

# 查看登录控制台所需的管理面令牌
docker compose exec openiotd openiotd admin token
```

控制台位于 **<http://127.0.0.1:9090/>**，MQTT mTLS 端点位于
`127.0.0.1:8883`。数据保存在 Docker volume 中。

从源码运行只需要 Go，不需要 Node：

```bash
go build -o openiotd ./cmd/openiotd
./openiotd init --data-dir ./data
./openiotd cert issue --data-dir ./data --thing dev-001 --policy device-scoped
./openiotd serve --data-dir ./data
```

完整的单机、集群、Docker 与 Kubernetes 路径见[部署](#-部署)。

<details>
<summary><b>🧯 首次连接的常见失败原因</b> —— 返回 <code>NotAuthorized</code> 时先查此处</summary>

<br>

`init` 生成的 `device-scoped` 策略仅放行一条前缀，按设备名收敛：

```
连接   clientId 必须等于设备名
发布   $aws/things/<设备名>/*
订阅   $aws/things/<设备名>/*
```

因此以下两种用法将被拒绝 —— **与 AWS 行为一致，并非故障**：

- `clientId` 填随机值（图形客户端默认如此）；
- 订阅 `sensors/temp` 这类平坦主题 —— 平坦主题无法按设备收敛，任何设备均可读写同一主题，策略变量因此失去意义。

真实原因记录在服务端日志的「连接被拒」/「授权被拒」行中（含动作、资源、判定、命中的语句号与各策略变量的求值结果），
亦可经控制台的**策略调试器**验证，无需接入真实设备。

</details>

<details>
<summary><b>🔧 将 <code>boto3</code> 与 <code>aws</code> CLI 指向本节点</b></summary>

<br>

`endpoint_url` **必须包含 `/api/aws` 前缀**。缺少该前缀时请求会落到控制台首页并返回 HTML，
报错为 `invalid character '<'` —— 该信息不指向真实原因。

region 须在节点的允许列表内；凭据为控制台「访问控制」页签发的 access key。
完整流程见控制台内的**使用教程**（标题栏右侧），正文在 `docs/tutorial/`。

</details>

### 使用含具体区域和账号的 AWS 策略

可直接使用 `arn:aws:iot:{region}:{account_id}:client/...`、`topic/...`
和 `topicfilter/...`，无需配置 `iot.region` 或 `iot.account`。
私有部署没有 AWS 区域和账号隔离，因此 **Allow 和 Deny 均忽略 ARN 的这两段**；
分区、服务、资源类型、资源路径、策略变量和条件仍按原规则校验。
例如默认配置下，`arn:aws:iot:ap-southeast-1:123456789012:client/device-001`
可以匹配 `device-001` 的连接资源。

这是与 AWS 授权语义的有意差异：不能依赖 region/account 隔离本地资源；
不同区域或账号下同路径的 Deny 同样生效，显式 Deny 仍优先。
`iot.region`、`iot.account` 保留用于本地 API 返回的资源 ARN，省略时使用默认值。
中国区策略的 `aws-cn` 分区仍需对应设置 `iot.partition`。
`aws_api.region` 独立用于 SigV4 验签，不受此变更影响。

格式依据：[AWS IoT Core action resources](https://docs.aws.amazon.com/iot/latest/developerguide/iot-action-resources.html)。

## 📐 架构

```mermaid
flowchart LR
  subgraph 客户端
    DEV["设备<br/>mTLS 8883 · ALPN 443 · WSS"]
    SDK["boto3 / aws CLI<br/>SigV4"]
    OPS["控制台 / Admin API"]
  end

  subgraph 单个 openiotd 进程
    direction TB
    BRK["broker<br/>连接与会话"] --> RTR["router<br/>订阅树与投递"]
    AUTHZ["authz<br/>IoT Policy 求值"]
    SHDW["shadow<br/>Device Shadow"]
    PKI["pki<br/>CA · 签发 · 吊销"]
    META["meta.Store.Apply<br/>元数据唯一写入口"]
    BUS["events<br/>单一事件源"]
  end

  RAFT["raft 复制组<br/>dragonboat"]
  PEER["其他节点<br/>mesh · 同一条 TLS"]

  DEV --> BRK
  SDK --> AUTHZ
  OPS --> AUTHZ
  BRK --> AUTHZ
  AUTHZ --> SHDW & PKI
  SHDW & PKI --> META
  META --> RAFT
  RTR <--> PEER
  RAFT <--> PEER
  BRK --> BUS
  BUS --> OUT["指标 · 事件流 · audit.log · 设备时间线"]
```

若干贯穿全局的约束：元数据写入的**唯一路径是 `meta.Store.Apply`**（冷层记录与热视图改动随同一条复制日志提交）；
埋点**集中于事件总线一处**，指标在采样闸门之前累加，不由事件流推导；单机写入同样经一副本 raft 组，
故单机与集群共用同一条代码路径。推导过程见 `docs/prd/02-architecture.md`。

## 📦 能力矩阵

> 含糊的兼容性声明比缺少功能更损伤可信度。下表**仅列出已实现、具备测试覆盖且门禁为绿**的部分。

| 域 | 内容 |
| --- | --- |
| 🔡 **协议** | MQTT 3.1.1 与 5.0 全功能；QoS 0/1/2；retained；遗嘱（含 Will Delay Interval）；会话过期；全部 MQTT 5 属性；共享订阅 `$share/` |
| 🔌 **端点** | 8883 mTLS（默认启用）；443 ALPN `x-amzn-mqtt-ca`；443 WSS `/mqtt` + SigV4（后两个默认关闭，不能绑同一个地址） |
| 🔐 **认证授权** | X.509 客户端证书；IoT Policy 含全部策略变量；SigV4（控制面 `iot`、数据面 `iotdata`、WebSocket `iotdevicegateway`） |
| 🪪 **PKI** | 内嵌 CA 签发、CSR 签发、注册自有 CA、证书状态机、吊销后断开在用连接 |
| 👥 **平台** | Device Shadow（经典与命名，含逐叶子 metadata 时间戳与 409 版本冲突） |
| 📇 **注册表** | Thing 增删改查；证书与设备关联；检索（默认关闭） |
| 🤝 **兼容面** | `/api/aws` 下的控制面与数据面 action，将 `aws` CLI 与 `boto3` 指向本节点即可使用 |
| 🛠️ **管理面** | `/api/admin/v1`：连接列举与踢出、SSE 事件流、策略干跑、设备时间线、影子读写、access key 发放、集群成员变更 |
| 🖥️ **控制台** | 总览、设备、证书、连接、策略、事件流、影子、MQTT 测试客户端与旁观、访问控制、使用教程；中英双语；深浅双主题 |
| 📊 **可观测性** | Prometheus `/metrics`（自实现文本格式）；OTLP/HTTP JSON 追踪（默认关闭）；`audit.log`；`events.jsonl` 设备时间线；设备上下线事件 `$aws/events/presence/{connected\|disconnected}/{clientId}`（负载与 AWS 一致，含 `disconnectReason`） |
| 🌐 **集群** | 元数据经 dragonboat 多数派复制；消息跨节点 mesh；影子跨节点一致；**持久会话与离线队列经会话分区组复制**；保留消息经 mesh 广播最终一致；Admin 扇出；成员变更不重启；跨节点共享订阅组 |
| 🏗️ **构建** | 无 CGO；交叉编译 linux/amd64、linux/arm64、darwin/arm64；控制台经 `go:embed` 嵌入同一个二进制 |

<details>
<summary><b>⚖️ 与 AWS 刻意不同之处</b> —— 移植时偏差集中之处，逐条列出</summary>

<br>

| 项 | AWS 行为 | 本项目行为 |
| --- | --- | --- |
| QoS 2 | 不支持，请求 QoS 2 时不回 PUBACK/SUBACK | 完整实现 PUBREC/PUBREL/PUBCOMP |
| `sensor/#` 是否匹配 `sensor` | 不匹配（违反 MQTT 规范对 `#` 匹配父层级的要求） | 按 OASIS 规范匹配 |
| 通配符订阅接收 retained | 不支持，须精确匹配主题 | 按规范投递 |
| DUP 标志 | 不支持，重投可能换 packet ID 且不置 DUP | 按规范置 DUP 并保持 packet ID |
| MQTT 5 server redirect `0x9C`/`0x9D` | 不支持 | 支持。这是集群再均衡与滚动升级唯一优雅的手段 |
| 吊销后断开在用连接 | 不保证立即断开 | 断开，**上界是 `max_view_staleness`** |
| 消息顺序 | 不保证消息与 ACK 顺序 | 同一发布者到同一主题在单节点内保序；跨节点保批内有序 |
| 策略干跑与解释 | 无，只能事后翻日志 | 给出判定结果、命中语句下标、每个策略变量的求值结果与放行建议 |
| `DescribeEndpoint` | 返回 ATS 域名 | 返回本节点配置的端点；`endpointType` 接受但语义本地化 |
| 配额默认值 | 云厂商的商业分层 | 默认值对齐 AWS 以保证行为可预期 |
| 证书与设备的关联 | 多对多 | **一对一**，`AttachThingPrincipal` 覆盖原绑定。鉴权路径要用它解析 `${iot:Connection.Thing.ThingName}`，而策略变量只能有一个值 |

</details>

<details>
<summary><b>🚫 明确不提供的能力</b> —— 不列入任何版本的计划</summary>

<br>

| 排除项 | 替代 |
| --- | --- |
| Greengrass 等边缘运行时 | 本项目的单二进制本身可作为边缘节点部署 |
| IoT Analytics / Events / SiteWise / TwinMaker / FleetWise | 各为独立产品，分析由自有系统承担 |
| IoT Wireless（LoRaWAN / Sidewalk） | 无 |
| Device Defender 的 ML 异常检测 | 指标接收端见可观测性一节，检测由自有系统承担 |
| Secure Tunneling | `$aws/things/<设备名>/tunnels/notify` 按普通主题路由，不报错也不做任何隧道语义 |
| Device Location | 无 |
| Device Advisor / Fleet Hub | Fleet Hub 的能力由本项目控制台覆盖 |
| SiteWise 资产模型主题 | 无 |
| Cognito、完整 IAM、STS | 只兼容 SigV4 验签，身份体系是本地 IAM-lite |
| AWS 生态规则 action（lambda、dynamodb、kinesis、firehose、sns、sqs、step-functions、timestream、opensearch、cloudwatch、iot-analytics、iot-events、iot-sitewise、salesforce、location） | 不提供这些 action |
| Commands（`$aws/commands/...`） | 不实现 |
| CloudTrail、Resource Groups、标签计费 API | 本地结构化审计日志 |
| MQTT 以外的设备协议网关（CoAP、LwM2M、MQTT-SN、STOMP） | 不提供。AWS IoT Core 本身亦仅支持 MQTT 与 HTTPS |
| MQTT over QUIC | 非标准扩展。节点间传输可用，不对设备开放 |
| 桥接到其他 MQTT broker | 不作为核心功能提供 |
| 单节点连接密度对标 EMQX | 规划 10–50 万连接/节点，更大规模依赖横向扩展与 TLS 终结外移 |

</details>

## 📊 基准测试

一台 **Apple M3 Pro（11 核 / 36 GiB / macOS 26.3 / go1.24.4）** 上实测，脚本、
逐轮原始数据与环境记录都在仓库里（2026-11-28 重测）。消息面、建连非持久与每连接
内存由一条命令产出：

```bash
RESULTS=docs/baseline/throughput make bench-e2e
```

**持久建连与影子那两行走共识，要压到足够并发才量得出来**，由两个归因脚本按阶梯
产出（`tests/bench/connect-stage-ab.sh`、`tests/bench/shadow-attribution.sh`，各跑
三轮取中位数，一次调用一个全新集群）；零丢弃上限的最高几级也要在默认阶梯之外
补级——命令与原始数据逐级标在结果页上。

| 场景 | 单节点（独占整机） | 三节点集群（同机三进程，**合计**） |
| --- | --- | --- |
| **一对一 QoS 0，零丢弃上限** | **225,005 条/秒**，p50 1.30 ms，p99 6.84 ms | 同节点 **150,004**（下界），p50 0.14 ms，p99 1.30 ms<br>跨节点 **130,002**（下界），p50 0.80 ms，p99 2.46 ms |
| **一对一 QoS 1**（在途 16，**clean session**） | 压 10 万 → **99,997 条/秒**，零丢弃，p50 0.38 ms，p99 15.68 ms | 跨节点压 4 万 → **40,000**，零丢弃，p50 0.51 ms |
| **一对一 QoS 1，持久订阅者**（在途 16） | **2,870 条/秒**（两轮十级中位，offered 6 千–2 万全部量到同一个数），零丢弃，p50 552 ms | 同节点 **1,206 条/秒**（400 个持久订阅者），零丢弃，p50 4.5 s ⁕ |
| **扇出**（1 → 1000 订阅者 × 100 条/秒） | **100,007 条/秒**，p50 1.92 ms，p99 6.84 ms | 跨节点 **100,000**，p50 2.46 ms，p99 7.18 ms |
| **建连，非持久会话**（并发 256） | **24,911 条/秒**，12,000 条并存，p50 7.0 ms | **23,185 条/秒**，6,000 条并存，p50 10.4 ms |
| **建连，持久会话** | 同上（单机不进共识） | **10,461 条/秒**（并发 2048、6,000 条并存、4 分片），p50 153–159 ms，p99 255–309 ms |
| **每连接内存** | **2,315 字节**（12,000 条并存时的堆增量 ÷ 条数） | — |
| **影子更新**（经复制日志） | **13,392 条/秒**（并发 800），p50 55.8 ms，p99 100.2 ms | **16,652 条/秒**（并发 3200，4 分片），p50 179.9 ms，p99 265.7 ms |

**五条前提**：压测器与被测进程同机；走明文端点（不含 TLS 握手）；认证
`insecure-none` 而**授权照常逐条求值**；与吞吐有关的配额已解除；**消息面各栏
的订阅者除标注「持久订阅者」的那一行之外一律是 clean session**。少一条这组数
就会被当成默认配置下的能力。

最后那一条是 2026-11-29 补上的，而它改变的不是精度而是适用范围：clean session
的投递路径上**零会话写入**，而持久订阅者每条出站 QoS 1 要两次会话存储写入
（发出之前的检查点、收到 PUBACK 之后）。两者差 35 倍，所以**要可靠投递的部署
不能拿上面那一行去规划**。

读表须知：

- **⁕ 持久订阅者那两格的精度低于同表其余行**：它们不是与其余行同一轮产出的，
  机器也不静（`loadAvg1m` 5.01 与 6.78，而其余行那一轮是 1.65）。单节点那一格
  能说明量级，靠的是「两轮十级落在 4% 以内、offered 加到 3.3 倍量到的还是同一
  个数」。
- **集群那一格必须连订阅者数一起读。** 它不是节点的上限，而是
  **每个持久订阅者每秒约 3 条**：100 个订阅者量到 292 条/秒、400 个量到 1,206
  条/秒，4 倍订阅者换来 4.1 倍吞吐而每订阅者的速率一个数量级都没动。原因是
  投递路径全程持连接的 delivery 锁、而会话写入就在锁里面，所以一条连接同时
  只有一次写入在途——供给因此恒等于订阅者数。MQTT-162 去掉了确认侧那次冗余
  写入（写入/消息 1.14 → 1.01，吞吐 +9~12%），但**每条消息仍有一半耗时不在
  会话写入上、尚未归因**。分段数据、剩下的两个杠杆、以及「调小 RTT 试过无效」
  都记在 [吞吐基线](docs/baseline/throughput.md) 的「集群侧：每订阅者约 3 条/秒」。
- **零丢弃上限是沿速率阶梯量出来的**：逐级加压直到投递跟不上，所以它是上限而
  不是「我们压了多少」。集群那两档标着**下界**——再往上的每一级都有订阅者被
  断开（出站队列满时 broker 按设计断开慢订阅者），而带错误的级量到的是「订阅者
  死得多快」，不是吞吐，所以不登。
- **集群那一列是三节点合计**，不要和单节点相除，也不要拿 15 万去减 22.5 万算
  「集群的代价」：同节点走的是与单节点同一条路径（复制层不在消息热路径上），
  它停在 15 万是因为这一轮只压到那里。这一档到顶的是**这台机器**，不是节点。
- **建连那几栏是 3 轮中位数**：单节点区间 24,013–35,913，集群非持久
  21,951–23,202，集群持久 10,380–10,619。前两者的轮间离散很大，单轮数字不可用
  于比较——单节点这一轮的中位数低于上一轮的 33,321，而两个区间大面积重叠，
  所以它不构成变化。
- **这组数对机器是否空闲极其敏感。** 同一份代码在 `loadAvg1m` 4.04 时连基础档
  10 万都丢 9%、建连掉到 22,116 条/秒；表里这一轮是 1.65。两轮对不上时第一个
  要看的是 `env.json` 的 `loadAvg1m`，不是代码。
- **走共识的那两栏要压到足够并发才量得出来。** 持久建连与影子都随并发上升：持久
  建连并发 256 只有约 1,156 条/秒，512 是 1,922，2048 才到一万条以上——**低并发
  量出的数是被压测器限住的，不是服务端的上限**。表里这两栏给的是并发写在括号里
  的那一档。
- **影子那一栏集群高于单节点**，不要按「集群总比单机慢」去读。它也需要足够
  并发：单节点在并发 800 到顶（1600 时吞吐不变而 p50 翻倍），三节点 4 分片在
  并发 3200 到顶（6400 时下降）。集群部署须启用 `shadow_shards`——`deploy/cluster`
  的 compose 与 k8s 清单已配 4 分片；不启用时影子写走单条元数据日志，本机量到
  的高点是 337 条/秒（2026-11-23 那一轮，本轮未重测这一档）。控制面写入（影子、
  建设备、签证书）走复制日志，设备数据面不在上面。

全部阶梯级、原始 JSONL 与测量协议见
[`docs/baseline/throughput.md`](docs/baseline/throughput.md)。

## 🚨 已知边界

> [!WARNING]
> 以下不是待办事项，而是**当前部署即会面对的既有约束**。

**数据与一致性**

- **持久会话的确认边界推进到「存储接受」**。订阅在 SUBACK 之前落盘，出站
  QoS 1/2 在发出之前落盘，在线积压与离线队列的领取是一个事务。**但确认边界
  只覆盖本连接自己的会话状态**：订阅者侧投不出去（它的队列满、它已换节点、
  它的存储故障）不回传给发布者，因为同一次扇出里其余订阅者已经收到了，断开
  发布者只会让一个订阅者的问题变成全网重连。跨节点转发仍是按对端异步合批。
  升级方式与仍然保留的边界见 [MQTT 可靠性说明](docs/mqtt-reliability.md)。

- **节点挂着期间，发给它上面那些离线设备的消息不再入队**。会话与离线队列本身是跨节点复制的（2026-11-20），节点故障不丢；但入队要求本地路由表里有那个订阅，而订阅只留在设备上次接入的那个节点上。那个节点恢复、或设备换节点重连之后恢复正常（MQTT-128、CLU-111）。
- **保留消息的跨节点同步是最终一致的**。经 mesh 广播而不进共识（2026-11-19），生效窗口是一次广播：A 写完、B 上的订阅者在广播到达前订阅，收到的是旧值或空。广播丢了且该主题此后不再发布时，那个节点会一直缺这一条（看 `retained_broadcast_dropped` 指标）。
- **跨节点的读写可见性是一次复制往返**。跟随者在提交之后异步应用。
- **上下线事件（presence）跨节点只对通配符订阅成立**。`$aws/events/presence/...` 由**设备接入的那个节点**产出，经兴趣通告加 mesh 转发到有通配符订阅的节点；而**精确订阅**（`$aws/events/presence/connected/<某台设备>`）不进兴趣表，只收得到本节点的设备——这是「设备只订自己的主题、后端才用通配符」那条性能取舍的代价（ARCH-017）。后端应用请订阅 `$aws/events/presence/+/+` 一类的通配符。生效窗口是一次转发，不是零。**节点关闭或被硬杀时不会补发 `disconnected`**（关闭时断开事件产出于后台协程停止之后），所以在线表不能只由这两条事件配对维护，仍须有超时或心跳判定——AWS 也把 lifecycle events 定为可能丢失、可能乱序。
- **同一 clientId 的跨节点互斥是最终一致的**，窗口是一次 mesh 往返，不是零窗口。严格的零窗口需在连接路径上等待一次共识，而该路径不允许等待网络。

**可用性**

- **吊销的传播上界等于 `max_view_staleness`**（默认 30 秒；单机为 0），不是「立即」。超过该阈值未追平的节点对**新连接** fail-closed，已建立的连接不被断开。
- **丢失多数派时无法签发、无法吊销**。这是内嵌共识的固有取舍。设备的连接、订阅、收发不受影响，直至触及上述陈旧度阈值。
- **多数派是 `成员数/2+1`**。三节点可容忍一个节点故障；四节点同样仅容忍一个，扩至偶数不提升容错能力；容忍两个节点同时故障需五个节点。

**实现落后于基线**

- **`aws_strict` 尚无配置入口**。「与 AWS 刻意不同」一节所列偏差目前无法退化回 AWS 行为（PRD `CMP-002`、`CMP-003` 要求可退化，实现尚未跟进）。
- **TLS 握手失败有指标、没有日志**。`openiot_tls_handshakes_total{result=...}` 与 `tls_handshake_in_flight` / `tls_handshake_peak` / `tls_handshake_capacity` 已经能区分成功、恢复、失败与被限流，但失败的**具体原因**（证书不是本 CA 签发、ALPN 不匹配、缺少 SNI、握手超时）仍不落日志，排一次故障只能看到计数在涨（PRD `OBS-021` 的另一半）。MQTT 层的连接拒绝与授权拒绝**有**日志记录。

**验证范围**

- **吞吐与延迟不作为合并门禁**（耗时随机器变化）。公开基线见上面的[基准测试](#-基准测试)一节：一台笔记本上一条命令可复现，原始数据入库。含 TLS 握手的建连与十万级连接密度另有单独的实测记录（`docs/baseline/throughput/connect-mtls.jsonl`、`connect-linux-docker.jsonl`，后者在 Docker Linux 里压到过 20 万条并存），两者都不是主结果表的一部分。**跨机器仍然没有测过**——本仓库没有多机环境，所以凡是「N 台机器能跑多少」的说法都是推断，不发布数字。
- **Kubernetes 清单只在单节点集群上验证过**（Docker Desktop，v1.34.1）：证书与 Secret、PVC 权限、各 Pod 取用自身的复制证书、三节点选举、跟随者写入转发、强杀 leader 后的故障转移、**删掉任意一个 Pod 后它以「重启次数 0」自行恢复**、以及**持久会话与离线队列跨 Pod（含先删掉入队的那个 Pod）**均已验证通过；而**跨故障域部分尚未验证** —— 单节点集群须移除反亲和约束方可运行。详见 [`deploy/cluster/k8s/README.md`](deploy/cluster/k8s/README.md)，那里也记了上一轮写错的那条结论与它暴露的两个缺陷。

## 💻 命令行

```
openiotd init          初始化数据目录、生成 CA 与服务端证书（--if-needed 可反复执行）
openiotd serve         启动节点
openiotd cert issue    签发设备证书并登记（节点在运行时经管理面，立即生效）
openiotd cert revoke   吊销设备证书（须节点在运行；--offline 只用于首次启动前）
openiotd config print  打印四层叠加后的生效配置
openiotd config env    列出可用的环境变量
openiotd admin token   打印管理面令牌（--rotate 生成新的并替换）
openiotd version       打印版本
```

配置优先级：**默认值 < 配置文件 < 环境变量 < flags**。配置文件中的未知字段
将导致启动失败，而非被忽略。示例配置在 [`examples/openiotd.yaml`](examples/openiotd.yaml)。

> [!NOTE]
> `init` 与 `serve` 是两个步骤，**`serve` 不会自动初始化目录**：因 `data_dir` 填写
> 错误而自动新建空集群的 `serve`，其症状为「所有设备认证失败」，而真实原因无从观察。
> 四份部署清单中的 init 均为编排的前置步骤并带 `--if-needed`，故使用编排时仍是
> 一条命令完成。

## 🐳 部署

`deploy/` 按「单节点 / 集群」分两层，每份均写明提供与**不提供**的内容：

| 清单 | 说明 |
| --- | --- |
| [`standalone/compose/`](deploy/standalone/compose/) | 单节点，`docker compose up -d` 一条命令 |
| [`standalone/docker/`](deploy/standalone/docker/) | 单节点，裸 docker 命令，便于嵌入既有脚本 |
| [`cluster/compose/`](deploy/cluster/compose/) | 单机三节点，用于验证集群行为，**不是**高可用 |
| [`cluster/k8s/`](deploy/cluster/k8s/) | 跨机三节点，**仅在单节点集群上验证过**（跨故障域部分未验证） |

镜像 `ghcr.io/itmisx/open-iot-core`，由打 tag 触发的流水线构建推送，覆盖
linux/amd64 与 linux/arm64，以非 root 运行。本地构建 `make image`。

> [!CAUTION]
> 部署前请先阅读 [`deploy/README.md`](deploy/README.md) 的「开始之前定一件事」：
> **`pki.server_hosts`** 事后变更须重新初始化，而重新初始化
> 等同于更换整条信任链 —— 已签发的设备证书全部作废。集群另有两项硬性约束
> （复制链独立于设备 CA、三节点共用同一套设备 CA）在
> [`deploy/cluster/README.md`](deploy/cluster/README.md)。

## 🔒 安全

**默认配置是安全配置**：强制 TLS、强制鉴权、视图陈旧时对新连接 fail-closed。
不安全的选项必须显式开启，且分为三道**独立**的确认闸，不合并为单一开关 ——
合并后，三项互不相关的风险将由一次确认同时生效：

| 开关 | 确认的是什么 |
| --- | --- |
| `auth.acknowledge_insecure` | 接受完全不认证（`auth.mode: insecure-none`）。该模式下 MQTT 端点绑非回环地址会拒绝启动 |
| `listeners.admin.acknowledge_public_exposure` | 接受将管理面暴露至网络，即便已配置令牌 |
| `listeners.admin.acknowledge_plaintext_key_export` | 接受签发接口经明文 HTTP 回传设备私钥 |

管理面一律要求 Bearer 令牌，不提供「无鉴权」选项。未配置令牌时整个
`/api/admin/v1` 与 `/metrics` **不挂载** —— 请求返回 404，而非一个会响应 401
的版本，后者相当于向攻击者确认此处存在管理面。`/healthz` 与 `/readyz` 始终可用
且不需要令牌。

**数据目录没有应用层加密**：签发 CA 私钥与兼容面 access key 的 secret 均以明文
存放，保护仅为目录 `0700` 与文件 `0600`（`AUTH-092` —— 为简化部署而刻意去掉了
CA 口令）。因此数据目录及其任意一份备份的泄露，等同于泄露整条信任链的签发能力
与全部 access key。需要静态加密请在**卷那一层**实施（dm-crypt、云盘加密、
k8s 的 etcd 静态加密）。

**一处已知的不对称**：`require_sni` 默认为 `false`，而 PRD（`NET-013`、`NFR-040`）
要求默认拒绝缺少 SNI 的连接。自建环境常无 SNI，但默认值与宽松开关当前为同一取值 ——
此为实现与基线的偏差，而非有意的取舍。

🔏 漏洞报告流程与响应时限见 [SECURITY.md](SECURITY.md)。**请勿在公开 issue 中描述漏洞细节。**

## 📚 文档

| 位置 | 说明 |
| --- | --- |
| [`docs/prd/`](docs/prd/) | **需求基线**，18 份需求文档加一份 README 索引，每条需求有稳定 ID。与代码冲突时，代码是缺陷 |
| [`docs/TODO.md`](docs/TODO.md) | 进度对账表，记录「已实现到何处」，不定义「应实现什么」 |
| [`docs/tutorial/`](docs/tutorial/) | 控制台内使用教程的正文（中英两棵树） |
| [`deploy/README.md`](deploy/README.md) | 部署前必读 |
| [`docs/baseline/`](docs/baseline/) | 公开的基线数据：内存（门禁比对）与端到端吞吐（不进门禁） |
| [`CLAUDE.md`](CLAUDE.md) | 在本仓库工作的交接说明 |

## 🧪 开发

```bash
make gate      # 合并门禁，必须全绿
make test      # 快速回归
make console   # 修改 web/console/src/ 或 docs/tutorial/ 后必须执行
make sim       # 模拟深扫（改 broker 后手动跑，不在 CI）
make fuzz-long # 长时 fuzz（改 mqtt/authz/shadow 后手动跑，不在 CI）
make bench-e2e # 端到端基准（起真进程，单节点与集群各一组）
make help      # 全部目标
```

`make gate` = `fmt-check` `vet` `contract` `test-race` `cover-check` `cross` `fuzz-short`。
覆盖率门槛：`internal/mqtt`、`internal/authz`、`internal/shadow` 不低于 **95%**，
整体不低于 **85%**。

门禁**仅依赖 Go 工具链**。依赖 Python、JDK、浏览器或网络的套件置于门禁之外，各自单独执行：

| 套件 | 验证内容 | Make 目标 |
| --- | --- | --- |
| [`tests/device-sdk`](tests/device-sdk/) | 真实 AWS IoT Device SDK 能否连接并收发 | — |
| [`tests/aws-sdk`](tests/aws-sdk/) | 真实 `boto3` 与 `aws` CLI 的控制面与数据面对照 | — |
| [`tests/cluster`](tests/cluster/) | 三个真实进程的集群验收：含强杀 leader、成员变更，以及**持久会话与离线队列跨三个节点** | `make cluster-test` |
| [`tests/console-e2e`](tests/console-e2e/) | 控制台在真实 Chromium 中完整执行一轮，全程不得出现浏览器报错 | `make console-e2e` |
| `tests/examples` | 教程引用的三份 SDK 示例对临时节点实际执行 | `make examples-test` |
| [`tests/bench`](tests/bench/) | 端到端基准：单节点与三节点集群各一组场景，结果与环境一并落盘 | `make bench-e2e` |

贡献前请阅读 `docs/prd/` 中对应的章节：实现不得绕过其中定义的接口契约与行为边界。
**变更行为须同时修改 PRD**（以「实现期补充」小节记录实现阶段方确定的决定）**与 `docs/TODO.md`**。

## 📄 许可与归属

本项目采用 **Apache License 2.0**，全文见 [LICENSE](LICENSE)。
不采用 BSL、SSPL、ELv2 或其他 source-available 许可，集群能力不另行收费。

贡献者协议采用 **DCO**（Developer Certificate of Origin），不采用 CLA。
提交时附 `Signed-off-by` 行即可：

```bash
git commit -s -m "..."
```

### 第三方

运行时的直接依赖共三个，全部纯 Go、不引入 CGO：

| 依赖 | 用途 | 许可 |
| --- | --- | --- |
| [`go.etcd.io/bbolt`](https://github.com/etcd-io/bbolt) | 本地存储引擎（元数据冷层、会话、保留消息、影子） | MIT |
| [`go.yaml.in/yaml/v3`](https://github.com/yaml/go-yaml) | 解析配置文件 | Apache-2.0 与 MIT |
| [`github.com/lni/dragonboat/v4`](https://github.com/lni/dragonboat) | 多节点共识 | Apache-2.0 |

`dragonboat` 另带进若干间接依赖（其日志存储 Pebble 与相关库），其许可可经
`go.mod` / `go.sum` 查验。控制台的运行时依赖只有 `react` 与 `react-dom`。

兼容面的 API 形状参考了 **botocore** 的 service model
(<https://github.com/boto/botocore>,Apache License 2.0,Copyright Amazon.com,
Inc. or its affiliates)。本项目不复制 AWS 文档原文；所有字段与行为的描述文字均自行撰写。

### 商标

本项目与 Amazon Web Services 无隶属关系，未获其背书或赞助。
「AWS」「Amazon Web Services」「AWS IoT Core」是 Amazon.com, Inc. 或其关联公司的商标；
在本项目中出现仅用于说明兼容性，不作为项目名、域名或 logo 元素。
对外表述请使用 **"AWS IoT Core–compatible API"**。
