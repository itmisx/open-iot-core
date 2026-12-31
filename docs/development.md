# 开发指南

## 架构概览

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

若干贯穿全局的约束：元数据写入的**唯一路径是 `meta.Store.Apply`**（冷层记录与热视图
改动随同一条复制日志提交）；埋点**集中于事件总线一处**，指标在采样闸门之前累加，不由
事件流推导；单机写入同样经一副本 raft 组，故单机与集群共用同一条代码路径。推导过程见
[`docs/prd/02-architecture.md`](prd/02-architecture.md)。

包结构与每个包的职责见 [`CLAUDE.md`](../CLAUDE.md) 第 3 节，那里同时列出了无法从代码
读出的实现约束（门禁强制的约定、易错点与判据）。

## 常用命令

```bash
make gate      # 合并门禁，必须全绿
make test-quick # 日常快档，跳过多节点集群用例
make test      # 全部用例，不带竞态检测与覆盖率
make console   # 修改 web/console/src/ 或 docs/tutorial/ 后必须执行
make sim       # 模拟深扫（改 broker 后手动跑，不在 CI）
make fuzz-long # 长时 fuzz（改 mqtt/authz/shadow 后手动跑，不在 CI）
make bench-e2e # 端到端基准（起真进程，单节点与集群各一组）
make help      # 全部目标
```

`make gate` = `fmt-check` `vet` `contract` `test-race` `cover-check` `cross` `fuzz-short`。
覆盖率门槛：`internal/mqtt`、`internal/authz`、`internal/shadow` 不低于 **95%**，整体不
低于 **85%**。

`internal/server` 与 `internal/cluster` 的用例只执行一遍，竞态检测与覆盖率同时采集，由 `test-race` 与
`cover-check` 共用；单独执行这两档时请写在同一条命令里：`make test-race cover-check`。
这些用例以多个进程并行执行，并发度按 CPU 核数选取，可用
`TEST_JOBS=1 make gate` 改为串行。在 macOS 上，用例数据放入临时内存盘，结束后自动卸载；
`TEST_RAMDISK=0` 改用磁盘。运行期间请勿让机器休眠或合盖，否则跨越休眠的用例会超时失败。

CI 执行同样的内容，但分到多台机器同时跑，最后由 `gate` 任务核对用例一条不少并判定覆盖率。

## 门禁之外的验证套件

门禁**仅依赖 Go 工具链**。依赖 Python、JDK、浏览器或网络的套件置于门禁之外，各自单独
执行：

| 套件 | 验证内容 | Make 目标 |
| --- | --- | --- |
| [`tests/device-sdk`](../tests/device-sdk/) | 真实 AWS IoT Device SDK 能否连接并收发 | — |
| [`tests/aws-sdk`](../tests/aws-sdk/) | 真实 `boto3` 与 `aws` CLI 的控制面与数据面对照 | — |
| [`tests/cluster`](../tests/cluster/) | 三个真实进程的集群验收：含强杀 leader、成员变更，以及**持久会话与离线队列跨三个节点** | `make cluster-test` |
| [`tests/console-e2e`](../tests/console-e2e/) | 控制台在真实 Chromium 中完整执行一轮，全程不得出现浏览器报错 | `make console-e2e` |
| `tests/examples` | 教程引用的三份 SDK 示例对临时节点实际执行 | `make examples-test` |
| [`tests/bench`](../tests/bench/) | 端到端基准：单节点与三节点集群各一组场景，结果与环境一并落盘 | `make bench-e2e` |

性能数字只记在[吞吐基线](baseline/throughput.md)一处，内存基线在
[`docs/baseline/memory.json`](baseline/memory.json)（实测高于记录值 10% 即门禁失败）。

## 贡献

- 贡献前请阅读 `docs/prd/` 中对应的章节：实现不得绕过其中定义的接口契约与行为边界。
- **变更行为须同时修改 PRD**（以「实现期补充」小节记录实现阶段方确定的决定）**与
  `docs/TODO.md`**。`[x]` 要求「已实现、有测试覆盖、门禁通过」三者同时成立。
- 需求 ID 一经分配不得重用；废弃时保留原行并标记状态。
- 提交用 DCO，附 `Signed-off-by` 行即可：`git commit -s -m "..."`。
