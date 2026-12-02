# 能力与兼容性

本文记录 `open-iot-core` 支持哪些能力、与 AWS IoT Core 的行为差异，以及明确不提供
的部分。README 只给出定位与上手步骤，兼容性细节在这里。

> 含糊的兼容性声明比缺少功能更损伤可信度。下表**仅列出已实现、具备测试覆盖且门禁
> 为绿**的部分。

## 能力矩阵

| 域 | 内容 |
| --- | --- |
| 🔡&nbsp;**协&#8288;议** | MQTT 3.1.1 与 5.0 全功能；QoS 0/1/2；retained；遗嘱（含 Will Delay Interval）；会话过期；全部 MQTT 5 属性；共享订阅 `$share/` |
| 🔌&nbsp;**端&#8288;点** | 8883 mTLS（默认启用）；443 ALPN `x-amzn-mqtt-ca`；443 WSS `/mqtt` + SigV4（后两个默认关闭，不能绑同一个地址） |
| 🔐&nbsp;**认&#8288;证&#8288;授&#8288;权** | X.509 客户端证书；IoT Policy 含全部策略变量；SigV4（控制面 `iot`、数据面 `iotdata`、WebSocket `iotdevicegateway`） |
| 🪪&nbsp;**P&#8288;K&#8288;I** | 内嵌 CA 签发、CSR 签发、注册自有 CA、证书状态机、吊销后断开在用连接 |
| 👥&nbsp;**平&#8288;台** | Device Shadow（经典与命名，含逐叶子 metadata 时间戳与 409 版本冲突） |
| 📇&nbsp;**注&#8288;册&#8288;表** | Thing 增删改查；证书与设备关联；检索（默认关闭） |
| 🤝&nbsp;**兼&#8288;容&#8288;面** | `/api/aws` 下的控制面与数据面 action，将 `aws` CLI 与 `boto3` 指向本节点即可使用 |
| 🛠️&nbsp;**管&#8288;理&#8288;面** | `/api/admin/v1`：连接列举与踢出、SSE 事件流、策略干跑、设备时间线、影子读写、access key 发放、集群成员变更 |
| 🖥️&nbsp;**控&#8288;制&#8288;台** | 总览、设备、证书、连接、策略、事件流、影子、MQTT 测试客户端与旁观、访问控制、使用教程；中英双语；深浅双主题 |
| 📊&nbsp;**可&#8288;观&#8288;测&#8288;性** | Prometheus `/metrics`（自实现文本格式）；OTLP/HTTP JSON 追踪（默认关闭）；`audit.log`；`events.jsonl` 设备时间线；设备上下线事件 `$aws/events/presence/{connected\|disconnected}/{clientId}`（负载与 AWS 一致，含 `disconnectReason`） |
| 🌐&nbsp;**集&#8288;群** | 元数据经 dragonboat 多数派复制；消息跨节点 mesh；影子跨节点一致；**持久会话与离线队列经会话分区组复制**；保留消息经 mesh 广播最终一致并由摘要对账补齐；Admin 扇出；元数据成员变更不重启（新成员不承载数据面，见[部署限制](limitations.md)）；跨节点共享订阅组 |
| 🏗️&nbsp;**构&#8288;建** | 无 CGO；交叉编译 linux/amd64、linux/arm64、darwin/arm64；控制台经 `go:embed` 嵌入同一个二进制 |

## 与 AWS 刻意不同之处

移植时偏差集中之处，逐条列出。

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

### 含具体区域和账号的策略 ARN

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

## 明确不提供的能力

以下不列入任何版本的计划。

| 排除项 | 替代 |
| --- | --- |
| Greengrass 等边缘运行时 | 本项目的单二进制本身可作为边缘节点部署 |
| IoT Analytics / Events / SiteWise / TwinMaker / FleetWise | 各为独立产品，分析由自有系统承担 |
| IoT Wireless（LoRaWAN / Sidewalk） | 无 |
| Device Defender 的 ML 异常检测 | 指标接收端见能力矩阵的可观测性一行，检测由自有系统承担 |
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

## 相关文档

- 需求基线（含兼容性矩阵的权威定义）：[`docs/prd/04-compatibility.md`](prd/04-compatibility.md)
- 集群故障下的投递边界与验证范围：[部署限制与验证范围](limitations.md)
- 连接或调用失败时的排查：[连接排错](troubleshooting.md)
