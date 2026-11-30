# 连接排错

第一次把设备或 AWS SDK 接进来时最常见的两类失败，以及真实原因在哪里看。

## 设备返回 `NotAuthorized`

`init` 生成的 `device-scoped` 策略仅放行一条前缀，按设备名收敛：

```
连接   clientId 必须等于设备名
发布   $aws/things/<设备名>/*
订阅   $aws/things/<设备名>/*
```

因此以下两种用法将被拒绝 —— **与 AWS 行为一致，并非故障**：

- `clientId` 填随机值（图形客户端默认如此）；
- 订阅 `sensors/temp` 这类平坦主题 —— 平坦主题无法按设备收敛，任何设备均可读写同一
  主题，策略变量因此失去意义。

真实原因记录在服务端日志的「连接被拒」/「授权被拒」行中，含动作、资源、判定、命中的
语句号与各策略变量的求值结果。也可以用控制台的**策略调试器**验证，无需接入真实设备。

需要自定义主题结构时，在策略里显式写出那条前缀，并尽量保留 `${iot:ClientId}` 一类
策略变量，使同一份策略仍能按设备收敛。全部策略变量见
[能力与兼容性](capabilities.md#能力矩阵)。

## `boto3` / `aws` CLI 报 `invalid character '<'`

`endpoint_url` **必须包含 `/api/aws` 前缀**。缺少该前缀时请求会落到控制台首页并返回
HTML，于是 SDK 在解析 JSON 时报 `invalid character '<'` —— 该信息不指向真实原因。

另外两点：

- region 须在节点的允许列表内（`aws_api.region`）；
- 凭据是 access key，由 `openiotd awskey create --role operator` 或控制台「访问控制」
  页签发，与控制台登录用的管理面令牌是两套独立凭据。

完整流程见控制台内的**使用教程**（标题栏右侧的全局动作组），正文在
[`docs/tutorial/`](tutorial/)。

## 证书、TLS 与端点

- 握手指标：`openiot_tls_handshakes_total{result=...}`、`tls_handshake_in_flight`、
  `tls_handshake_peak`、`tls_handshake_capacity`。握手失败的具体原因尚未写入日志。
- 换域名只需更新服务端证书，不必更换设备 CA；集群所有签发节点要共享同一套设备 CA。
  步骤见[证书配置](../deploy/README.md#证书配置)。
- `serve` 不会自动初始化数据目录。`data_dir` 填错时 `serve` 会以空集群启动，症状是
  「所有设备认证失败」，此时先用 `openiotd config print` 确认生效的 `data_dir`。

## 还是不行

生产部署前请先读[部署限制与验证范围](limitations.md)：集群故障期间的投递边界、保留
消息的最终一致窗口、吊销传播上界都记在那里，其中几项看起来像缺陷，实际是已知边界。
