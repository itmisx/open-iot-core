<div align="center">

# open-iot-core

**在自己的机器上运行一个兼容 AWS IoT Core 的设备接入与管理平台。**

MQTT broker、设备注册表、证书 PKI、Device Shadow、IoT Policy 授权、AWS 兼容 API
与 Web 控制台装在同一个静态二进制里。不需要 Redis、PostgreSQL 或回调服务。

[![license](https://img.shields.io/badge/license-Apache--2.0-blue?logo=apache&logoColor=white)](LICENSE) [![go](https://img.shields.io/badge/go-1.26-00ADD8?logo=go&logoColor=white)](go.mod) [![mqtt](https://img.shields.io/badge/MQTT-3.1.1%20%7C%205.0-6600cc?logo=mqtt&logoColor=white)](docs/capabilities.md) [![cluster](https://img.shields.io/badge/cluster-dragonboat-4c6ef5)](docs/capabilities.md) [![image](https://img.shields.io/badge/image-ghcr.io-2496ED?logo=docker&logoColor=white)](https://github.com/itmisx/open-iot-core/pkgs/container/open-iot-core) [![ci](https://img.shields.io/github/actions/workflow/status/itmisx/open-iot-core/ci.yml?branch=main&logo=githubactions&logoColor=white&label=ci)](https://github.com/itmisx/open-iot-core/actions/workflows/ci.yml)

**简体中文** · [English](README.en.md)

</div>

![open-iot-core 控制台总览：节点状态、事件统计与全部生效配额](docs/images/02-overview.png)

## 快速开始

用 Docker Compose 起一个单节点，不需要预先执行 `init`：

```bash
git clone https://github.com/itmisx/open-iot-core.git
cd open-iot-core/deploy/docker
docker compose up -d

# 打印登录控制台用的管理面令牌
docker compose exec openiotd openiotd admin token
```

控制台在 **<http://127.0.0.1:9090/>**，MQTT mTLS 端点在 `127.0.0.1:8883`，
数据存在 Docker volume 里。

从源码跑只需要 Go，不需要 Node：

```bash
go build -o openiotd ./cmd/openiotd
./openiotd init --data-dir ./data
./openiotd cert issue --data-dir ./data --thing dev-001 --policy device-scoped
./openiotd serve --data-dir ./data
```

设备侧继续用 AWS IoT Device SDK；`boto3` 和 `aws` CLI 把 `endpoint_url` 换成
`https://<节点地址>/api/aws` 即可。第一次连接返回 `NotAuthorized`、或者 SDK 报
`invalid character '<'`，见[连接排错](docs/troubleshooting.md)——这两种都不是故障。

## 它能做什么

- **单文件部署** —— 无 CGO，控制台经 `go:embed` 编进同一个二进制；单机与集群同一制品，
  覆盖 linux/amd64、linux/arm64、darwin/arm64。
- **沿用现有 SDK** —— AWS IoT Device SDK、`boto3`、`aws` CLI 只改 endpoint，客户端代码
  不用动。
- **完整的身份与授权** —— X.509 双向认证、SigV4、IoT Policy（含全部策略变量）；策略可以
  干跑，给出判定、命中语句与每个变量的求值结果。
- **设备注册表与 Device Shadow** —— Thing 与证书管理、经典与命名影子、逐叶子时间戳与
  版本冲突。
- **开源的集群能力** —— Apache-2.0，不是 BSL/SSPL。元数据、影子、持久会话与离线队列跨
  节点复制，成员变更不重启。
- **自带控制台与可观测性** —— 中英双语控制台、Prometheus 指标、OTLP 追踪、审计日志、
  设备时间线与上下线事件。
- **按规范实现** —— QoS 2、通配符订阅收 retained、DUP 标志等 AWS 未支持或偏离规范之处，
  本项目按 OASIS 规范实现。差异逐条列在[能力与兼容性](docs/capabilities.md)。

## 文档

| 要做的事 | 看哪里 |
| --- | --- |
| 部署单节点或三节点集群 | [`deploy/`](deploy/README.md)：[`docker/`](deploy/docker/) 一条命令，[`k8s/`](deploy/k8s/) 三节点 |
| 配置 CA、服务端证书与设备证书 | [证书配置](deploy/README.md#证书配置) |
| 把设备和 AWS SDK 接进来 | 控制台内的使用教程（标题栏右侧），正文在 [`docs/tutorial/`](docs/tutorial/) |
| 支持哪些能力、与 AWS 差在哪 | [能力与兼容性](docs/capabilities.md) |
| 连不上、调用失败 | [连接排错](docs/troubleshooting.md) |
| 生产部署前的已知边界 | [部署限制与验证范围](docs/limitations.md) |
| 参与开发、跑测试与门禁 | [开发指南](docs/development.md) |
| 为什么这样设计 | [`docs/prd/`](docs/prd/) 需求基线、[`CLAUDE.md`](CLAUDE.md) 工程约定 |

## 命令行

```
openiotd init          初始化数据目录、生成 CA 与服务端证书（--if-needed 可反复执行）
openiotd serve         启动节点
openiotd cert issue    签发设备证书并登记（节点在运行时经管理面，立即生效）
openiotd cert revoke   吊销设备证书（须节点在运行；--offline 只用于首次启动前）
openiotd awskey create 发放兼容面 access key（需节点在运行）
openiotd config print  打印四层叠加后的生效配置
openiotd config env    列出可用的环境变量
openiotd admin token   打印管理面令牌（--rotate 生成新的并替换）
openiotd version       打印版本
```

配置优先级：**默认值 < 配置文件 < 环境变量 < flags**。配置文件中的未知字段会让启动失败，
而不是被忽略；示例配置见 [`examples/openiotd.yaml`](examples/openiotd.yaml)。

> [!NOTE]
> `init` 初始化数据目录，`serve` 启动已有节点，**`serve` 不会自动初始化**：因 `data_dir`
> 填错而自动新建空集群，症状是「所有设备认证失败」，真实原因无从观察。单机 Compose 用
> 镜像的 `OPENIOTD_AUTO_INIT` 把这一步收成一条命令。

## 性能

单节点一对一 QoS 0 的零丢弃上限为 **22.5 万条/秒**，每连接内存 **2,315 字节**
（Apple M3 Pro，2026-11-28）。三节点集群、QoS 1、扇出、建连、影子各档的数字，测量机器、
阶梯与原始数据都在[吞吐基线](docs/baseline/throughput.md)，一条命令可复现：

```bash
RESULTS=docs/baseline/throughput make bench-e2e
```

## 项目状态与安全

当前是 **pre-1.0**：可以接入真实设备、签发与吊销证书、跨节点复制，但尚无公开的生产部署
案例，因此不作「production ready」声明。正式部署前请读
[部署限制与验证范围](docs/limitations.md)：集群故障期间的投递边界、保留消息的最终一致
窗口、吊销传播上界、以及 Kubernetes 清单验证到哪一步，都记在那里。

默认启用 TLS 与身份认证，管理 API 用 Bearer 令牌。数据目录包含 CA 私钥与访问密钥，
没有应用层加密——请限制目录与备份的访问权限，并按部署环境配置磁盘或卷加密，见
[安全配置](deploy/README.md#安全配置)。请勿在公开 issue 中披露漏洞细节。

## 许可与归属

**Apache License 2.0**（[LICENSE](LICENSE)），不采用 BSL、SSPL、ELv2 或其他
source-available 许可，集群能力不另行收费。贡献者协议用 **DCO** 而非 CLA，提交时附
`Signed-off-by` 行即可（`git commit -s`）。

运行时的直接依赖共三个，全部纯 Go：[`bbolt`](https://github.com/etcd-io/bbolt)（MIT，
本地存储引擎）、[`yaml/v3`](https://github.com/yaml/go-yaml)（Apache-2.0 与 MIT，解析
配置）、[`dragonboat/v4`](https://github.com/lni/dragonboat)（Apache-2.0，多节点共识）。
`dragonboat` 另带进若干间接依赖，许可可经 `go.mod` / `go.sum` 查验；控制台的运行时依赖
只有 `react` 与 `react-dom`。兼容面的 API 形状参考了 **botocore** 的 service model
(<https://github.com/boto/botocore>, Apache License 2.0, Copyright Amazon.com, Inc. or its
affiliates)；本项目不复制 AWS 文档原文，所有字段与行为的描述均自行撰写。

本项目与 Amazon Web Services 无隶属关系，未获其背书或赞助。「AWS」「Amazon Web Services」
「AWS IoT Core」是 Amazon.com, Inc. 或其关联公司的商标，在本项目中出现仅用于说明兼容性，
不作为项目名、域名或 logo 元素。对外表述请使用 **"AWS IoT Core–compatible API"**。
