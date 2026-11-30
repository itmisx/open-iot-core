# 部署

先选部署方式，再确定设备连接的域名和 CA 来源。各部署页面都分别提供自动生成 CA 和自带 CA 的完整命令。

| 场景 | 部署方式 |
| --- | --- |
| 本地试用、单机服务 | [单节点 Compose](docker/) |
| 多节点部署 | [Kubernetes](k8s/) |

Kubernetes 的跨故障域部署尚需在目标环境验证，详见[部署限制](../docs/limitations.md)。

## 证书配置

### 默认：自动生成 CA

不需要准备证书。首次 `init` 生成一个自签 CA，直接签发服务端和设备证书。

先把设备实际连接的域名或 IP 写入配置：

```yaml
pki:
  server_hosts:
    - mqtt.example.com
    - 127.0.0.1
```

使用二进制时，初始化和启动使用同一份配置：

```bash
openiotd init --config ./openiotd.yaml
openiotd serve --config ./openiotd.yaml
```

单节点容器清单默认自动初始化，无需单独执行 `init`。

`server_hosts` 只在首次初始化那一次生效，改了配置不会重新签发已有证书。

域名变更时换的是**服务端证书**，不用换设备 CA、也不用删数据目录：按[独立配置服务端证书](#独立配置服务端证书)给一对新的 `cert_file` / `key_file`（可由公有 CA 签，也可用数据目录里的 `ca.pem` / `ca.key` 自己签一张）。

### 使用自己的 CA

准备 CA 证书和对应私钥，在**首次初始化前**配置：

```yaml
pki:
  ca_cert_file: /etc/openiotd/ca/ca.pem
  ca_key_file: /etc/openiotd/ca/ca.key
  server_hosts:
    - mqtt.example.com
```

然后按正常步骤执行 `init` 和 `serve`。open-iot-core 会使用这个 CA 自动签发证书，不会覆盖输入文件，也不会复制外部 CA 私钥到数据目录。运行期间仍需能读取这两个文件。

- `ca.pem` 必须只包含一张自签 CA 证书，不接受中间 CA 或多张证书组成的链。
- CA 必须有效且允许签发证书，私钥须与证书匹配。文件缺失或无效时会报错，不会改用自动生成的 CA。
- 私钥使用未加密 PEM，限制文件访问权限；目录及备份的加密由部署环境负责。

### 容器中的 CA 路径与权限

容器内配置路径与宿主路径不同。单节点 Compose 在 `docker-compose.yml` 中取消 CA 配置的注释并填写目录；
Kubernetes 使用准备脚本导入共享 CA。具体步骤：

- [单节点 Compose](docker/#配置与启动)
- [Kubernetes](k8s/#2-准备证书)

镜像以 UID/GID `10001:10001` 运行，必须能读取 CA 文件。Linux 上可以为专门的部署副本设置：

```bash
sudo chown -R "$(id -u):10001" /absolute/path/to/device-ca
sudo chmod 750 /absolute/path/to/device-ca
sudo chmod 640 /absolute/path/to/device-ca/ca.key
sudo chmod 644 /absolute/path/to/device-ca/ca.pem
```

这让当前用户保留管理权限，同时允许容器的 10001 组读取私钥；只对部署副本执行。Docker Desktop 的权限映射可能不同；
如果报 permission denied，先检查容器读取权限，不要把私钥改成所有人可读。

Compose 以只读目录持续挂载外部 CA；Kubernetes 的准备脚本则将
CA 及私钥导入 Secret，并分发到各 Pod 的 PVC。两者的备份位置不同。

环境变量 `OPENIOTD_CA_CERT_FILE`、`OPENIOTD_CA_KEY_FILE` 分别覆盖
`pki.ca_cert_file`、`pki.ca_key_file`，必须成对设置。Compose 文件中已提供这两个变量的配置。

### 独立配置服务端证书

服务端可以使用公有 CA 或其他 CA 签发的证书，与设备签发 CA 分开：

```yaml
listeners:
  mqtt_tls:
    cert_file: /etc/openiotd/tls/server-fullchain.pem
    key_file: /etc/openiotd/tls/server.key
```

`server-fullchain.pem` 应包含服务端证书及所需中间证书。设备用于验证服务器的 CA 必须信任这张服务端证书；此时不要直接把设备证书签发接口返回的 CA 当成服务端信任根。

### 生成的文件

| 文件 | 内容 |
| --- | --- |
| `pki/ca.pem` | 自签 CA 证书 |
| `pki/ca.key` | CA 签发私钥 |
| `pki/server.pem`、`pki/server.key` | 默认服务端证书及私钥 |

程序使用自带 CA 时，数据目录只保存 CA 公共证书副本和默认服务端证书、私钥。
Kubernetes 部署脚本会另行将 CA 私钥导入 Secret 和 PVC，详见其部署步骤。
设备签发命令导出 `<设备名>.pem`、`<设备名>.key`、`ca.pem` 三个文件。

`init --if-needed` 跳过完整有效的 PKI。缺失或损坏的 PKI 文件会报错，不会自动重建 CA。

## 数据与初始化

数据目录必须挂载持久卷，保存设备、策略、证书、会话、日志等状态。

`serve` 不会自动初始化。官方容器的 `OPENIOTD_AUTO_INIT=1` 会在启动前执行 `init --if-needed`，适合单节点首次部署；它不是 YAML 配置项。生产环境确认卷已初始化后，可以移除该变量，让挂载错误导致的空目录直接报错。

集群使用对应清单的初始化步骤，不要让每个节点分别自动生成设备 CA。

## 安全配置

默认启用 TLS 和身份认证。管理 API 使用 Bearer 令牌；未配置令牌时，`/api/admin/v1` 与 `/metrics` 不挂载。`/healthz` 和 `/readyz` 无需令牌，流量就绪探测使用 `/readyz`。

| 配置 | 用途 |
| --- | --- |
| `auth.acknowledge_insecure` | 确认启用无认证模式 `insecure-none`，此模式的 MQTT 端点仅允许绑定回环地址 |
| `listeners.admin.acknowledge_public_exposure` | 确认管理端口监听非回环地址 |
| `listeners.admin.acknowledge_plaintext_key_export` | 确认通过明文 HTTP 导出设备私钥 |

管理端口不要直接暴露到公网；远程访问应配置 HTTPS 和访问控制。容器内监听 `0.0.0.0`，宿主端口可只映射到 `127.0.0.1`。

CA 私钥、access key secret 和备份没有应用层加密。默认数据目录权限为 `0700`，私钥文件为 `0600`。需要静态加密时使用磁盘或存储卷加密；Kubernetes etcd 加密不会加密 PVC 中的数据。

旧的 `pki.passphrase_file` 已不支持，`OPENIOTD_CA_PASSPHRASE` 不再生效。`require_sni` 默认关闭，需要强制客户端发送 SNI 时显式开启。

## 设备证书签发

容器默认管理端口使用 HTTP，不允许返回设备私钥，直接运行 `cert issue` 会报 403。
下面为新设备 `sensor-01` 创建记录，在本机生成私钥，仅将 CSR 发给服务端。已有设备跳过创建记录的 PUT 请求。需要 OpenSSL、curl 和 jq；先按对应部署页面读取 `TOKEN`。
远程管理时将 `ADMIN_URL` 改为已配置的 HTTPS 地址。

```bash
export ADMIN_URL=http://127.0.0.1:9090
curl -fsS -X PUT -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"policyName":"device-scoped"}' "$ADMIN_URL/api/admin/v1/things/sensor-01"
mkdir -m 700 sensor-01
openssl req -new -newkey rsa:2048 -nodes \
  -keyout sensor-01/sensor-01.key -out sensor-01/sensor-01.csr \
  -subj '/CN=sensor-01'
chmod 600 sensor-01/sensor-01.key
jq -n --rawfile csr sensor-01/sensor-01.csr \
  '{thing:"sensor-01", policyName:"device-scoped", csr:$csr}' | \
  curl -fsS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    --data-binary @- "$ADMIN_URL/api/admin/v1/certificates/sign-csr" > sensor-01/result.json
jq -ejr '.certificatePem' sensor-01/result.json > sensor-01/sensor-01.pem
jq -ejr '.chainPem' sensor-01/result.json > sensor-01/ca.pem
openssl verify -CAfile sensor-01/ca.pem sensor-01/sensor-01.pem
```

`chainPem` 是 API 字段名，当前返回单张 CA 证书。连接时使用 `sensor-01.pem`、`sensor-01.key` 和 `ca.pem`。
如需由服务端生成设备私钥，须先配置管理面 HTTPS；前置代理终止 TLS 时，后端还需显式设置
`listeners.admin.acknowledge_plaintext_key_export: true`，并限制后端端口只允许代理访问。

## 日常操作

以下命令在容器内执行，也可通过 `docker compose exec openiotd` 或 `kubectl exec` 调用。使用自定义配置时补上相同的 `--config` 参数。

```bash
openiotd admin token
openiotd config print
openiotd cert revoke --fingerprint <指纹>
```

签发和吊销在节点运行时通过管理 API 生效。`cert revoke --offline` 仅用于从未启动过的节点，不能用于已运行节点的离线吊销。

`admin token --rotate` 修改本节点令牌，重启后生效。集群需同步各节点的令牌；Kubernetes 部署应更新 Secret 后滚动重启。

## 镜像、资源与备份

- 镜像为 `ghcr.io/itmisx/open-iot-core`，生产部署使用固定版本。Compose 可通过 `OPENIOTD_IMAGE` 选择镜像；Kubernetes 修改 StatefulSet 中的镜像。
- 默认连接配额为 500,000、每秒建连配额为 3,000。调整前根据实际 TLS、消息与会话负载验证容量，参考[配置示例](../examples/openiotd.yaml)和[性能基线](../docs/baseline/throughput.md)。
- 官方容器未设置 `GOMEMLIMIT` 时，以 cgroup 限制与物理内存的较小值的 75% 作为 Go 内存软限制。显式配置优先；裸二进制需自行设置。该值不是进程总内存上限。
- 备份数据目录；自带 CA 时还需备份或独立保管外部 CA 文件及配置。备份包含密钥，应限制访问并加密。具体步骤见[单节点](docker/)和[集群](k8s/)文档。
- `audit.log` 默认每份 32 MiB，保留 8 代。需要长期留存时采集到外部存储，并监控 `openiot_events_dropped_total{kind="audit"}`。

本地构建镜像：

```bash
docker build -f deploy/Dockerfile -t open-iot-core:dev .
```
