# 部署

```
standalone/   单节点。掉了就停服
  docker/       裸 docker 命令
  compose/      docker compose（同一个部署，少记几个参数）
cluster/      三节点，元数据经 raft 多数派复制
  compose/      一台机器上三个容器 —— 验集群行为用，不是高可用
  k8s/          跨机三节点 —— 真正的高可用
Dockerfile    镜像构建，四种方式共用
```

| 要什么 | 用哪个 |
| --- | --- |
| 试用、边缘站点、小规模生产 | [`standalone/compose/`](standalone/compose/) |
| 嵌进已有的脚本或编排 | [`standalone/docker/`](standalone/docker/) |
| 想在本机看集群怎么复制、怎么失效 | [`cluster/compose/`](cluster/compose/) |
| 生产高可用 | [`cluster/k8s/`](cluster/k8s/) |

## 开始之前定一件事

它**第一次就要定对**，事后改要重新初始化，而重新初始化等于换掉整条
信任链——已签发的设备证书全部作废。其余配置随时能改。

### 设备用什么名字连进来（`pki.server_hosts`）

它决定 broker 服务端证书的 SAN，`init` 时签一次，之后改配置**不会重签**。
漏写的表现是设备握手时报主机名不匹配，而服务端只看到一次失败的握手
（握手失败有指标，具体原因尚未写入日志，见[诊断限制](../docs/limitations.md#兼容性与诊断)）。
域名、k8s Service 名、NodePort 的主机名——设备会用到的都写进去。

## 安全配置

默认启用 TLS 和身份认证。视图陈旧超过配置阈值时，节点拒绝新连接。
以下选项分别控制无认证接入、管理面网络暴露和明文私钥导出，需要独立确认：

| 开关 | 用途 |
| --- | --- |
| `auth.acknowledge_insecure` | 允许 `auth.mode: insecure-none`；该模式下 MQTT 端点绑定非回环地址会拒绝启动 |
| `listeners.admin.acknowledge_public_exposure` | 允许管理面暴露至网络，即使已配置令牌也需要确认 |
| `listeners.admin.acknowledge_plaintext_key_export` | 允许签发接口通过明文 HTTP 返回设备私钥 |

管理 API 使用 Bearer 令牌认证，不提供无鉴权选项。未配置令牌时，
`/api/admin/v1` 与 `/metrics` 不挂载，请求返回 404。
`/healthz` 与 `/readyz` 不需要令牌。

### 数据目录与备份

签发 CA 私钥和兼容面 access key 的 secret 以明文存放在数据目录中，
目录权限为 `0700`，密钥文件权限为 `0600`。数据目录及备份均应限制访问；
泄露可能暴露 CA 签发能力和访问凭据。

应用不提供静态加密。需要时可使用 dm-crypt、云盘加密或存储提供方的卷加密。
Kubernetes 的 etcd 静态加密保护存放于 etcd 中的 API 资源，不会加密应用 PVC
中的数据目录；PVC 和备份需要分别配置存储加密。

CA 私钥口令功能已移除。旧配置项 `pki.passphrase_file` 会被配置校验拒绝，
旧环境变量 `OPENIOTD_CA_PASSPHRASE` 不再生效。

### SNI

`require_sni` 默认为 `false`，允许不发送 SNI 的客户端连接。
该默认值与 PRD NET-013、NFR-040 的要求存在差异；需要强制 SNI 时应显式启用。

## 镜像

`ghcr.io/itmisx/open-iot-core`，打 tag 时由
[`release.yml`](../.github/workflows/release.yml) 构建推送（linux/amd64 与
linux/arm64，非 root 运行）。`v1.2.3` 产出 `1.2.3`、`1.2` 与 `latest`；
带后缀的预发布（`v1.2.3-rc1`）不动 `latest`。生产钉具体版本，别用 `latest`。

本地构建：

```bash
docker build -f deploy/Dockerfile -t open-iot-core:dev .
export OPENIOTD_IMAGE=open-iot-core:dev    # 三份 docker 清单都认这个变量
```

k8s 那份**不认**：`30-statefulset.yaml` 里镜像是写死的（`prepare.sh` 只在
它那个临时 init 容器上认 `OPENIOTD_IMAGE`）。要换就改清单，或者
`kubectl set image`——见 [`cluster/k8s/README.md`](cluster/k8s/README.md) 的「升级」。

## 通用约定

下面几条对四种方式都成立，例外写在各条里。

### 数据目录必须是持久卷

里面有 CA 私钥、raft 日志、元数据与审计日志。容器一删就等于已签发的设备
证书全部作废，没有找回的办法。

镜像里数据目录是 `/var/lib/openiotd`，`OPENIOTD_DATA_DIR` 已经指好，所有
子命令都认它——因此「运维命令」那一节的命令都不必带 `--data-dir`。

### `init` 与 `serve` 是两步，不会自动合并

`serve` 遇到未初始化的目录会直接报错（CLU-055）：一个会自动建空集群的
`serve`，在数据目录写错时的症状是「所有设备认证失败」，而真因完全看不出来。

但**多数情况下你不必自己去跑那一步**：四份清单都替你记住了它，并一律带上
`--if-needed`（已做过的部分跳过），所以 `docker compose up -d` 或
`kubectl apply` 一条命令就位，反复执行也没事。两种记法：

| 清单 | 谁跑 init |
| --- | --- |
| [`standalone/compose/`](standalone/compose/) | 容器自己（`OPENIOTD_AUTO_INIT=1`，下一节），所以只有一个服务 |
| [`cluster/compose/`](cluster/compose/)、[`cluster/k8s/`](cluster/k8s/) | 一次性 init 服务 / initContainer。那一步还要把设备 CA 分发给其余节点，不只是建目录 |
| [`standalone/docker/`](standalone/docker/) | 容器自己（同一个开关）。生产上去掉它，改为手工先跑一次 init |

### 让容器自己补上 init（`OPENIOTD_AUTO_INIT`）

**这一条只适用于单节点**：集群的两份清单不要用它，理由见
[`cluster/README.md`](cluster/README.md) 的铁律 2——那里它会让每个节点各建
一套设备 CA。

镜像的入口脚本留了一个**默认关闭**的开关（NFR-105）：

```bash
-e OPENIOTD_AUTO_INIT=1
```

设上它，`serve` 之前会先跑一次 `init --if-needed`，于是单节点的快速开始是
一条命令。它只对 `serve` 子命令生效（`config print` 这类只读命令不会因此
建出数据目录），且只认 `1` 与 `true`。`standalone/compose/` 的清单里就设着
它，所以那份只有一个服务。

`serve` 本身的脾气没有变——自动初始化只在镜像入口这一层，所以它既不是
配置键（`openiotd config print` 与 `config env` 都不会提到它），也不会在
用二进制直接跑时起作用。

**代价要先接受**：打开之后，**卷挂错路径不再报错**，而是静默初始化出一个
空节点，于是原有设备全部认证失败——正是上一节那个「真因完全看不出来」的
症状。

这件事要算清楚，别照「有 init 服务就安全」的直觉办事：一个**无条件跑
`init --if-needed` 的前置服务**在这一点上与这个开关完全等价，两者都是编排
在替你初始化（CLU-055 禁止的是 `serve` 自己去做）。所以 `standalone/compose/`
从两个服务收成一个并没有变危险，真正的分界在**谁**掌握数据卷：单节点清单里
卷就写在同一份文件里，而裸 `docker run` 的 `-v` 由敲命令的人现写——那条路径
上生产还是用两步，让「目录没初始化」停在第一条命令上。

剩下两件小事：init 的输出会混进节点日志（而不是单独一份 `logs init`），
init 失败时容器按 restart 策略重试（而不是一次性服务那样干净地失败一次）。

### 管理面绑非回环地址要显式确认

要在配置里写 `acknowledge_public_exposure: true`，否则配置校验直接拒绝启动。
容器里没有「回环」可言，端口一映射就是对外的。

这个端点能吊销证书、踢连接、改策略——请放在反向代理或 NetworkPolicy 后面。
没有等价的命令行开关，这是刻意的：做成一个随手可加的 flag 就等于没有这道门。

### 探活用 `/readyz`，不是 `/healthz`

两个都不鉴权。`/healthz` 只回答「进程还活着吗」，监听还没起来时它也返回 ok；
`/readyz` 回答「能接流量吗」。做 readiness 探针用后者。

### 运维命令

`docker exec` / `docker compose exec` / `kubectl exec` 里都一样：

```bash
openiotd admin token                      # 打印管理面令牌
openiotd cert issue --thing sensor-01 --policy device-scoped \
  --out /var/lib/openiotd/devices/sensor-01
openiotd config print                     # 四层叠加后的生效配置
```

### 容量旁的两组旋钮

默认值按单节点 10 到 50 万连接规划（PRD LANG-009、NFR-001）。超出这个
区间的做法是加节点，不是提高单节点密度——每连接约 40 KB 内存是硬成本。

要调的话有两处，都可以留空（留空即取默认值）：

```yaml
# 配额：名字取自 docs/prd/17-quotas.md，0 表示取消该项限制。
# 名字打错会被拒绝启动，并在错误里列出全部可用名字。
quota:
  connections: 500000        # 并发连接上限（默认 500000）
  connect_rate: 3000         # 每秒建连上限（默认 3000）
  subscriptions: 500000      # 全局订阅总数上限（默认 500000）

# 接入层运行参数。
broker:
  tls_handshake_concurrency: 0 # 0 = GOMAXPROCS × 64，下限 256、上限 4096
  writer_workers: 0          # 0 = 按 CPU 核数自适应（GOMAXPROCS × 2，下限 8）
  outbound_buffer: 64        # 每连接出站队列深度，满了即判为慢客户端并断开
  write_timeout: 5s          # 单次刷写上限，不要配到秒级以下
  tcp_keepalive: 5m          # 内核死链路兜底；MQTT keepalive 是主保活，不要用 Go 默认 15s

# TLS 监听器默认使用 X25519/P-256，容量优先。需要抵抗“先收集、后解密”的
# 后量子威胁模型时可显式开启 Go 默认的 X25519+ML-KEM 混合密钥交换。
listeners:
  mqtt_tls:
    post_quantum_key_exchange: false
```

调高 `connections` 之前先确认两件事：文件描述符上限（每连接一个）与
内存（连接数乘以约 40 KB，再留 GC 余量；发布制品请设 `GOMEMLIMIT`）。
`tls_handshake_concurrency` 限制的是短命密码学工作集，不是长连接数；
达到上限后新连接留在 listen backlog 背压，不再无界创建 TLS goroutine。
`post_quantum_key_exchange: true` 提高长期机密性，但会增加冷握手 CPU、报文和
短命分配；它不影响 TLS ticket 恢复后的重新认证、吊销与策略检查。

官方容器入口在没有显式 `GOMEMLIMIT` 时读取 cgroup memory limit 与物理内存，
取较小者的 75% 作为 Go soft memory limit，余下四分之一留给内核 socket、
page cache、mmap 与非 Go 内存。编排显式设置的值始终优先，包括 `off`。裸二进制
部署没有容器入口，须由 systemd/启动脚本设置，例如 16 GiB 节点从
`GOMEMLIMIT=12GiB` 起步，再以 Linux 密度轮的 RSS/VmHWM/GC 数据校准。

## 三处踩进去不报错的地方

这几条的共同形状是：操作看起来成功了，而实际没有生效，且**节点与命令都不
报错**——所以只能写下来。

原先这里是四条，第一条是「命令行签出的证书要重启节点才生效」，**它已经不
成立**：注册表在 v0.1 仍有一份文件化的临时实现，但它只负责**首次启动前的
预置**，而节点在运行时 `cert issue` 与 `cert revoke` 都经管理面生效
（PKI-114）——命令读 data dir 下的管理面令牌，拨本机的
`listeners.admin.addr`，不必重启也不必改用 curl。集群下也不必挑节点：经管理面
的写入进复制日志，其余节点一次复制往返后看到。剩下的三条如下。

### 吊销：起着节点执行，不要加 --offline

```bash
openiotd cert revoke --config /etc/openiotd/openiotd.yaml --fingerprint <指纹>
```

节点没在运行时这条命令**报错而不是悄悄写文件**：吊销要即时断连（PKI-030），
只有运行中的节点做得到。

`--offline` 只对一种情形有意义——这个节点**从未启动过**，证书还没进控制面，
标记会随第一次启动一起导入。节点起过之后它不会生效，重启也不会，所以别拿它
当"离线吊销"用。管理面 `PUT /api/admin/v1/certificates/<指纹>/status` 与控制台
的证书页是同一条路径。

### `admin token --rotate` 是按节点的，而且要重启才生效

令牌只在启动时解析一次。单机上轮换完重启即可。

集群下三个节点各有一份（两份 compose 与 k8s 的初始化都刻意把它统一成同一
个），在一个节点上轮换只会让三个节点的令牌不一致；而 k8s 下 initContainer
每次起 Pod 都从 Secret 复制回去，轮换会被静默回滚。集群要换令牌：改 Secret
（k8s）或三个数据目录都换，再滚动重启。

### 备份就是备份数据目录

里面有 **明文的** CA 私钥与 access key secret、管理面令牌、raft 日志与
元数据；「运维命令」那条 `cert issue --out` 还会把**设备私钥**也写进去。
没有任何一层应用加密，所以这份备份的密级就等于整套系统的密级：按最高
密级保管，传输与静态都自己加密。恢复不需要任何口令——把目录放回去即可，
这既是它简单的地方，也是它危险的地方。

具体命令分别在 [`standalone/README.md`](standalone/README.md) 与
[`cluster/README.md`](cluster/README.md)——两者要备的东西数量不同。

### 审计日志不是归档，要有人把它搬走

数据目录下的 `audit.log` 记录管理面与兼容面**已生效的写操作**（OBS-137 至
OBS-139），单份 32 MiB、留 8 代，上限约 256 MiB（OBS-161）。满了之后最老
那一代被覆盖，所以**要留存就必须把它采集出去**（日志采集 agent 或定期归档）。

轮转是必须的，不是整洁：这份文件与 raft 的 WAL、bbolt 的库在同一个卷上
（k8s 的 `volumeClaimTemplates` 就一块盘），不设上限的终局不是「审计写不
下去」，而是**复制层写不下去、节点下线**。

另一半要盯的是指标：`openiot_events_dropped_total{kind="audit"}` 非零表示
`audit.log` **少了行**。审计写入每行一次 fsync，是全系统最慢的消费者，而
事件总线的分发不许阻塞（契约 11），所以队列满就丢。它在日常流量下是 0；
批量预置（一次建几千台设备）是最可能把它压非零的场景。
