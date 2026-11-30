# Kubernetes 三节点部署

需要 Docker、OpenSSL、kubectl、jq，以及带默认 StorageClass 的 Kubernetes 集群。
清单固定使用 `open-iot-core` 命名空间和三个节点；三个 Pod 要分别调度到不同机器。

按下面四步走即可跑起来。改动默认拓扑之前（加减节点、调分片、换证书、升级）再看
后面几节。

## 1. 准备镜像和域名

从仓库根目录执行，填写 Kubernetes 和本机 Docker 都能拉取的镜像版本：

```bash
export OPENIOTD_IMAGE=your-registry/open-iot-core:your-version
cd deploy/k8s
export EXTRA_HOSTS=mqtt.example.com
```

使用已发布镜像时无需构建。使用当前源码时，在仓库根目录构建并推送；构建平台应覆盖本机和 Kubernetes 节点的架构。例如使用已配置的多平台 buildx builder：

```bash
docker buildx build --platform linux/amd64,linux/arm64 \
  -f deploy/Dockerfile -t "$OPENIOTD_IMAGE" --push .
```

`EXTRA_HOSTS` 是设备连接的域名或 IP，多个值用逗号分隔，仅用于首次签发服务端证书。
它不会创建 DNS 或负载均衡器。

## 2. 准备证书

在 `deploy/k8s` 目录执行。先确认 kubectl 当前连接的是目标集群：

```bash
kubectl config current-context
```

默认自动生成设备 CA：

```bash
./prepare.sh
```

自带设备 CA 时，先准备包含 `ca.pem` 和 `ca.key` 的目录，再执行：

```bash
export OPENIOTD_CA_DIR=/absolute/path/to/device-ca
./prepare.sh
```

CA 必须是单张自签证书，并与私钥匹配。文件须同时允许本机用户和容器 UID/GID `10001:10001` 读取，见[CA 配置与权限](../README.md#容器中的-ca-路径与权限)。

脚本会保存材料到本机 `pki/`，并创建三个 Secret：

| Secret | 内容 |
| --- | --- |
| `openiotd-device-ca` | 设备 CA、签发私钥、服务端证书及私钥、TLS session ticket 密钥 |
| `openiotd-repl-tls` | 独立的节点间通信 CA 和三个节点的证书及私钥 |
| `openiotd-admin-token` | 共享管理令牌 |

自带 CA 私钥也会导入本机输出目录、Secret 和各 Pod 的 PVC。备份应加密保存；Secret 使用 RBAC 和 etcd 静态加密保护，PVC 加密由存储系统配置。

失败后可用相同参数重新执行：生成阶段失败会清理临时材料；材料生成成功后会保留，重试只创建缺失的 Secret。已有 Secret 必须与本地材料一致，否则停止，不会覆盖。
若本地材料丢失但集群已有 Secret，应恢复备份，不要重新生成。自定义 `OUT` 目录时自行确保私钥不进入 Git。
正常重启或升级不需要执行 `prepare.sh`；改变域名也不要重跑它。

## 3. 创建服务

在同一终端继续执行：

```bash
kubectl apply -f 00-namespace.yaml -f 10-config.yaml -f 20-service.yaml -f 40-pdb.yaml
kubectl set image --local -f 30-statefulset.yaml \
  init="$OPENIOTD_IMAGE" openiotd="$OPENIOTD_IMAGE" -o yaml | kubectl apply -f -
kubectl -n open-iot-core wait --for=jsonpath='{.status.readyReplicas}'=3 \
  statefulset/openiotd --timeout=300s
kubectl -n open-iot-core get pods,pvc
```

三个 Pod 应为 Ready，三个 PVC 应为 Bound。若 Pod 一直 Pending，检查可调度节点数及 StorageClass。
初始化会将共享设备 CA 放入新 PVC；已有 PVC 的 CA 与 Secret 不一致时会报错，不会覆盖。

设备连接 8883，节点间复制使用 7946，管理面使用 9090。
当前 Service 为 ClusterIP；远程设备需另行配置仅开放 8883 的 TCP 负载均衡入口和 DNS，不要直接将同时包含管理端口的 Service 改为公网 LoadBalancer。

## 4. 访问与验证

本机访问：

```bash
kubectl -n open-iot-core port-forward service/openiotd 9090:9090 8883:8883
```

另开终端读取管理令牌并检查就绪状态：

```bash
export TOKEN=$(kubectl -n open-iot-core exec openiotd-0 -- cat /var/lib/openiotd/admin-token)
curl -fsS http://127.0.0.1:9090/readyz
curl -fsS -H "Authorization: Bearer $TOKEN" \
  http://127.0.0.1:9090/api/admin/v1/cluster/members
```

控制台：<http://127.0.0.1:9090/>，使用 `TOKEN` 登录。
保持端口转发运行，按[设备证书签发](../README.md#设备证书签发)申请证书。
Service 的端口转发只连接其中一个 Pod，Pod 被重建后需重新执行转发命令。

## 五条铁律

按上面四步部署不会撞上这几条；**改清单、换证书或扩节点之前读一遍**。其中三条写错时
Go 测试与单机验证都是绿的，只有真多节点才显形。

**1. 复制链与设备 CA 是两条独立的信任链**（CLU-068）。共用的话，拿一张设备证书
就能冒充一个节点——等于把元数据写入权发给任何一台设备。`prepare.sh` 因此生成两套
CA，不要去合并它们。

每张节点证书的 **CommonName 必须等于节点 ID（也就是 Pod 名）**（CLU-069）：复制层
就是靠它认对端身份的，CN 对不上的后果是握手被丢掉，而日志里看起来像网络问题。
反过来，**不要给节点证书签上拨号用的主机名**（CLU-103）——拨号侧不校验 SAN，它自己
用复制 CA 建链再比 CommonName。脚本只签 `DNS:<Pod 名>`，而拨号名是
`openiotd-N.openiotd-peers`，刻意对不上；对得上的话，一个"又按主机名校验了"的回归
就不会在清单上显形。

**2. 三个节点必须共用同一套设备 CA**（NFR-103）。设备证书由任一节点签发，而设备
可能连到任意一个 Pod——各节点自备 CA 的话，一台设备只能连上签发它的那个。所以
`prepare.sh` 把设备 CA 放进 Secret，initContainer 再种进每个 PVC。由此也**不要给
集群的 Pod 设 `OPENIOTD_AUTO_INIT`**：那个开关让容器在 serve 之前自己 init 一次，
于是每个节点各建一套 CA，而且是静默发生的——症状要等到设备连上第二个 Pod 才出现。

**3. 跨节点恢复 TLS session 要靠共享的 ticket 密钥环。** 这是性能选项，不配不影响
正确性：不配时每个进程各用随机 ticket key，设备只在回到原节点时能恢复，否则静默
退化成全握手。`prepare.sh` 生成一把放进 Secret，清单经
`listeners.mqtt_tls.session_ticket_keys_file` 从 PVC 读。

文件每行 64 个十六进制字符（32 字节），第一行签发新 ticket，后续行只解旧票据。
**轮换必须按「新、旧」两行先滚到所有节点**，等旧 ticket 生命周期过去后再删第二行；
顺序反了会让滚动期间一部分节点突然恢复失败。该文件能解开整个集群签发的 ticket，
密级等同集群 Secret，不进镜像也不进 Git。

**4. 复制地址必须跨重启稳定，每个节点要有一个固定的副本号。** 共识库把节点的复制
地址记进数据目录，换了地址再启动直接报 `not the owner of the data directory`——Pod
的稳定 DNS 名满足这一条，但"改一下 `cluster.replication.addr` 再重启"从此是**起不来**
的操作，而不是改了就生效。

`cluster.replication.replicas` 给每个节点一个 `uint64` 副本号（共识层按它认成员，而
本项目的身份是字符串节点 ID）。三个节点的这张表必须完全一致，且与 `peers` 的键集合
相同；不一致在启动时就被拒。**不要改成从节点 ID 推导**：撞号之后两个节点会抢同一个
共识身份，表现是日志复制错乱，而日志里看不出跟节点 ID 有关系。加节点时要把新节点的
副本号一起给出，leader 无从知道它。

**5. 升级要协调，不要指望滚动升级能跨过一次复制命令变更**（CLU-197）。详见下一节；
清单因此用 `OnDelete` 而不是默认的 RollingUpdate，镜像用 `imagePullPolicy: Always`
并应在生产钉到具体版本（两个容器一起钉）。

## 分片数（必须在初始化之前定）

三个值写进数据目录之后**不可更改**，而改动不会报错，只会错得安静：

| 配置 | 默认 | 改了会怎样 |
| --- | --- | --- |
| `cluster.shard_count` | 64（清单不写） | 路由用的虚拟分区数，记在 `manifest.json`。与数据目录不一致时启动即拒（这一条是会报错的） |
| `cluster.replication.session_shards` | 8（清单不写） | 真实的 raft 日志条数，分片号参与会话键的归属判定。改了之后既有会话被算到另一条日志上，而那条日志里没有它们——症状是"一部分设备的持久会话忽然不见了"，取决于设备名，看不出规律（CLU-114） |
| `cluster.replication.shadow_shards` | 清单取 4 | 写进 `shadow-layout.json`。启用或改动须先停写流量、全节点同时改、再重启，不得让启用与未启用的节点混跑 |

`session_shards` 与 `shard_count` 不是一回事，名字相近而含义无关。两者都调大不等于
更快：每多一条 raft 日志就多一套心跳与 fsync，同机共享一块盘时竞争会放大——本机实测
影子 4 分片优于 8 分片。要改就在**初始化数据目录之前**按真实节点数、副本因子与磁盘
压两档再定，不要拿已有数据目录做在线试错。数字与测量协议见
[吞吐基线](../../docs/baseline/throughput.md)。

## 加减节点

清单里的 `cluster.replication.peers` 与 `cluster.voters` 只是**初始**成员：加减节点
**不改它们**，走管理 API（CLU-090），之后以复制日志为准。照着配置去「修」成员列表
是错的。扩容还要同时改 StatefulSet 的 `replicas`，并为新 Pod 准备一张 CN 等于它
节点 ID 的复制证书（`prepare.sh` 固定三节点，第四个要自己签并更新 Secret）。

```bash
# 当前成员、各自地址、多数派票数，以及现在谁是 leader
curl -sf -H "Authorization: Bearer $TOKEN" \
  http://127.0.0.1:9090/api/admin/v1/cluster/members

# 加。replicaId 必须与新节点自己 replicas 里写的那个相同——
# 共识层按它认成员，而 leader 无从知道新节点配了几号（铁律 4）。
curl -sf -H "Authorization: Bearer $TOKEN" -X POST \
  -H 'Content-Type: application/json' \
  -d '{"id":"openiotd-3","addr":"openiotd-3.openiotd-peers:7946","replicaId":4}' \
  http://127.0.0.1:9090/api/admin/v1/cluster/members

# 减
curl -sf -H "Authorization: Bearer $TOKEN" -X DELETE \
  http://127.0.0.1:9090/api/admin/v1/cluster/members/openiotd-3
```

几条约束：

- **一次只能有一个成员变更在途**，上一次提交完才能开始下一次。
- 扩容顺序是「先备好证书 → 再起 Pod → 再加成员」；缩容反过来，**先** `DELETE`
  成员**再**停 Pod。顺序反了会让集群按一个已经不在的成员算多数派。
- 扩容到偶数不提高容错：三节点与四节点都只能掉一个。不要配 HPA——节点数随负载
  上下跳意味着多数派跟着跳。
- 「不是 leader」「上一次还没提交」「没有多数派」都是 503；「已经是成员」
  「不是成员」「移除最后一个」是 409。
- 这条路径在本仓库的验收里只走过三进程那一套（`make cluster-test`），k8s 上没有。

## 升级与备份

备份三个 PVC、三个 Secret、配置，以及本机证书材料。数据库应在停止写入并停服后备份，或使用已验证的一致性快照方案。三个节点至少需要两个在线才能完成多数派写入。

涉及复制日志格式变更时不支持混版本运行，见[升级约束](../../docs/mqtt-reliability.md#升级)。
清单使用 `OnDelete` 更新策略，修改镜像不会自动滚动重启。安排停服窗口，备份后统一升级：

```bash
kubectl -n open-iot-core scale statefulset/openiotd --replicas=0
kubectl -n open-iot-core wait --for=delete pod -l app=openiotd --timeout=300s
# 此时完成三个 PVC 的备份，再继续。
export OPENIOTD_IMAGE=your-registry/open-iot-core:new-version
kubectl -n open-iot-core set image statefulset/openiotd \
  init="$OPENIOTD_IMAGE" openiotd="$OPENIOTD_IMAGE"
kubectl -n open-iot-core scale statefulset/openiotd --replicas=3
kubectl -n open-iot-core wait --for=jsonpath='{.status.readyReplicas}'=3 \
  statefulset/openiotd --timeout=300s
```

PDB 约束节点排空等驱逐操作，不会阻止上述主动缩容。升级后同步保存镜像版本，避免下次应用旧清单切回旧版本；写入新格式后不要直接回退旧二进制。

备份的三个 PVC **不等价**：设备 CA 与管理令牌三份相同，但 raft 日志与元数据各有自己
的进度。复制链的 TLS 材料不在 PVC 里（在 Secret `openiotd-repl-tls`），丢了可以重签，
但 CommonName 必须仍然等于各节点的 Pod 名。

**单独恢复一个节点是起不来的**：它的成员列表里仍是三个（成员列表在 raft 状态里，随
快照传播），一个成员凑不出多数派，而「把另外两个移出去」本身也是一次写入，同样要
多数派才能提交。所以要么三个节点一起恢复（各自备份越接近同一时刻越好），要么保住
多数派、把坏掉的那个当成**空节点**重新加进来由快照追平（CLU-059）——后者是正常运维
路径，也是这套清单真正验过的那条。本项目没有「从单份备份重建集群」的命令，而
**这条路径没有验收覆盖**（`make cluster-test` 验的是运行中的故障转移，不验备份恢复），
上生产前请在测试环境自己走一遍。

## 更新服务端证书

准备匹配的新证书和私钥 `server.pem`、`server.key`。证书需包含设备连接域名，必要时携带中间证书；设备必须信任其签发 CA。这只更新服务端身份，不更换设备签发 CA。

确认文件有效后，更新 Secret 中的两个字段，保留其他密钥：

```bash
openssl x509 -in server.pem -noout -subject -dates -ext subjectAltName
kubectl -n open-iot-core patch secret openiotd-device-ca --type=merge \
  -p "$(jq -n --rawfile cert server.pem --rawfile key server.key \
    '{data:{"server.pem":($cert|@base64),"server.key":($key|@base64)}}')"
```

服务端证书从 Secret 读取，程序启动时加载。安排停服窗口，按上面的缩容到 0、等待 Pod 删除、恢复到 3 的步骤重新创建 Pod，使全部节点使用新证书；无需重新执行 `prepare.sh`。
同时更新本机备份中的 `pki/server.pem`、`pki/server.key`。CA 和 session ticket 密钥仍保存在 PVC 中，不能用这个步骤轮换。

验证范围见[部署限制](../../docs/limitations.md#验证范围)。
