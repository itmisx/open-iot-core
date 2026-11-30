# 单机部署

需要 Docker Compose。单机停止时服务不可用，多节点部署见[集群部署](../k8s/)。

## 配置与启动

从仓库根目录执行：

```bash
cd deploy/docker
```

首次启动前，修改 `openiotd.yaml` 的 `pki.server_hosts`，填写设备连接的域名或 IP。本机试用可保留默认值。

默认自动生成 CA，并用它签发服务端和设备证书。使用自己的 CA 时：

1. 准备包含 `ca.pem`、`ca.key` 的目录，按[CA 文件要求](../README.md#使用自己的-ca)和[目录权限](../README.md#容器中的-ca-路径与权限)配置。
2. 在 `docker-compose.yml` 中取消 `OPENIOTD_CA_CERT_FILE`、`OPENIOTD_CA_KEY_FILE` 和 CA 目录挂载三行的注释。
3. 将挂载左侧的 `/absolute/path/to/device-ca` 改为实际目录。

启动并查看管理令牌：

```bash
docker compose up -d
docker compose exec openiotd openiotd admin token --config /etc/openiotd/openiotd.yaml
```

控制台：<http://127.0.0.1:9090/>，使用令牌登录。MQTT mTLS：`127.0.0.1:8883`。
端口被占用时可设置 `MQTT_PORT`、`ADMIN_PORT`。远程设备接入需调整 MQTT 端口映射，并确保服务端证书包含连接域名。

首次启动自动初始化，后续启动复用数据卷。不要在已有数据卷上直接切换 CA。

### 使用当前源码镜像

从仓库根目录构建，再启动：

```bash
docker build -f deploy/Dockerfile -t open-iot-core:dev .
cd deploy/docker
OPENIOTD_IMAGE=open-iot-core:dev docker compose up -d
```

正式部署应在 `docker-compose.yml` 或 `.env` 中固定镜像版本。

## 检查与停止

```bash
docker compose ps
curl -fsS http://127.0.0.1:9090/readyz
docker compose logs -f openiotd
docker compose down
```

`down` 保留数据卷，`down -v` 会删除全部设备、证书和数据。

## 签发设备证书

```bash
export TOKEN=$(docker compose exec -T openiotd cat /var/lib/openiotd/admin-token)
```

按[设备证书签发](../README.md#设备证书签发)在本机生成私钥并申请证书，得到 `sensor-01.pem`、`sensor-01.key`、`ca.pem`。测试订阅：

```bash
mosquitto_sub -h 127.0.0.1 -p 8883 -i sensor-01 \
  --cert ./sensor-01/sensor-01.pem --key ./sensor-01/sensor-01.key \
  --cafile ./sensor-01/ca.pem -t '$aws/things/sensor-01/#' -v
```

默认策略要求 clientId 等于设备名，主题位于 `$aws/things/<设备名>/` 下。
独立配置服务端证书时，`--cafile` 应使用信任该服务端证书的 CA。

## 备份与升级

停服后备份数据卷。以下命令适用于默认项目名 `openiotd`；自定义项目名时先用 `docker volume ls` 确认卷名：

```bash
docker compose stop
mkdir -p backup
docker run --rm -v openiotd_data:/data:ro -v "$PWD/backup:/backup" alpine:3.21 \
  tar czf /backup/openiotd.tar.gz -C /data .
docker compose start
```

同时备份配置和外部 CA 文件。备份含私钥、令牌和数据库，应限制访问并加密保存。

升级前确认目标版本的数据格式兼容，备份后更新镜像版本，执行 `docker compose up -d`。
保留数据卷和 CA 挂载。修改域名时按[服务端证书配置](../README.md#独立配置服务端证书)更新证书，无需更换设备 CA。
