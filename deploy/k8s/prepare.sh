#!/usr/bin/env bash
# 准备固定三节点集群的证书和 Secret；重试复用本地材料，不覆盖已有 Secret。
set -euo pipefail
cd "$(dirname "$0")"

[ "${NS:-open-iot-core}" = open-iot-core ] && [ "${REPLICAS:-3}" = 3 ] || {
  echo "此清单固定使用 open-iot-core 命名空间和 3 个节点。" >&2; exit 1;
}
NS=open-iot-core
REPLICAS=3
IMAGE=${OPENIOTD_IMAGE:-ghcr.io/itmisx/open-iot-core:latest}
OUT=${OUT:-./pki}
EXTRA_HOSTS=${EXTRA_HOSTS:-}
for command in docker openssl kubectl jq; do
  command -v "${command}" >/dev/null || { echo "缺少命令：${command}" >&2; exit 1; }
done
# 固定本次执行使用的集群，避免中途切换 context。
context=$(kubectl config current-context)
kube() { kubectl --context "${context}" "$@"; }
echo "目标集群：${context}，命名空间：${NS}"
# 在生成密钥前确认集群可访问。
kube get namespace "${NS}" --ignore-not-found -o name >/dev/null
umask 077

ca_mount=()
ca_env=()
if [ -n "${OPENIOTD_CA_DIR:-}" ]; then
  case "${OPENIOTD_CA_DIR}" in /*) ;; *) echo "OPENIOTD_CA_DIR 必须是绝对路径" >&2; exit 1 ;; esac
  for name in ca.pem ca.key; do
    [ -r "${OPENIOTD_CA_DIR}/${name}" ] || { echo "无法读取 ${OPENIOTD_CA_DIR}/${name}" >&2; exit 1; }
  done
  ca_mount=(-v "${OPENIOTD_CA_DIR}:/etc/openiotd/device-ca:ro")
  ca_env=(-e OPENIOTD_CA_CERT_FILE=/etc/openiotd/device-ca/ca.pem -e OPENIOTD_CA_KEY_FILE=/etc/openiotd/device-ca/ca.key)
fi
# 域名/IP 不应包含 YAML 引号、换行或空白。
case "${EXTRA_HOSTS}" in *[!a-zA-Z0-9.,:_-]*) echo "EXTRA_HOSTS 只能包含逗号分隔的域名或 IP" >&2; exit 1 ;; esac

mkdir -p "$(dirname "${OUT}")"
lock="${OUT}.lock"
mkdir "${lock}" 2>/dev/null || { echo "另一准备进程正在运行，或上次异常退出留下锁：${lock}" >&2; exit 1; }
seed_volume=""
staging=""
work=""
cleanup() {
  [ -z "${seed_volume}" ] || docker volume rm -f "${seed_volume}" >/dev/null 2>&1 || true
  [ -z "${staging}" ] || rm -rf "${staging}"
  [ -z "${work}" ] || rm -rf "${work}"
  rmdir "${lock}" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

secrets=(openiotd-repl-tls openiotd-device-ca openiotd-admin-token)
if [ ! -d "${OUT}" ]; then
  [ ! -e "${OUT}" ] || { echo "OUT 不是目录：${OUT}" >&2; exit 1; }
  for secret in "${secrets[@]}"; do
    existing=$(kube -n "${NS}" get secret "${secret}" --ignore-not-found -o name)
    [ -z "${existing}" ] || { echo "${secret} 已存在；请恢复原本的 OUT 材料，不重新生成 CA。" >&2; exit 1; }
  done
  final_out=${OUT}
  staging=$(mktemp -d "${OUT}.tmp.XXXXXX")
  OUT=${staging}
  cat > "${OUT}/replication.cnf" <<'CONF'
  [req]
  distinguished_name = dn
  [dn]
  [ca]
  basicConstraints = critical,CA:TRUE,pathlen:0
  keyUsage = critical,keyCertSign,cRLSign
CONF
  echo "==> 生成复制 CA 与每个 Pod 的证书（CommonName 必须等于 Pod 名）"
  openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
    -keyout "${OUT}/repl-ca.key" -out "${OUT}/repl-ca.pem" \
    -subj "/CN=open-iot-core replication CA" \
    -config "${OUT}/replication.cnf" -extensions ca >/dev/null

  i=0
  while [ "${i}" -lt "${REPLICAS}" ]; do
    pod="openiotd-${i}"
    openssl req -newkey rsa:2048 -nodes \
      -keyout "${OUT}/${pod}.key" -out "${OUT}/${pod}.csr" \
      -subj "/CN=${pod}" >/dev/null 2>&1
    cat > "${OUT}/${pod}.ext" <<EXT
  subjectAltName = DNS:${pod}
  basicConstraints = critical,CA:FALSE
  keyUsage = critical,digitalSignature,keyEncipherment
  extendedKeyUsage = serverAuth, clientAuth
EXT
    openssl x509 -req -in "${OUT}/${pod}.csr" -days 3650 \
      -CA "${OUT}/repl-ca.pem" -CAkey "${OUT}/repl-ca.key" \
      -CAserial "${OUT}/repl-ca.srl" -CAcreateserial \
      -extfile "${OUT}/${pod}.ext" -out "${OUT}/${pod}.pem" >/dev/null 2>&1
    openssl verify -CAfile "${OUT}/repl-ca.pem" "${OUT}/${pod}.pem" >/dev/null
    rm -f "${OUT}/${pod}.csr" "${OUT}/${pod}.ext"
    i=$((i + 1))
  done

  echo "==> 用容器跑一次 init，产出设备 CA 与管理面令牌"
  # 借一个临时容器来生成，避免要求本机装 openiotd。
  hosts="localhost,127.0.0.1,openiotd,openiotd.${NS}.svc.cluster.local"
  i=0
  while [ "${i}" -lt "${REPLICAS}" ]; do
    hosts="${hosts},openiotd-${i}.openiotd-peers"
    i=$((i + 1))
  done
  [ -n "${EXTRA_HOSTS}" ] && hosts="${hosts},${EXTRA_HOSTS}"

  # server_hosts 只能经配置文件给（没有等价的命令行开关），
  # 所以这里临时写一份只含这一项的配置。
  seedcfg="${OUT}/.seed-init.yaml"
  {
    echo "pki:"
    echo "  server_hosts:"
    printf '%s\n' "${hosts}" | tr ',' '\n' | while IFS= read -r h; do
      [ -n "${h}" ] && echo "    - \"${h}\""
    done
  } > "${seedcfg}"
  # 此文件只含域名，允许容器的 10001 用户读取。
  chmod 644 "${seedcfg}"

  seed_volume=$(docker volume create)
  docker run --rm -v "${seed_volume}:/var/lib/openiotd" ${ca_mount[@]+"${ca_mount[@]}"} ${ca_env[@]+"${ca_env[@]}"} \
    -v "$(cd "$(dirname "${seedcfg}")" && pwd)/$(basename "${seedcfg}"):/tmp/init.yaml:ro" \
    "${IMAGE}" init --data-dir /var/lib/openiotd --config /tmp/init.yaml >/dev/null
  rm -f "${seedcfg}"
  docker run --rm -v "${seed_volume}:/var/lib/openiotd" --entrypoint /bin/sh \
    "${IMAGE}" -c 'cd /var/lib/openiotd && tar cf - pki admin-token' \
    | tar xf - -C "${OUT}"
  docker volume rm -f "${seed_volume}" >/dev/null
  seed_volume=""

  # init 不把外部 CA 私钥复制进数据目录（那是刻意的，见 server.InitPKI）。
  # 但 k8s 这一侧必须有它：三个 Pod 都要能签发，而它们看到的只有 PVC。
  # 所以由部署脚本显式把已验证的那一份纳入共享 Secret——这是一个明确的
  # 决定，不是 init 的遗漏，它也是 Compose 与 k8s 在备份位置上的区别。
  if [ -n "${OPENIOTD_CA_DIR:-}" ]; then
    cp "${OPENIOTD_CA_DIR}/ca.key" "${OUT}/pki/ca.key"
    chmod 600 "${OUT}/pki/ca.key"
  fi

  echo "==> 生成集群共享的 TLS session ticket 密钥"
  openssl rand -hex 32 > "${OUT}/pki/session-ticket.keys"
  chmod 600 "${OUT}/pki/session-ticket.keys"

  rm -f "${OUT}/replication.cnf"
  touch "${OUT}/.prepared"
  mv "${OUT}" "${final_out}"
  staging=""
  OUT=${final_out}
else
  [ -f "${OUT}/.prepared" ] || { echo "${OUT} 缺少完成标记；请检查或恢复完整备份，不会覆盖现有文件。" >&2; exit 1; }
  echo "复用 ${OUT} 中的证书；CA 和域名参数不会重新生成已有材料。"
  # 复用时 OPENIOTD_CA_DIR 必须还是当初那一份：不一致说明有人换了 CA 目录，
  # 而 OUT 里的材料与集群里的 Secret 都还是旧 CA。这里不覆盖、不合并，报错
  # 退出，否则下面会拿新 CA 去比对已有 Secret，错误信息指向的是 Secret。
  if [ -n "${OPENIOTD_CA_DIR:-}" ]; then
    for name in ca.pem ca.key; do
      cmp -s "${OPENIOTD_CA_DIR}/${name}" "${OUT}/pki/${name}" || {
        echo "${OPENIOTD_CA_DIR}/${name} 与 ${OUT}/pki/${name} 不同：" >&2
        echo "这套材料是用另一个 CA 生成的。要换 CA 必须重做部署并重签全部设备证书。" >&2
        exit 1
      }
    done
  fi
fi

# Secret 的渲染目录。
#
# 放在 OUT 旁边而不是 /tmp：里面是三个 Secret 的 JSON，含复制 CA 私钥、
# 节点私钥、设备 CA 私钥与管理令牌的 base64，与 OUT 同一个密级，权限也
# 由上面那个 umask 077 一起管。它在 .gitignore 里（pki.secrets.*），并由
# trap 清理；别改成可预测的固定名字。
work=$(mktemp -d "${OUT}.secrets.XXXXXX")
args=(--from-file=ca.crt="${OUT}/repl-ca.pem")
for i in 0 1 2; do
  args+=(--from-file="openiotd-${i}.crt=${OUT}/openiotd-${i}.pem")
  args+=(--from-file="openiotd-${i}.key=${OUT}/openiotd-${i}.key")
done
kube -n "${NS}" create secret generic openiotd-repl-tls "${args[@]}" \
  --dry-run=client -o json > "${work}/openiotd-repl-tls.json"
kube -n "${NS}" create secret generic openiotd-device-ca \
  --from-file="${OUT}/pki/ca.pem" --from-file="${OUT}/pki/ca.key" \
  --from-file="${OUT}/pki/server.pem" --from-file="${OUT}/pki/server.key" \
  --from-file="${OUT}/pki/session-ticket.keys" \
  --dry-run=client -o json > "${work}/openiotd-device-ca.json"
kube -n "${NS}" create secret generic openiotd-admin-token \
  --from-file=admin-token="${OUT}/admin-token" \
  --dry-run=client -o json > "${work}/openiotd-admin-token.json"

# 先检查全部 Secret；任一冲突都在写入前退出。比较结果不输出密钥。
missing=()
for secret in "${secrets[@]}"; do
  kube -n "${NS}" get secret "${secret}" --ignore-not-found -o json > "${work}/existing.json"
  if [ -s "${work}/existing.json" ]; then
    jq -S '.data' "${work}/existing.json" > "${work}/existing-data.json"
    jq -S '.data' "${work}/${secret}.json" > "${work}/desired-data.json"
    cmp -s "${work}/existing-data.json" "${work}/desired-data.json" || {
      echo "${secret} 与本地材料不同，停止操作；不会覆盖已有 Secret。" >&2; exit 1;
    }
  else
    missing+=("${secret}")
  fi
done
if [ -z "$(kube get namespace "${NS}" --ignore-not-found -o name)" ]; then
  kube create namespace "${NS}"
fi
for secret in ${missing[@]+"${missing[@]}"}; do
  # create 在并发创建时明确失败，不把他人的 Secret 覆盖掉。
  kube create -f "${work}/${secret}.json"
done
echo "准备完成。私钥保存在 ${OUT}，请加密备份；失败后可用相同 OUT 重试。"
