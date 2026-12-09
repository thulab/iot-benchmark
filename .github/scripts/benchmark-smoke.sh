#!/usr/bin/env bash
#
# 对单个数据库模块跑一轮 iot-benchmark 冒烟：起库 -> 压测 -> 校验结果矩阵。
#
# 入参全部走环境变量，由 .github/workflows/db-smoke-test.yml 的 matrix 提供：
#   MODULE         Maven 模块目录名（如 iotdb-2.0）
#   IMAGE          被测库镜像，空表示嵌入式库（SQLite）不需要起容器
#   DOCKER_ARGS    docker run 的额外参数（端口映射、环境变量、资源限制）
#   WAIT_PORT      等待容器端口可连的端口，空则跳过等待
#   READY_LOG      容器日志里出现即视为就绪的字符串（端口先于服务就绪的库用），可空
#   SETUP_CMD      起库后、压测前执行的命令（如预建库），可空
#   SETTLE_SECONDS 等端口/就绪后额外等待的秒数（就绪不可观测的库用），默认 0
#   SMOKE_CONF     追加到 config.properties 的多行配置
#
# 退出码 0 表示冒烟通过；任何一项断言失败都返回 1，并把压测日志尾部打到 stdout。

set -euo pipefail

MODULE="${MODULE:?MODULE 必须设置}"
IMAGE="${IMAGE:-}"
DOCKER_ARGS="${DOCKER_ARGS:-}"
WAIT_PORT="${WAIT_PORT:-}"
READY_LOG="${READY_LOG:-}"
SETUP_CMD="${SETUP_CMD:-}"
SETTLE_SECONDS="${SETTLE_SECONDS:-0}"
SMOKE_CONF="${SMOKE_CONF:?SMOKE_CONF 必须设置}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK_DIR="$(mktemp -d)"
CONTAINER="iot-benchmark-smoke-${MODULE//[^a-zA-Z0-9]/_}"
STARTED_CONTAINER=0
export CONTAINER

log() { echo "[smoke] $*"; }

dump_logs() {
  if [ -f "${WORK_DIR}/benchmark.log" ]; then
    for f in "${DIST_DIR}"/logs/log_error.log "${DIST_DIR}"/logs/log_warn.log; do
      if [ -f "${f}" ]; then
        log "===== ${f#"${DIST_DIR}"/} (tail 80) ====="
        tail -80 "${f}"
      fi
    done
    log "===== benchmark.log (tail 120) ====="
    tail -n 120 "${WORK_DIR}/benchmark.log" || true
  fi
  if [ "${STARTED_CONTAINER}" = "1" ]; then
    log "===== docker logs (tail 80) ====="
    docker logs --tail 80 "${CONTAINER}" 2>&1 || true
  fi
}

cleanup() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    dump_logs
  fi
  if [ "${STARTED_CONTAINER}" = "1" ]; then
    docker rm -f "${CONTAINER}" >/dev/null 2>&1 || true
  fi
  # 只删自己建的临时目录
  case "${WORK_DIR}" in
    /tmp/*) rm -rf "${WORK_DIR}" ;;
  esac
  exit "$rc"
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# 1. 起被测库
# ---------------------------------------------------------------------------
if [ -n "${IMAGE}" ]; then
  log "启动容器 ${IMAGE}"
  # runner 上偶发 docker 网络驱动报错（failed to set up container networking），重试几次；
  # 每次重试前清掉半成品容器。宿主端口一律取临时端口段（32768-60999）以下的固定值。
  # shellcheck disable=SC2086
  run_ok=0
  for attempt in 1 2 3; do
    docker rm -f "${CONTAINER}" >/dev/null 2>&1 || true
    if docker run -d --name "${CONTAINER}" ${DOCKER_ARGS} "${IMAGE}"; then
      run_ok=1
      break
    fi
    if [ "${attempt}" -lt 3 ]; then
      log "容器启动失败，${attempt} 次，10 秒后重试"
      sleep 10
    fi
  done
  if [ "${run_ok}" != "1" ]; then
    log "ERROR: 容器启动失败（镜像 ${IMAGE}）"
    exit 1
  fi
  STARTED_CONTAINER=1
fi

if [ -n "${WAIT_PORT}" ]; then
  log "等待 127.0.0.1:${WAIT_PORT} 可连"
  for i in $(seq 1 60); do
    if (echo > "/dev/tcp/127.0.0.1/${WAIT_PORT}") >/dev/null 2>&1; then
      log "端口已就绪（第 ${i} 次探测）"
      break
    fi
    if [ "$i" -eq 60 ]; then
      log "ERROR: 120 秒内没有等到端口 ${WAIT_PORT}"
      exit 1
    fi
    sleep 2
  done
fi

if [ -n "${READY_LOG}" ] && [ "${STARTED_CONTAINER}" = "1" ]; then
  log "等待容器日志出现：${READY_LOG}"
  for i in $(seq 1 90); do
    # 先整段取回日志再匹配：`docker logs | grep -q` 在 grep 提前退出时会让 docker 收到 SIGPIPE，
    # pipefail 下整条管道判失败，出现「明明就绪却一直重试到超时」。
    container_logs="$(docker logs "${CONTAINER}" 2>&1 || true)"
    if printf '%s\n' "${container_logs}" | grep -qF "${READY_LOG}"; then
      log "服务已就绪（第 ${i} 次探测）"
      break
    fi
    if [ "$i" -eq 90 ]; then
      log "ERROR: 180 秒内容器日志里没有出现 '${READY_LOG}'"
      exit 1
    fi
    sleep 2
  done
fi

if [ "${SETTLE_SECONDS}" -gt 0 ]; then
  log "额外等待 ${SETTLE_SECONDS} 秒让服务完成内部初始化"
  sleep "${SETTLE_SECONDS}"
fi

# 部分库端口通了但实例还在初始化；这类库在 matrix 里用 SETUP_CMD 做真正的就绪确认
# （例如 SQL Server 重试建库、InfluxDB 2 / QuestDB 探 HTTP 接口）。
if [ -n "${SETUP_CMD}" ]; then
  log "执行 SETUP_CMD"
  bash -euo pipefail -c "${SETUP_CMD}"
fi

# ---------------------------------------------------------------------------
# 2. 找到构建产物并生成冒烟配置
# ---------------------------------------------------------------------------
DIST_DIR="$(find "${REPO_ROOT}/${MODULE}/target" -maxdepth 4 -type f -name benchmark.sh -print 2>/dev/null | head -n 1)"
if [ -z "${DIST_DIR}" ]; then
  log "ERROR: ${MODULE}/target 下找不到 benchmark.sh，构建产物不存在"
  exit 1
fi
DIST_DIR="$(dirname "${DIST_DIR}")"
log "使用发行包 ${DIST_DIR}"

cp -r "${DIST_DIR}/conf" "${WORK_DIR}/conf"
# 冒烟统一用最小规模：100 设备 × 10 传感器 × 24 轮。12 种操作等权（写 + 11 类查询），
# 每台设备各命中两轮，兼顾写入量与查询路径；LOOP 不能小于非零操作数，否则 ConfigDescriptor 直接报错。
# config.properties 里的同名键以最后一次出现为准，所以先写公共规模项、再写库专属项。
cat >>"${WORK_DIR}/conf/config.properties" <<'BASECONF'

# ---- CI 冒烟公共规模 ----
DEVICE_NUMBER=100
SENSOR_NUMBER=10
LOOP=24
BATCH_SIZE_PER_WRITE=1
DATA_CLIENT_NUMBER=1
SCHEMA_CLIENT_NUMBER=1
GROUP_NUMBER=1
# 13 项里最后一项 SET_OPERATION 的大多数模块走 IDatabase 默认实现直接抛 UnsupportedOperationException，
# 打开只会给每条腿加 4 个固定失败、没有信号，先置 0；其余 12 项（写 + 各类查询）等权。
OPERATION_PROPORTION=1:1:1:1:1:1:1:1:1:1:1:1:0
IS_DELETE_DATA=false
TEST_DATA_PERSISTENCE=None
BASECONF

printf '\n# ---- CI 冒烟库专属项 ----\n%s\n' "${SMOKE_CONF}" >>"${WORK_DIR}/conf/config.properties"

log "冒烟配置："
grep -vE '^\s*(#|$)' "${WORK_DIR}/conf/config.properties" | grep -E '^(DB_SWITCH|HOST|PORT|USERNAME|PASSWORD|DB_NAME|DEVICE_NUMBER|SENSOR_NUMBER|LOOP|BATCH_SIZE_PER_WRITE|DATA_CLIENT_NUMBER|SCHEMA_CLIENT_NUMBER|GROUP_NUMBER|OPERATION_PROPORTION|TOKEN|INFLUXDB_ORG)=' || true

# ---------------------------------------------------------------------------
# 3. 跑冒烟
# ---------------------------------------------------------------------------
log "开始压测"
set +e
( cd "${DIST_DIR}" && timeout 600 ./benchmark.sh -cf "${WORK_DIR}/conf" ) >"${WORK_DIR}/benchmark.log" 2>&1
RUN_RC=$?
set -e

if [ "${RUN_RC}" -eq 124 ]; then
  log "ERROR: 压测 600 秒超时"
  exit 1
fi
if [ "${RUN_RC}" -ne 0 ]; then
  log "ERROR: benchmark.sh 退出码 ${RUN_RC}"
  exit 1
fi

# ---------------------------------------------------------------------------
# 4. 校验结果矩阵
# ---------------------------------------------------------------------------
if ! grep -q 'Result Matrix' "${WORK_DIR}/benchmark.log"; then
  log "ERROR: 压测日志里没有 Result Matrix"
  exit 1
fi

# 行格式：%-25s 六列拼接（Operation okOperation okPoint failOperation failPoint throughput）
ROW="$(grep -m 1 -E '^INGESTION ' "${WORK_DIR}/benchmark.log" || true)"
if [ -z "${ROW}" ]; then
  log "ERROR: 结果矩阵里没有 INGESTION 行"
  exit 1
fi

field() { printf '%s' "$2" | awk -v s="$1" '{printf "%s", substr($0, s, 25)}' | tr -d ' '; }
OK_OP="$(field 26 "${ROW}")"
OK_POINT="$(field 51 "${ROW}")"
FAIL_OP="$(field 76 "${ROW}")"
FAIL_POINT="$(field 101 "${ROW}")"

log "INGESTION okOperation=${OK_OP} okPoint=${OK_POINT} failOperation=${FAIL_OP} failPoint=${FAIL_POINT}"

# 把整张操作矩阵回显到 CI 日志，从页面上就能看出这次实际覆盖了哪些操作、各自成败多少。
log "操作矩阵（okOp / okPoint / failOp / failPoint）："
while IFS= read -r row; do
  printf '  %-14s %-7s %-9s %-7s %s\n' \
    "$(printf '%s' "${row}" | awk '{print $1}')" \
    "$(field 26 "${row}")" "$(field 51 "${row}")" \
    "$(field 76 "${row}")" "$(field 101 "${row}")"
done <<< "$(grep -E '^[A-Z][A-Z0-9_]* ' "${WORK_DIR}/benchmark.log" || true)"

for value in "${OK_OP}" "${OK_POINT}" "${FAIL_OP}" "${FAIL_POINT}"; do
  case "${value}" in
    '' | *[!0-9]*)
      log "ERROR: 结果矩阵字段不是整数：'${value}'"
      exit 1
      ;;
  esac
done

if [ "${OK_POINT}" -le 0 ]; then
  log "ERROR: 写入成功点数为 0"
  exit 1
fi
if [ "${FAIL_OP}" -ne 0 ] || [ "${FAIL_POINT}" -ne 0 ]; then
  log "ERROR: 存在失败操作（failOperation=${FAIL_OP}, failPoint=${FAIL_POINT}）"
  exit 1
fi

log "冒烟通过：${OK_POINT} 个点写入成功，0 失败"
