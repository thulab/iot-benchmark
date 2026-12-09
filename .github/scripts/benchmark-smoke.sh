#!/usr/bin/env bash
#
# 对单个数据库模块跑一段 iot-benchmark 冒烟：起库 -> 纯写一轮 -> 查询一轮 -> 校验结果矩阵。
#
# 入参全部走环境变量，由 .github/workflows/db-smoke-test.yml 的 matrix 提供：
#   MODULE          Maven 模块目录名（如 iotdb-2.0）
#   IMAGE           被测库镜像，空表示嵌入式库（SQLite）不需要起容器
#   DOCKER_ARGS     docker run 的额外参数（端口映射、环境变量、资源限制）
#   WAIT_PORT       等待容器端口可连的端口，空则跳过等待
#   READY_LOG       容器日志里出现即视为就绪的字符串（端口先于服务就绪的库用），可空
#   SETUP_CMD       起库后、压测前执行的命令（应用层就绪探测、预建库），可空
#   SETTLE_SECONDS  等端口/就绪后额外等待的秒数（就绪不可观测的库用），默认 0
#   FLUSH_CMD       两轮之间执行的命令（强制刷盘/提交），可空
#   PASS_GAP_SECONDS 两轮之间的固定等待秒数，默认 3
#   ALLOW_FAIL_OPS  该库已知不支持、允许失败的操作名，逗号或空格分隔，默认空
#   EXPECT_OPS      覆盖第一轮期望的成功写入次数，默认按生效配置算（DEVICE_NUMBER × LOOP）
#   EXPECT_POINTS   覆盖第一轮期望的成功写入点数，默认按生效配置算（× SENSOR_NUMBER × BATCH_SIZE_PER_WRITE）
#   REQUIRED_OPS    第二轮必须被执行到的查询操作名，默认 11 类（不含 SET_OPERATION）
#   REQUIRE_QUERY_POINTS 是否要求第二轮真的查到数据（默认 true）；模块查询路径本身
#                   还没调通、暂时只验证「不报错」的腿可以关掉，必须在 matrix 里写明原因
#   SMOKE_CONF      追加到 config.properties 的多行配置
#
# 退出码 0 表示冒烟通过；任何一项断言失败都返回 1，并把压测日志尾部打到 stdout。
#
# 为什么分两轮：操作是按权重随机抽的（见 OperationController），单轮 24 次抽样里
# INGESTION 有百分之十几的概率一次都不出现，那样就没写到数据、查询也查不到东西。
# 第一轮把比例设成纯写，保证一定写入；第二轮只跑 11 类查询，读第一轮写下的数据。

set -euo pipefail

MODULE="${MODULE:?MODULE 必须设置}"
IMAGE="${IMAGE:-}"
DOCKER_ARGS="${DOCKER_ARGS:-}"
WAIT_PORT="${WAIT_PORT:-}"
READY_LOG="${READY_LOG:-}"
SETUP_CMD="${SETUP_CMD:-}"
SETTLE_SECONDS="${SETTLE_SECONDS:-0}"
ALLOW_FAIL_OPS="${ALLOW_FAIL_OPS:-}"
FLUSH_CMD="${FLUSH_CMD:-}"
PASS_GAP_SECONDS="${PASS_GAP_SECONDS:-3}"
SMOKE_START_TIME_NOW="${SMOKE_START_TIME_NOW:-0}"
REQUIRE_QUERY_POINTS="${REQUIRE_QUERY_POINTS:-true}"
EXPECT_OPS_OVERRIDE="${EXPECT_OPS_OVERRIDE:-${EXPECT_OPS:-}}"
EXPECT_POINTS_OVERRIDE="${EXPECT_POINTS_OVERRIDE:-${EXPECT_POINTS:-}}"
REQUIRED_OPS="${REQUIRED_OPS:-PRECISE_POINT TIME_RANGE VALUE_RANGE AGG_RANGE AGG_VALUE AGG_RANGE_VALUE GROUP_BY LATEST_POINT RANGE_QUERY_DESC VALUE_RANGE_QUERY_DESC GROUP_BY_DESC}"
SMOKE_CONF="${SMOKE_CONF:?SMOKE_CONF 必须设置}"
# 逗号、Tab、换行都当成空格，避免 matrix 里写成 "A, B" 时匹配不上。
ALLOW_FAIL_OPS_NORM="$(printf '%s' "${ALLOW_FAIL_OPS}" | tr ',\t\n' '   ' | tr -s ' ' | sed 's/^ *//;s/ *$//')"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK_DIR="$(mktemp -d)"
CONTAINER="iot-benchmark-smoke-${MODULE//[^a-zA-Z0-9]/_}"
STARTED_CONTAINER=0
DIST_DIR=""
case "${SMOKE_START_TIME_NOW}" in
1 | true | yes)
    # 取当前时刻：VictoriaMetrics 默认只保留 1 个月，2022 年的数据会被直接丢弃。
    # 刚写入的数据有约 30 秒不可查窗口，靠 matrix 里的 FLUSH_CMD 强制刷盘绕过。
    SMOKE_START_TIME="$(date -u +%Y-%m-%dT%H:%M:%S+00:00)"
    ;;
*) SMOKE_START_TIME="" ;;
esac
export CONTAINER

log() { echo "[smoke] $*"; }

dump_logs() {
  if [ -n "${DIST_DIR}" ]; then
    for f in "${DIST_DIR}"/logs/log_error.log "${DIST_DIR}"/logs/log_warn.log; do
      if [ -f "${f}" ]; then
        log "===== ${f#"${DIST_DIR}"/} (tail 80) ====="
        tail -80 "${f}"
      fi
    done
  fi
  for f in "${WORK_DIR}"/benchmark-*.log; do
    if [ -f "${f}" ]; then
      log "===== $(basename "${f}") (tail 120) ====="
      tail -n 120 "${f}" || true
    fi
  done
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
  # 端口可连不代表库可用：docker 的 userland-proxy 在容器一起来就接受宿主机连接。
  # 容器腿必须另有应用层就绪信号，这里只当早期门禁；漏配的腿由下面的作业兜底检查。
  if [ "${STARTED_CONTAINER}" = "1" ] && [ -z "${READY_LOG}" ] && [ -z "${SETUP_CMD}" ] \
    && [ "${SETTLE_SECONDS}" -eq 0 ]; then
    log "WARN: 该腿只有端口探测、没有应用层就绪信号，可能过早开始压测"
  fi
fi

if [ -n "${READY_LOG}" ] && [ "${STARTED_CONTAINER}" = "1" ]; then
  log "等待容器日志出现：${READY_LOG}"
  for i in $(seq 1 90); do
    # 容器直接退出时不必空等，立刻报出真实原因。
    if ! docker inspect -f '{{.State.Running}}' "${CONTAINER}" 2>/dev/null | grep -q true; then
      log "ERROR: 容器已退出，等不到 '${READY_LOG}'"
      exit 1
    fi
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

# 端口通了但实例还在初始化时，用 SETUP_CMD 做真正的就绪确认
# （例如 SQL Server 重试建库、InfluxDB 2 / QuestDB / VictoriaMetrics 探 HTTP 接口）。
if [ -n "${SETUP_CMD}" ]; then
  log "执行 SETUP_CMD"
  timeout 300 bash -euo pipefail -c "${SETUP_CMD}"
fi

# ---------------------------------------------------------------------------
# 2. 找到构建产物
# ---------------------------------------------------------------------------
# 用 -print -quit 而不是 `| head -n 1`：后者在匹配到多个文件时 head 提前退出，
# find 收到 SIGPIPE 返回 141，pipefail 下会让整条赋值语句无声失败。
DIST_BENCHMARK="$(find "${REPO_ROOT}/${MODULE}/target" -maxdepth 4 -type f -name benchmark.sh -print -quit 2>/dev/null || true)"
if [ -z "${DIST_BENCHMARK}" ]; then
  log "ERROR: ${MODULE}/target 下找不到 benchmark.sh，构建产物不存在"
  exit 1
fi
DIST_DIR="$(dirname "${DIST_BENCHMARK}")"
log "使用发行包 ${DIST_DIR}"

# ---------------------------------------------------------------------------
# 3. 生成配置并跑压测
# ---------------------------------------------------------------------------
make_conf() {
  local loop="$1" proportion="$2" create_schema="$3"
  rm -rf "${WORK_DIR}/conf"
  cp -r "${DIST_DIR}/conf" "${WORK_DIR}/conf"
  # 冒烟统一用最小规模：100 设备 × 10 传感器。
  # config.properties 里的同名键以最后一次出现为准，所以先写公共规模项、再写库专属项。
  cat >>"${WORK_DIR}/conf/config.properties" <<BASECONF

# ---- CI 冒烟公共规模 ----
DEVICE_NUMBER=100
SENSOR_NUMBER=10
LOOP=${loop}
BATCH_SIZE_PER_WRITE=1
DATA_CLIENT_NUMBER=1
SCHEMA_CLIENT_NUMBER=1
GROUP_NUMBER=1
# 13 项里最后一项 SET_OPERATION 的大多数模块走 IDatabase 默认实现直接抛 UnsupportedOperationException，
# 打开只会给每条腿加若干个固定失败、没有信号，置 0。
OPERATION_PROPORTION=${proportion}
# 第二轮沿用第一轮建的 schema：多数模块的 registerSchema 不可重入，重建会报 already exists
CREATE_SCHEMA=${create_schema}
IS_DELETE_DATA=false
TEST_DATA_PERSISTENCE=None
BASECONF
  printf '\n# ---- CI 冒烟库专属项 ----\n%s\n' "${SMOKE_CONF}" >>"${WORK_DIR}/conf/config.properties"
  # 有些库会丢弃过老的样本（VictoriaMetrics 默认只保留 1 个月），默认的 2022 年起始时间
  # 写进去等于没写，第二轮自然查不到数据。两轮必须用同一个起始时间，否则第二轮的时间窗
  # 会整体落到第一轮数据之后。
  if [ -n "${SMOKE_START_TIME:-}" ]; then
    printf '\n# ---- CI 冒烟：固定的起始时间 ----\nSTART_TIME=%s\n' \
      "${SMOKE_START_TIME}" >>"${WORK_DIR}/conf/config.properties"
  fi
}

run_benchmark() {
  local label="$1" logfile="${WORK_DIR}/benchmark-${1}.log"
  set +e
  ( cd "${DIST_DIR}" && timeout -k 30 300 ./benchmark.sh -cf "${WORK_DIR}/conf" ) >"${logfile}" 2>&1
  local rc=$?
  set -e
  if [ "${rc}" -eq 124 ] || [ "${rc}" -eq 137 ]; then
    log "ERROR: ${label} 压测 300 秒超时"
    exit 1
  fi
  if [ "${rc}" -ne 0 ]; then
    log "ERROR: ${label} benchmark.sh 退出码 ${rc}"
    exit 1
  fi
}

# 结果矩阵到延迟矩阵之间才是「操作 / 成功数 / 失败数」那张表，后面那张延迟矩阵同样有
# 以操作名开头的行，按行首匹配会把百分位数字误当成失败数。
matrix_rows() {
  awk '/Result Matrix/{f=1; next} /Latency \(ms\) Matrix/{f=0} f' "$1" |
    awk 'NF >= 5 && $1 ~ /^[A-Z][A-Z0-9_]*$/ {print}'
}

# 校验结果矩阵。
#   write：必须真的写入，且成功操作数与点数和规模吻合；
#   query：每类查询都必须至少执行过一次，且至少有一条查询真的返回了数据。
assert_matrix() {
  local label="$1" logfile="$2" mode="$3"
  local rows row op ok_op ok_point fail_op fail_point field
  local count=0 failed=0 attempted=" " query_points=0 ingestion_seen=0
  local ingestion_ops="" ingestion_points="" time_range_points=-1

  rows="$(matrix_rows "${logfile}" || true)"
  if [ -z "${rows}" ]; then
    log "ERROR: ${label} 日志里没有结果矩阵"
    exit 1
  fi

  log "${label} 操作矩阵（okOp / okPoint / failOp / failPoint）："
  while IFS= read -r row; do
    read -r op ok_op ok_point fail_op fail_point _ <<<"${row}" || true
    printf '  %-24s %-8s %-10s %-8s %s\n' "${op}" "${ok_op}" "${ok_point}" "${fail_op}" "${fail_point}"
    # 每列单独校验：拼在一起时空串不含非数字，会被当成合法整数放过去。
    for field in "${ok_op}" "${ok_point}" "${fail_op}" "${fail_point}"; do
      if ! [[ "${field}" =~ ^[0-9]+$ ]]; then
        log "ERROR: ${label} 矩阵字段不是整数：'${row}'"
        exit 1
      fi
    done
    count=$((count + 1))
    if [ "$((ok_op + fail_op))" -gt 0 ]; then
      attempted="${attempted}${op} "
    fi
    if [ "${fail_op}" -ne 0 ] || [ "${fail_point}" -ne 0 ]; then
      case " ${ALLOW_FAIL_OPS_NORM} " in
        *" ${op} "*)
          # 豁免只对「一次都没成功」成立：有成功有失败说明这条路径本身有 bug，
          # 不是库不支持，不能一起放过。
          if [ "${ok_op}" -gt 0 ]; then
            log "ERROR: ${label} 操作 ${op} 有成功也有失败（okOperation=${ok_op}, failOperation=${fail_op}），不是不支持"
            failed=1
          else
            log "  允许失败（matrix 里声明该库不支持 ${op}）"
          fi
          ;;
        *)
          log "ERROR: ${label} 操作 ${op} 失败（failOperation=${fail_op}, failPoint=${fail_point}）"
          failed=1
          ;;
      esac
    elif case " ${ALLOW_FAIL_OPS_NORM} " in *" ${op} "*) true ;; *) false ;; esac; then
      if [ "${ok_op}" -gt 0 ]; then
        log "  提示：${op} 在豁免名单里但本次全部成功，可以考虑从 matrix 移除"
      fi
    fi
    case "${op}" in
      TIME_RANGE) time_range_points="${ok_point}" ;;
      AGG_RANGE) : ;;
    esac
    if [ "${op}" = "INGESTION" ]; then
      ingestion_seen=1
      ingestion_ops="${ok_op}"
      ingestion_points="${ok_point}"
    elif ! case " ${ALLOW_FAIL_OPS_NORM} " in *" ${op} "*) true ;; *) false ;; esac; then
      query_points=$((query_points + ok_point))
    fi
  done <<<"${rows}"

  if [ "${mode}" = "write" ]; then
    if [ "${ingestion_seen}" -ne 1 ]; then
      log "ERROR: ${label} 结果矩阵里没有 INGESTION 行"
      exit 1
    fi
    if [ "${ingestion_ops}" -ne "${EXPECT_OPS}" ] || [ "${ingestion_points}" -ne "${EXPECT_POINTS}" ]; then
      log "ERROR: ${label} 写入规模不符：期望 ${EXPECT_OPS} 次 / ${EXPECT_POINTS} 点，实际 ${ingestion_ops} 次 / ${ingestion_points} 点"
      failed=1
    fi
  else
    local missing=""
    for op in ${REQUIRED_OPS}; do
      case " ${attempted} " in
        *" ${op} "*) ;;
        *) missing="${missing} ${op}" ;;
      esac
    done
    if [ -n "${missing}" ]; then
      log "ERROR: ${label} 这些操作一次都没执行：${missing}"
      failed=1
    fi
    # 只校验「没有失败」不够：查询全部返回空结果同样是假通过。
    if [ "${query_points}" -le 0 ]; then
      log "ERROR: ${label} 所有查询的成功点数都是 0，第二轮很可能查到了空结果"
      failed=1
    fi
    # 至少 TIME_RANGE 这一类必须真的取到点，否则「某几类查空、别的类有数据」仍会被放过。
    # 不去逐类要求 okPoint>0：部分模块（VictoriaMetrics）的 AGG_RANGE 在冒烟规模下本来就
    # 可能返回 0 点，逐类断言会把模块行为差异当成 CI 失败。
    if [ "${REQUIRE_QUERY_POINTS}" = "false" ]; then
      log "  提示：该腿关闭了「必须查到数据」的校验（matrix 里 require_query_points=false）"
    elif [ "${time_range_points}" -le 0 ]; then
      log "ERROR: ${label} TIME_RANGE 没有返回任何数据点（okPoint=${time_range_points}）"
      failed=1
    fi
  fi

  if [ "${count}" -lt 8 ]; then
    log "ERROR: ${label} 结果矩阵只有 ${count} 行，覆盖的操作太少"
    failed=1
  fi
  if [ "${failed}" -ne 0 ]; then
    exit 1
  fi
}

# 期望规模按最终生效的配置算：matrix 的 conf 里若覆盖了 DEVICE_NUMBER / LOOP 等，
# 写死的 600/6000 会误报。
conf_value() {
  grep -E "^$1=" "$2" | tail -1 | cut -d= -f2-
}

log "===== 第一轮：纯写入 ====="
make_conf 6 "1:0:0:0:0:0:0:0:0:0:0:0:0" true
CONF_FILE="${WORK_DIR}/conf/config.properties"
if [ -n "${EXPECT_OPS_OVERRIDE}" ]; then
  EXPECT_OPS="${EXPECT_OPS_OVERRIDE}"
else
  EXPECT_OPS="$(( $(conf_value DEVICE_NUMBER "${CONF_FILE}") * $(conf_value LOOP "${CONF_FILE}") ))"
fi
if [ -n "${EXPECT_POINTS_OVERRIDE}" ]; then
  EXPECT_POINTS="${EXPECT_POINTS_OVERRIDE}"
else
  EXPECT_POINTS="$(( EXPECT_OPS * $(conf_value SENSOR_NUMBER "${CONF_FILE}") * $(conf_value BATCH_SIZE_PER_WRITE "${CONF_FILE}") ))"
fi
log "第一轮期望写入 ${EXPECT_OPS} 次 / ${EXPECT_POINTS} 点"
run_benchmark write
assert_matrix "纯写入" "${WORK_DIR}/benchmark-write.log" write

# 两轮之间给库一点时间把第一轮的数据变成可查：VictoriaMetrics 有内存缓冲，
# QuestDB 的 WAL 表也是异步应用，不等就会查到空集。
if [ -n "${FLUSH_CMD}" ]; then
  log "执行 FLUSH_CMD"
  eval "${FLUSH_CMD}"
fi
sleep "${PASS_GAP_SECONDS}"

# 第二轮只跑查询：再写一遍会和第一轮落在同一批主键上（START_TIME 固定），
# 各库对重复主键的处理不一致（SQLite 直接报 table 冲突、TimescaleDB 报 relation 冲突），
# 与其冒着误报的风险，不如让第二轮只读第一轮写下的数据。
# 操作由固定种子（客户端 id）决定，DATA_CLIENT_NUMBER=1 时两轮的抽取序列是确定的，
# LOOP=24 恰好覆盖全部 11 类。改 LOOP 或比例时要重新确认覆盖：覆盖不足会直接报红。
log "===== 第二轮：11 类查询 ====="
make_conf 24 "0:1:1:1:1:1:1:1:1:1:1:1:0" false
run_benchmark mix
assert_matrix "查询" "${WORK_DIR}/benchmark-mix.log" query

log "冒烟通过：写入规模吻合，查询全部执行且拿到数据，除豁免项外无失败"
