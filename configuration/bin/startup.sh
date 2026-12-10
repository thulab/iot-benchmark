#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

show_help() {
  echo "Usage: benchmark.sh [-cf configuration_directory] [-heapsize HEAP_SIZE] [-maxheapsize MAX_HEAP_SIZE]"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      show_help
      exit 0
      ;;
    -cf|-heapsize|-maxheapsize)
      if [[ $# -lt 2 || -z "$2" || "$2" == -* ]]; then
        echo "$1 requires a value." >&2
        exit 1
      fi
      case "$1" in
        -cf) benchmark_conf="$2" ;;
        -heapsize) HEAP_NEWSIZE="$2" ;;
        -maxheapsize) MAX_HEAP_SIZE="$2" ;;
      esac
      shift 2
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

if [[ -n "$JAVA_HOME" ]]; then
  JAVA=""
  for java in "$JAVA_HOME"/bin/java "$JAVA_HOME"/bin/amd64/java; do
    if [[ -x "$java" ]]; then
      JAVA="$java"
      break
    fi
  done
else
  JAVA="$(command -v java)"
fi
if [[ -z "$JAVA" ]]; then
  echo "Unable to find java executable. Check JAVA_HOME and PATH." >&2
  exit 1
fi

if [[ -z "${BENCHMARK_HOME}" ]]; then
  BENCHMARK_HOME="$(cd "$(dirname "$0")/.." && pwd)" || exit 1
  export BENCHMARK_HOME
fi
benchmark_conf="${benchmark_conf:-${BENCHMARK_HOME}/conf}"
if [[ ! -f "${benchmark_conf}/config.properties" ]]; then
  echo "Configuration file not found: ${benchmark_conf}/config.properties" >&2
  exit 1
fi

case "$(uname -s)" in
  MINGW*|MSYS*)
    CP_SEP=";"
    CP_HOME="$(cd "${BENCHMARK_HOME}" && pwd -W)" || exit 1
    benchmark_conf="$(cd "${benchmark_conf}" && pwd -W)" || exit 1
    ;;
  *)
    CP_SEP=":"
    CP_HOME="${BENCHMARK_HOME}"
    ;;
esac

echo "Using configuration directory: ${benchmark_conf}"
if [[ -d "${BENCHMARK_HOME}/lib/core" ]]; then
  CORE_LIBS="${CP_HOME}/lib/core/*"
  CLASSPATH=$("$JAVA" -cp "${CORE_LIBS}" cn.edu.tsinghua.iot.benchmark.DistributionClasspath     "${benchmark_conf}" "${CP_HOME}/lib") || exit $?
else
  CLASSPATH="${CP_HOME}/lib/*${CP_SEP}${benchmark_conf}"
fi

JAVA_ARGS=(-Duser.timezone=GMT+8 "-Dlogback.configurationFile=${benchmark_conf}/logback.xml")
if [[ -n "$MAX_HEAP_SIZE" ]]; then
  JAVA_ARGS+=("-Xmx${MAX_HEAP_SIZE}")
fi
if [[ -n "$HEAP_NEWSIZE" ]]; then
  JAVA_ARGS+=("-Xms${HEAP_NEWSIZE}")
fi
exec "$JAVA" "${JAVA_ARGS[@]}" -cp "$CLASSPATH" cn.edu.tsinghua.iot.benchmark.App -cf "$benchmark_conf"
