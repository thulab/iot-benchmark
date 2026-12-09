#!/bin/bash

echo Starting iot-benchmark
if [ -z "${BENCHMARK_HOME}" ]; then
  BENCHMARK_HOME="$(cd "$(dirname "$0")" && pwd)" || exit 1
  export BENCHMARK_HOME
fi

exec "${BENCHMARK_HOME}/bin/startup.sh" "$@"
