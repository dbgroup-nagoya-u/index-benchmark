#!/bin/bash
set -euo pipefail

################################################################################
# Documents
################################################################################

BENCH_BIN=""
WORKLOAD=""
CONFIG_ENV=""

usage() {
  cat 1>&2 << EOS
Usage:
  ${BASH_SOURCE:-${0}} <bench_bin> <config> <workload_yaml>
Description:
  Run benchmark to measure throughput/latency. All the benchmark results are
  output in CSV format.
Arguments:
  <bench_bin>: A path to a binary file for benchmarking.
  <config>: A path to a configuration file for benchmarking.
  <workload_yaml>: A path to a workload YAML file.
Options:
  -h: Show this message and exit.
EOS
  exit 1
}

################################################################################
# Parse options
################################################################################

while getopts h OPT
do
  case ${OPT} in
    h) usage
      ;;
    \?) usage
      ;;
  esac
done
shift $((OPTIND - 1))

################################################################################
# Parse arguments
################################################################################

if [ ${#} != 3 ]; then
  usage
fi

BENCH_BIN="${1}"
CONFIG_ENV="${2}"
WORKLOAD="${3}"

if [ ! -f "${BENCH_BIN}" ]; then
  echo "There is no specified benchmark binary." 1>&2
  exit 1
fi
if [ ! -f "${CONFIG_ENV}" ]; then
  echo "There is no specified configuration file." 1>&2
  exit 1
fi
if [ ! -f "${WORKLOAD}" ]; then
  echo "There is no specified workload YAML." 1>&2
  exit 1
fi

################################################################################
# Run benchmark
################################################################################

# shellcheck source-path=SCRIPTDIR source=bench.env
source "${CONFIG_ENV}"

BENCH_OPTS=("--csv" "--timeout" "${BENCH_TIME_OUT}" "--page-size" "${PAGE_SIZE:-4096}")
if [ -n "${SEED:-}" ]; then
  BENCH_OPTS+=("--seed" "${SEED}")
fi

for IMPL in ${IMPL_CANDIDATES}; do
  for THREAD_NUM in ${THREAD_CANDIDATES}; do
    for _ in $(seq "${BENCH_REPEAT_COUNT}"); do
      "${BENCH_BIN}" \
        "--${IMPL}" \
        "--num-thread" "${THREAD_NUM}" \
        "${BENCH_OPTS[@]}" \
        "${WORKLOAD}" \
        | sed "s/^/${IMPL},${THREAD_NUM},/g"
    done
  done
done
