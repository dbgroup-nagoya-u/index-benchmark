#!/bin/bash
set -euo pipefail

################################################################################
# Documents
################################################################################

BENCH_BIN=""
CONFIG_ENV=""
WORKSPACE_DIR="$(cd "$(dirname "${BASH_SOURCE:-${0}}")/.." && pwd)"

usage() {
  cat 1>&2 << EOS
Usage:
  ${BASH_SOURCE:-${0}} <bench_bin> <config>
Description:
  Run benchmark to measure throughput/latency with workloads based on the
  specified parameters. All the benchmark results are output in CSV format.
Arguments:
  <bench_bin>: A path to a binary file for benchmarking.
  <config>: A path to a configuration file for benchmarking.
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

if [ ${#} != 2 ]; then
  usage
fi

BENCH_BIN="${1}"
CONFIG_ENV="${2}"

if [ ! -f "${BENCH_BIN}" ]; then
  echo "There is no specified benchmark binary." 1>&2
  exit 1
fi
if [ ! -f "${CONFIG_ENV}" ]; then
  echo "There is no specified configuration file." 1>&2
  exit 1
fi

################################################################################
# Run benchmark
################################################################################

# prepare a temporary workload YAML and remove it on exit
TMP_WLD="$(mktemp --tmpdir index_bench-XXXXXXXX.yaml)"
trap 'rm -f "${TMP_WLD}"' EXIT

# run a benchmark program with the variety of parameters
# shellcheck source-path=SCRIPTDIR source=bench.env
source "${CONFIG_ENV}"
for IDX_SIZE in ${INDEX_SIZE_CANDIDATES}; do
  for W_RATIO in ${WRITE_RATIO_CANDIDATES}; do
    for SKEW in ${SKEW_CANDIDATES}; do
      for SCAN_SIZE in ${SCAN_SIZE_CANDIDATES}; do
        # create a temporary workload YAML
        R_RATIO=$(echo "1 - ${W_RATIO}" | bc | sed "s/^\./0./g")
        cat << EOS > "${TMP_WLD}"
workload: zipf

operations:
  - ratios: { ${READ_OP}: ${R_RATIO}, ${WRITE_OP}: ${W_RATIO} }
    scan_size: ${SCAN_SIZE}
    per_thread: false
    skew_parameter: ${SKEW}
    duration: ${DURATION}

vary_hot_spot: false

initialization:
  use_all_cores: true
  use_bulkload: false

dataset:
  type: integer
  src:
    type: simulation
    path: null
  num: ${IDX_SIZE}
  has_locality: true
EOS

        # format and output the benchmarking results
        "${WORKSPACE_DIR}/bin/measure.sh" \
          "${BENCH_BIN}" \
          "${CONFIG_ENV}" \
          "${TMP_WLD}" \
          | sed "s/^/${IDX_SIZE},${W_RATIO},${SKEW},${SCAN_SIZE},/g"
      done
    done
  done
done
