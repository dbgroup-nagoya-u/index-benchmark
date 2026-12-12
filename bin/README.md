# Benchmark Scripts

- [Configuration](#configuration)
- [Measuring Performance](#measuring-performance)
    - [With a Workload File](#with-a-workload-file)
    - [Over Parameters](#over-parameters)
    - [Rows of Results](#rows-of-results)
    - [Binding CPUs and Memory](#binding-cpus-and-memory)
- [Plotting Results](#plotting-results)
    - [Basic Usage](#basic-usage)
    - [Outputting Figures at Once](#outputting-figures-at-once)

## Configuration

Both measurement scripts read parameters from a configuration file. Copy [`bench.env`](bench.env) and modify it as needed.

```bash
# competitors and the numbers of threads to be measured
THREAD_CANDIDATES="1 2 4 8"
IMPL_CANDIDATES="b-tree masstree-beta yakushima"

BENCH_REPEAT_COUNT="5"  # repeat each benchmark
BENCH_TIME_OUT=3600     # abort a benchmark after this duration [s]
PAGE_SIZE=4096          # a page size for competitors that receive one
SEED=""                 # a random seed (not specified if empty)
```

The remaining parameters (`INDEX_SIZE_CANDIDATES`, `WRITE_RATIO_CANDIDATES`, etc.) are used only by `run_over_params.sh`.

## Measuring Performance

Both scripts output results to stdout in CSV format without headers, and warnings/errors to stderr.

### With a Workload File

```bash
./bin/measure.sh ./build/run_bench ./bin/bench.env ./workload/ycsb_a.yaml > results.csv
```

Output columns: `impl,thread,metric,op,stat,value`

### Over Parameters

`run_over_params.sh` generates Zipf workloads for each combination of the index size, write ratio, skew parameter, and scan size in the configuration file.

```bash
./bin/run_over_params.sh ./build/run_bench ./bin/bench.env > results.csv
```

Output columns: `index_size,write_ratio,skew,scan_size,impl,thread,metric,op,stat,value`

### Rows of Results

| `metric`     | `op`                                    | `stat`                     | `value`        |
| ------------ | --------------------------------------- | -------------------------- | -------------- |
| `Throughput` | an operation (e.g., `Read`) or `Total`  | `Avg`                      | ops/s          |
| `Latency`    | an operation (e.g., `Read`) or `Total`  | a quantile (e.g., `0.99`)  | ns             |
| `Memory`     | `Used` or `Allocated`                   | `Total`                    | bytes          |

### Binding CPUs and Memory

Run the scripts with `numactl` (or other tools); the benchmark processes inherit its policies.

```bash
numactl -N 0 -m 0 ./bin/run_over_params.sh ./build/run_bench ./bin/bench.env > results.csv
```

## Plotting Results

[`plot.py`](plot.py) converts CSV files into SVG or PDF figures with [cpp-benchmark-plot](https://github.com/dbgroup-nagoya-u/cpp-benchmark/tree/main/tools/plot), a plotting tool shared among benchmarks with cpp-benchmark. This script gives it settings of this benchmark: column names of the above CSV files, axis labels of the columns, and the `memory` metric. See [its README](https://github.com/dbgroup-nagoya-u/cpp-benchmark/blob/main/tools/plot/README.md) for all the options, config files, display names, and figure styles. Dependencies (including cpp-benchmark-plot) are managed by [pipenv](https://pipenv.pypa.io/).

```bash
cd bin
pipenv install
pipenv run python plot.py --help
```

To run it outside `bin`, set `PIPENV_PIPFILE` (e.g., `PIPENV_PIPFILE=bin/Pipfile pipenv run python bin/plot.py ...`).

### Basic Usage

Specify a metric (`-y`), an x-axis (`-x`), and conditions (`--where`) for the other columns. Each value of `--series` (default: `impl`) is drawn as a line, bar, or box. Repeated results are averaged (see `--agg`). Figures are output as SVG files for slides by default; use `--format pdf` for PDF files for papers.

```bash
# throughput over the number of threads
pipenv run python plot.py results.csv -o throughput \
  -y throughput -x thread \
  --where write_ratio=0.05 skew=1.0

# P99 latency of read operations over skew parameters
pipenv run python plot.py results.csv -o p99_read \
  -y latency:Read:0.99 -x skew \
  --where thread=8 write_ratio=0.05

# latency box plots for each operation (listed in order of `--where op=...`)
pipenv run python plot.py results.csv -o latency_box_op \
  --kind box -y latency -x op \
  --where thread=8 write_ratio=0.05 skew=1.0 op=Read,Update

# memory usage over the number of threads
pipenv run python plot.py results.csv -o memory \
  -y memory -x thread \
  --where write_ratio=0.05 skew=1.0
```

Metrics for `-y`:

- `throughput[:OP]`: throughput of `OP` (default: `Total`).
- `latency[:OP]:QUANTILE`: latency at a quantile (e.g., `latency:0.999`).
- `latency[:OP]`: latency distribution with `-x percentile` or `--kind box`.
- `memory[:Used|Allocated]`: memory usage (requires `--mem_usage` results).

### Outputting Figures at Once

[`figures.yaml`](figures.yaml) lists typical figures of results by `run_over_params.sh` (`out/results.csv`), which are output at once by `--config`.

```bash
# output all figures
pipenv run python plot.py --config figures.yaml

# output only figures whose output paths contain any of given texts
pipenv run python plot.py --config figures.yaml --only p99 legend
```
