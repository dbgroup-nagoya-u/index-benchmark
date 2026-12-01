# Benchmark Scripts

- [Configuration](#configuration)
- [Measuring Performance](#measuring-performance)
- [Plotting Results](#plotting-results)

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

[`plot.py`](plot.py) converts CSV files into PDF figures for papers. Dependencies are managed by [pipenv](https://pipenv.pypa.io/).

```bash
cd bin
pipenv install
pipenv run python plot.py --help
```

To run it outside `bin`, set `PIPENV_PIPFILE` (e.g., `PIPENV_PIPFILE=bin/Pipfile pipenv run python bin/plot.py ...`).

### Basic Usage

Specify a metric (`-y`), an x-axis (`-x`), and conditions (`--where`) for the other columns. Each value of `--series` (default: `impl`) is drawn as a line, bar, or box. Repeated results are averaged (see `--agg`).

```bash
# throughput over the number of threads
pipenv run python plot.py results.csv -y throughput -x thread --logx \
  --where write_ratio=0.05 skew=1.0 -o throughput.pdf

# P99 latency of read operations over skew parameters as a bar chart
pipenv run python plot.py results.csv -y latency:Read:0.99 -x skew --kind bar \
  --where thread=8 write_ratio=0.05 -o p99_read.pdf

# latency distribution
pipenv run python plot.py results.csv -y latency -x percentile \
  --where thread=8 write_ratio=0.05 skew=1.0 -o latency_dist.pdf

# latency box plots (whiskers: P0.01/P99.99, box: P25/P75, line: P50)
pipenv run python plot.py results.csv -y latency -x thread --kind box \
  --where write_ratio=0.05 skew=1.0 -o latency_box.pdf

# latency box plots for each operation (listed in order of `--where op=...`)
pipenv run python plot.py results.csv -y latency -x op --kind box \
  --where thread=8 write_ratio=0.05 skew=1.0 op=Read,Update -o latency_box_op.pdf

# one bar/box per index (colored as the legend)
pipenv run python plot.py results.csv -y throughput -x impl --series none --kind bar \
  --where thread=8 write_ratio=0.05 skew=1.0 -o throughput_impl.pdf
```

Metrics for `-y`:

- `throughput[:OP]`: throughput of `OP` (default: `Total`).
- `latency[:OP]:QUANTILE`: latency at a quantile (e.g., `latency:0.999`).
- `latency[:OP]`: latency distribution with `-x percentile` or `--kind box`.
- `memory[:Used|Allocated]`: memory usage (requires `--mem_usage` results).

To compare operations in one figure, use `op` as `-x` or `--series` and omit `OP` in `-y` (e.g., `-y latency:0.99 -x op`). Select operations by `--where op=...`, which also fixes their order on the x-axis; otherwise, they appear in order of the input files (including `Total`).

If some columns other than `-x` and `--series` still have multiple values, `plot.py` reports them; fix them by `--where` (e.g., `--where impl=b-tree,yakushima thread=8`).

### Sharing Legends among Figures

```bash
# figures without legends
pipenv run python plot.py results.csv -y throughput -x thread --legend none ... -o a.pdf

# only a legend in one row
pipenv run python plot.py results.csv -y throughput -x thread --legend-only ... -o legend.pdf
```

### Display Names

A YAML file given by `--labels` renames series values and axes. The order of series in this file also fixes their order and styles (colors, markers, and hatches) among figures.

```yaml
series:
  b-tree: B$^+$-tree
  masstree-beta: Masstree
  yakushima: Yakushima
axis:
  thread: Number of threads
  y: Throughput  # the y-axis label without units
```

### Figure Styles

- The default width is one column of ACM two-column formats (`--width acm`); use `--width ieee` or a length such as `--width 80mm`.
- The height is `--aspect` (default: `0.6`) times the width, or `--height`.
- Units of the y-axis are chosen automatically (e.g., Mops/s, µs); fix them by `--y-unit`.
- Series are colored by the Okabe-Ito palette (with gray instead of yellow) and also distinguished by markers, line styles, and hatches for grayscale printing. Bars and boxes are filled with 80% of the colors (`FILL_RATIO`) to lighten them.
- Fonts and other settings are defined in `STYLE` at the head of `plot.py`. The default font is Linux Libertine O (or Libertinus Serif), the body font of ACM formats such as PACMMOD (e.g., `sudo apt install fonts-linuxlibertine`); STIX, a Times-like font bundled with matplotlib, is used if neither is installed.
- Fonts with CFF outlines are converted into TrueType ones and cached in the matplotlib cache directory (e.g., `~/.cache/matplotlib`), because matplotlib embeds them into PDF files incorrectly. Remove the cache directory if installed fonts are not found.
