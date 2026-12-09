# Benchmark Scripts

- [Configuration](#configuration)
- [Measuring Performance](#measuring-performance)
    - [With a Workload File](#with-a-workload-file)
    - [Over Parameters](#over-parameters)
    - [Rows of Results](#rows-of-results)
    - [Binding CPUs and Memory](#binding-cpus-and-memory)
- [Plotting Results](#plotting-results)
    - [Basic Usage](#basic-usage)
    - [Throughput](#throughput)
    - [Latency](#latency)
    - [Metrics on Both Axes](#metrics-on-both-axes)
    - [Sharing Legends among Figures](#sharing-legends-among-figures)
    - [Outputting Figures at Once](#outputting-figures-at-once)
    - [Display Names](#display-names)
    - [Figure Styles](#figure-styles)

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

[`plot.py`](plot.py) converts CSV files into SVG or PDF figures for papers. Dependencies are managed by [pipenv](https://pipenv.pypa.io/).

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
pipenv run python plot.py results.csv -o throughput \
  -y throughput -x thread \
  --where write_ratio=0.05 skew=1.0
```

Metrics for `-y`:

- `throughput[:OP]`: throughput of `OP` (default: `Total`).
- `latency[:OP]:QUANTILE`: latency at a quantile (e.g., `latency:0.999`).
- `latency[:OP]`: latency distribution with `-x percentile` or `--kind box`.
- `memory[:Used|Allocated]`: memory usage (requires `--mem_usage` results).

Figures are output as SVG files by default; use `--format pdf` for PDF files. The extension of the format is appended to `-o` unless it already has one (e.g., `-o throughput` gives `throughput.svg`), and an output path with the extension of another format is reported as an error.

If some columns other than `-x` and `--series` still have multiple values, `plot.py` reports them; fix them by `--where` (e.g., `--where impl=b-tree,yakushima thread=8`).

### Throughput

```bash
# throughput over the number of threads on a log2-scale x-axis
pipenv run python plot.py results.csv -o throughput_logx \
  -y throughput -x thread --logx \
  --where write_ratio=0.05 skew=1.0

# update throughput over the number of threads
pipenv run python plot.py results.csv -o throughput_update \
  -y throughput:Update -x thread \
  --where write_ratio=0.05 skew=1.0

# throughput over skew parameters
pipenv run python plot.py results.csv -o throughput_skew \
  -y throughput -x skew \
  --where write_ratio=0.05 thread=8
```

### Latency

```bash
# P99 latency of read operations over skew parameters
pipenv run python plot.py results.csv -o p99_read \
  -y latency:Read:0.99 -x skew \
  --where thread=8 write_ratio=0.05

# latency distribution of update operations
pipenv run python plot.py results.csv -o latency_dist \
  -y latency:Update -x percentile \
  --where thread=8 write_ratio=0.05 skew=1.0
```

#### Box Plots

Box plots show P0.01/P99.99 as whiskers, P25/P75 as boxes, and P50 as lines by default (see `--box-quantiles`).

```bash
# box plots of update latency
pipenv run python plot.py results.csv -o latency_box \
  --kind box -y latency:Update -x impl --series none \
  --where thread=8 write_ratio=0.05 skew=1.0
```

To compare operations in one figure, use `op` as `-x` or `--series` and omit `OP` in `-y` (e.g., `--kind box -y latency -x op`). Select operations by `--where op=...`, which also fixes their order on the x-axis; otherwise, they appear in order of the input files (including `Total`).

```bash
# latency box plots for each operation (listed in order of `--where op=...`)
pipenv run python plot.py results.csv -o latency_box_op \
  --kind box -y latency -x op \
  --where thread=8 write_ratio=0.05 skew=1.0 op=Read,Update
```

### Metrics on Both Axes

To compare two metrics like recall/latency curves of approximate nearest neighbor search, specify metrics for both `-x` and `-y` in the same format, and give a column to `--along`. Points of each series are connected in ascending order of the `--along` column, and `--annotate` writes its values beside the points. With `--along`, `--logx` uses a log10-scale x-axis.

```bash
# read/update throughput of each index over the number of threads
pipenv run python plot.py results.csv -o rw_throughput \
  -x throughput:Read -y throughput:Update --along thread --annotate \
  --where write_ratio=0.05 skew=1.0
```

### Sharing Legends among Figures

Output figures without legends and a legend in one row separately, and then arrange them in a paper or slides. SVG figures have no legends by default, so `--legend none` is needed only for PDF figures.

```bash
# figures without legends
pipenv run python plot.py results.csv -o throughput \
  -y throughput -x thread --legend none \
  --where write_ratio=0.05 skew=1.0

# only a legend in one row
pipenv run python plot.py results.csv -o legend \
  -y throughput -x thread --legend-only \
  --where write_ratio=0.05 skew=1.0
```

### Outputting Figures at Once

A YAML file given by `--config` lists figures to output them at once (e.g., after measuring performance again). Each key is an option name without leading hyphens (`-` replaced by `_`), and top-level options are shared among figures.

```yaml
# figures.yaml (paths are relative to this file)
csv: results.csv  # a list for multiple files
labels: labels.yaml
legend: none
format: pdf  # svg (default) or pdf
where: {write_ratio: 0.05}

figures:
  - output: fig/throughput_skew{skew}
    y: throughput
    x: thread
    logx: true
    foreach:
      skew: [0.0, 1.0]
  - output: fig/p99_{op}
    y: latency:{op}:0.99
    x: thread
    where: {skew: 1.0}
    foreach:
      op: [Read, Update]
  - output: fig/latency_box_op
    kind: box
    y: latency
    x: op
    where: {thread: 8, skew: 1.0, op: [Read, Update]}
  - output: fig/legend
    y: throughput
    x: thread
    where: {skew: 1.0}
    legend_only: true
```

```bash
# output all figures
pipenv run python plot.py --config figures.yaml

# output only figures whose output paths contain any of given texts
pipenv run python plot.py --config figures.yaml --only p99 legend
```

- Options of each figure override top-level ones, except that conditions of `where` are concatenated.
- Output paths can omit extensions, which are appended according to `format` (e.g., `format: pdf` for all figures).
- `where` is a list of conditions (e.g., `[thread=8, "op=Read,Update"]`) or a mapping from columns to values (e.g., `{thread: 8, op: [Read, Update]}`). Quote conditions with commas in a flow sequence, because YAML splits them.
- `true` gives a flag (e.g., `logx: true`), and `false` disables it (e.g., `logy: false` for `--no-logy`).
- `foreach` maps columns to values, and a figure is output for each combination of them. The output path must embed all the columns (e.g., `{skew}`).
- Values of `foreach` are also embedded in `x` and `y` if they have placeholders (e.g., `latency:{op}:0.99` for `op`); otherwise, they are added to `where` as conditions.
- All figures are output again for each run. Failed figures are reported at the end without stopping the others.

### Display Names

A YAML file given by `--labels` renames series values and axes. The order of series in this file also fixes their order and styles (colors, markers, and hatches) among figures.

```yaml
series:
  b-tree: B$^+$-tree
  masstree-beta: Masstree
  yakushima: Yakushima
axis:
  thread: Number of threads
  x: Read throughput  # the x-axis label of a metric with `--along` (without units)
  y: Throughput  # the y-axis label without units
```

### Figure Styles

- SVG figures are styled for slides (e.g., PowerPoint), and PDF figures for papers. SVG figures use a sans-serif font, larger fonts (16 pt for labels and 14 pt for ticks and legends), and thicker lines (including edges of markers). Their texts are converted into paths, so they look the same without the fonts but cannot be edited as texts.
- `--font-size` changes the font size of labels (default: 16 pt for SVG and 8 pt for PDF), and those of ticks and legends are scaled in the same ratio and rounded to 0.5 pt (e.g., `--font-size 9` gives 8 pt ticks and legends). Annotations by `--annotate` are also scaled.
- The default width is 10.5 cm for SVG figures (`--width slide`) and one column of ACM two-column formats for PDF figures (`--width acm`); use `--width ieee` or a length such as `--width 80mm`.
- The height is `--aspect` (default: `6 / 10.5` for SVG and `0.5` for PDF) times the width, or `--height`. The default size of SVG figures is thus 10.5 cm x 6 cm.
- SVG figures are output in just the size, in which labels and legends are fitted (axes shrink instead), so that they are easily aligned in slides. Units of y-axis labels are put on new lines to fit them into short axes; shorten labels (e.g., by `--ylabel` or `--labels`) or enlarge `--height` if they are still cut off.
- PDF figures are cropped to their contents, so their sizes vary by labels and legends outside axes.
- SVG figures have no legends by default (`--legend none`) to share a legend output by `--legend-only` among figures; `--legend top` puts a legend in the figure, and `--legend-ncol` wraps it if it is wider than the figure. PDF figures have legends above axes by default (`--legend top`).
- Units of the y-axis are chosen automatically (e.g., Mops/s, µs); fix them by `--y-unit`.
- Series are colored by the Okabe-Ito palette (with gray instead of yellow) and also distinguished by markers, line styles, and hatches for grayscale printing. Bars and boxes are filled with 80% of the colors (`FILL_RATIO`) to lighten them.
- Fonts and other settings are defined in `SLIDE_STYLE` and `PAPER_STYLE` at the head of `plot.py`. The font of slides is Inter (e.g., `sudo apt install fonts-inter`); DejaVu Sans bundled with matplotlib is used if it is not installed. The font of papers is Linux Libertine O (or Libertinus Serif), the body font of ACM formats such as PACMMOD (e.g., `sudo apt install fonts-linuxlibertine`); STIX, a Times-like font bundled with matplotlib, is used if neither is installed.
- Fonts with CFF outlines are converted into TrueType ones and cached in the matplotlib cache directory (e.g., `~/.cache/matplotlib`), because matplotlib embeds them into PDF files incorrectly. Remove the cache directory if installed fonts are not found.
