# Benchmark Scripts

This directory has scripts to measure performance over parameters and to plot the results, which are based on tools shared among benchmarks with cpp-benchmark: [cpp-benchmark-measure](https://github.com/dbgroup-nagoya-u/cpp-benchmark/tree/main/tools/measure) and [cpp-benchmark-plot](https://github.com/dbgroup-nagoya-u/cpp-benchmark/tree/main/tools/plot). This file describes steps to measure and plot the sample configurations; see [`template/README.md`](template/README.md) for writing config files and templates.

- [Files](#files)
- [Steps](#steps)
    - [1. Setup](#1-setup)
    - [2. Prepare a Dataset](#2-prepare-a-dataset)
    - [3. Measure Performance](#3-measure-performance)
    - [4. Plot Results](#4-plot-results)

## Files

- [`measure.py`](measure.py): runs `run_bench` for every combination of parameters in a config file and outputs the results in CSV format.
- [`plot.py`](plot.py): converts CSV files into SVG or PDF figures.
- [`pyproject.toml`](pyproject.toml) and [`uv.lock`](uv.lock): dependencies of the scripts for uv.
- Sample config files of `measure.py`:
    - [`zipf.yaml`](zipf.yaml): Zipf workloads over the number of threads, write ratios, and skew parameters, each of which is varied in turn.
    - [`basic.yaml`](basic.yaml): four workloads derived from YCSB for Masstrees with SIX locks (with `OMCSLock` and `OptimisticLock`), Masstree-&beta;, and Yakushima splitting border nodes by key slices (`yakushima_slice`) with both scattered and clustered popular keys (`hot_keys`), where the scan-latest workload is excluded because Masstree does not support scans.
    - [`timeline.yaml`](timeline.yaml): the workloads of `basic.yaml` over time under high load (as many threads as CPUs), measured with `--timeline_interval` and `--memory_timeline`.
    - [`construct.yaml`](construct.yaml): construct and destruct workloads, which insert all the keys into an empty index and delete all the keys from a full index in sorted or random order.
    - [`stream.yaml`](stream.yaml): timestamp workloads over the number of threads for the ablation studies of lock protocols and the comparison of lock classes of Masstrees, which write current timestamps as keys like time-series data (only writes, because Masstree does not support scans).
    - [`interior_search.yaml`](interior_search.yaml): the read-only workload over the number of threads for comparing methods of searching interior nodes, i.e., Masstree without/with AVX-512 instructions and Yakushima without/with splitting border nodes by key slices.
- [`template`](template): workload templates and datasets of the config files.
- Sample config files of `plot.py`, which list typical figures to be output at once:
    - [`fig/zipf.yaml`](fig/zipf.yaml): figures of results by `zipf.yaml`.
    - [`fig/basic.yaml`](fig/basic.yaml): figures comparing Masstrees with SIX locks and the others by results of `basic.yaml`.
    - [`fig/timeline.yaml`](fig/timeline.yaml): figures of results by `timeline.yaml`.
    - [`fig/construct.yaml`](fig/construct.yaml): figures of results by `construct.yaml`.
    - [`fig/masstree.yaml`](fig/masstree.yaml): figures comparing Masstrees with SIX locks and the others in four workloads derived from YCSB (other than the scan-latest one) by results of `basic.yaml`, including latency with all CPUs and a half of them.
    - [`fig/masstree_ablation.yaml`](fig/masstree_ablation.yaml): figures of the ablation studies of lock protocols of Masstrees with each lock class by results of `stream.yaml`.
    - [`fig/interior_search.yaml`](fig/interior_search.yaml): figures of results by `interior_search.yaml`.
- [`fig/labels.yaml`](fig/labels.yaml): display names of competitors for `plot.py`, whose order fixes their styles among figures.
- [`fig/labels_ablation.yaml`](fig/labels_ablation.yaml): display names of Masstrees for `fig/masstree_ablation.yaml`, which are grouped by lock protocols instead of lock classes.
- [`fig/labels_interior_search.yaml`](fig/labels_interior_search.yaml): display names of competitors for `fig/interior_search.yaml`.

## Steps

Run the commands at the root of this repository.

### 1. Setup

Build `run_bench` in a release build (see [README.md](../README.md)) and install [uv](https://docs.astral.sh/uv/). The scripts need no other setup: they are run directly (e.g., `./bin/measure.py`) by `uv run` given in their shebangs, which finds [`pyproject.toml`](pyproject.toml) from the directory of the scripts and keeps a virtual environment `bin/.venv` in sync with it before running them. The first run thus creates the environment and installs the dependencies with the versions fixed by [`uv.lock`](uv.lock). See [the documentation of uv](https://docs.astral.sh/uv/concepts/projects/) for details.

### 2. Prepare a Dataset

The templates load keys from `dataset/uniform_uint64.b2f`, which is saved from simulated keys in advance (see [`template/README.md`](template/README.md#datasets)).

```bash
./build/release/save_dataset --seed 1 bin/template/dataset/uniform_src.yaml dataset/uniform_uint64.b2f
```

### 3. Measure Performance

Check the number of runs first, which helps to estimate the total time of measurement, and then measure performance. The following commands output results of `zipf.yaml` to `bin/out/raw/zipf.csv`, those of `basic.yaml` to `bin/out/raw/basic.csv`, those of `timeline.yaml` to `bin/out/raw/timeline.csv`, those of `construct.yaml` to `bin/out/raw/construct.csv`, those of `stream.yaml` to `bin/out/raw/stream.csv`, and those of `interior_search.yaml` to `bin/out/raw/interior_search.csv`.

```bash
# show the number of runs and generated workloads without running benchmarks
./bin/measure.py ./build/release/run_bench bin/zipf.yaml --dry-run

# measure and output results to CSV files (with progress in log files)
mkdir -p bin/out/raw
./bin/measure.py ./build/release/run_bench bin/zipf.yaml \
  -o bin/out/raw/zipf.csv 2> bin/out/raw/zipf.log
./bin/measure.py ./build/release/run_bench bin/basic.yaml \
  -o bin/out/raw/basic.csv 2> bin/out/raw/basic.log
./bin/measure.py ./build/release/run_bench bin/timeline.yaml \
  -o bin/out/raw/timeline.csv 2> bin/out/raw/timeline.log
./bin/measure.py ./build/release/run_bench bin/construct.yaml \
  -o bin/out/raw/construct.csv 2> bin/out/raw/construct.log
./bin/measure.py ./build/release/run_bench bin/stream.yaml \
  -o bin/out/raw/stream.csv 2> bin/out/raw/stream.log
./bin/measure.py ./build/release/run_bench bin/interior_search.yaml \
  -o bin/out/raw/interior_search.csv 2> bin/out/raw/interior_search.log
```

- The progress is output to the standard error with the date and time of each run, which also appears in the `datetime` column of results.
- A log beside each CSV file (e.g., `bin/out/raw/basic.csv.log`) records the completed runs, with which `--resume` continues interrupted measurement, and the environment of measurement (e.g., hardware, frequency scaling, and loads before and after each run). It is compressed with the CSV file into `.csv.log.zst`. Note that it has the host name when publishing it with results.
- If a run fails, the script reports it and continues the others, and finally exits with an error.
- Each CSV file is compressed into `.csv.zst` after all the runs are completed (e.g., `bin/out/raw/zipf.csv.zst`) to keep raw data. `plot.py` reads both of them by the path without `.zst`, and `zstdcat` shows the compressed one.
- An existing CSV file is not overwritten, including the compressed one. `--append` adds results to it if its header matches, and creates it otherwise (e.g., `--vary skew -o bin/out/raw/zipf.csv --append` to measure performance over skew parameters again).
- Results of `timeline.yaml` are output to a separate CSV file, because they include throughput, latency, and memory usage in each interval (e.g., `ThroughputTimeline` and `MemoryTimeline` rows), which `basic.yaml` does not need.
- The `cpus` column records the number of CPUs available in measurement, so that figures can select results with as many threads as CPUs by `num_thread=$cpus` regardless of machines.
- To bind CPUs and memory, run the script with `numactl` (e.g., `numactl -N 0 -m 0 ./bin/measure.py ...`). The benchmark processes inherit its policies, and the number of threads given by `max_cpus` and `divide_cpus` counts only the CPUs available to the script.

`--set NAME=VALUE` overrides values in a config file without editing it, which helps trial runs with small indexes and short phases (`index_size` is a parameter of all the sample config files, and `duration` in seconds is that of those other than `construct.yaml`). Parameters with `default` are fixed to the given values, and those switching templates or operations are given some of their names (e.g., `workload=[read_only, scan_latest]` or `query=read`).

```bash
# a trial run of basic.yaml with 1e6 records and phases of one second
./bin/measure.py ./build/release/run_bench bin/basic.yaml -o bin/out/raw/trial.csv \
  --set repeat=1 index_size=1e6 duration=1 'num_thread=[1, 2]'
```

### 4. Plot Results

Output the figures listed in [`fig/zipf.yaml`](fig/zipf.yaml), [`fig/basic.yaml`](fig/basic.yaml), [`fig/timeline.yaml`](fig/timeline.yaml), [`fig/construct.yaml`](fig/construct.yaml), [`fig/masstree.yaml`](fig/masstree.yaml), [`fig/masstree_ablation.yaml`](fig/masstree_ablation.yaml), and [`fig/interior_search.yaml`](fig/interior_search.yaml) at once, or a figure by giving a metric (`-y`), an x-axis (`-x`), and values of the other columns (`--where`). Conditions can also exclude values (e.g., `impl!=art`), compare numbers (e.g., `num_thread<=$cpus` without oversubscription), refer to another column (e.g., `num_thread=$cpus`), and select the maximum or minimum value (e.g., `skew=max()`). Each implementation is drawn as a line by default, and `--series` draws values of another column instead (e.g., `--series num_thread --where impl=masstree_six_omcs` for the numbers of threads of Masstree with SIX locks and OMCS, titled by its axis label in the legend). Repeated results are averaged.

```bash
# output all the figures in the config files to bin/out/fig/{zipf,basic,timeline,construct,masstree,interior_search}
# (`--only TEXT` selects those whose output paths contain the text), and tables of their statistics
# to bin/out/tab/{csv,md} and summaries of the environment of measurement to bin/out/env
./bin/plot.py --config bin/fig/zipf.yaml
./bin/plot.py --config bin/fig/basic.yaml
./bin/plot.py --config bin/fig/timeline.yaml
./bin/plot.py --config bin/fig/construct.yaml
./bin/plot.py --config bin/fig/masstree.yaml
./bin/plot.py --config bin/fig/masstree_ablation.yaml
./bin/plot.py --config bin/fig/interior_search.yaml

# output a figure of throughput over the number of threads
./bin/plot.py bin/out/raw/zipf.csv -o throughput \
  -y throughput -x num_thread --where query=read write_ratio=0.05 skew=1.0

# output a figure of throughput over skew parameters with as many threads as CPUs
./bin/plot.py bin/out/raw/zipf.csv -o throughput_skew \
  -y throughput -x skew --where query=read write_ratio=0.05 'num_thread=$cpus'

# output a figure of throughput over time until the first worker finished
./bin/plot.py bin/out/raw/timeline.csv -o throughput_time \
  -y throughput -x time --trim-tail --where workload=write_intensive hot_keys=scattered

# output a figure of memory usage over time
./bin/plot.py bin/out/raw/timeline.csv -o memory_time \
  -y rss -x time --trim-tail --where workload=read_latest hot_keys=scattered
```

Metrics for `-y` are `throughput[:OP]`, `latency[:OP]:QUANTILE` (e.g., `latency:Read:0.99`), `latency[:OP]` (distributions with `-x percentile` or `--kind box`), and `memory[:Used|Allocated]` (with `mem_usage: true` in a config file). Results of `timeline.yaml` are drawn over time by `-x time`, where `QUANTILE` is one of those in its `target_latency`, and `rss` draws memory usage of indexes (the resident set size without that before constructing indexes, such as datasets). See `./bin/plot.py --help` and [the README of cpp-benchmark-plot](https://github.com/dbgroup-nagoya-u/cpp-benchmark/blob/main/tools/plot/README.md) for all the options and config files of figures.
