# Benchmark Scripts

This directory has scripts to measure performance over parameters and to plot the results, which are based on tools shared among benchmarks with cpp-benchmark: [cpp-benchmark-measure](https://github.com/dbgroup-nagoya-u/cpp-benchmark/tree/main/tools/measure) and [cpp-benchmark-plot](https://github.com/dbgroup-nagoya-u/cpp-benchmark/tree/main/tools/plot). This file describes steps to measure and plot the sample configurations; see [`template/README.md`](template/README.md) for writing config files and templates.

- [Files](#files)
- [Steps](#steps)
    - [1. Setup](#1-setup)
    - [2. Prepare Datasets](#2-prepare-datasets)
    - [3. Measure Performance](#3-measure-performance)
    - [4. Plot Results](#4-plot-results)

## Files

- [`measure.py`](measure.py): runs `run_bench` for every combination of parameters in a config file and outputs the results in CSV format.
- [`plot.py`](plot.py): converts CSV files into SVG or PDF figures.
- [`pyproject.toml`](pyproject.toml) and [`uv.lock`](uv.lock): dependencies of the scripts for uv.
- Sample config files of `measure.py`:
    - [`zipf.yaml`](zipf.yaml): Zipf workloads over the number of threads, write ratios, and skew parameters, each of which is varied in turn.
    - [`basic.yaml`](basic.yaml): three workloads derived from YCSB (write-intensive, read-intensive, and read-only ones) for Masstree with SIX locks and `OMCSLock`, Masstree-&beta;, and Yakushima splitting border nodes by key slices (`yakushima_slice`), where the read-latest and scan-latest workloads are excluded, because the strings below are too few to keep inserting new keys, and Masstree does not support scans.
    - [`timeline.yaml`](timeline.yaml): the workloads of `basic.yaml` over time under high load (as many threads as CPUs), measured with `--timeline_interval` and `--memory_timeline`.
    - [`construct.yaml`](construct.yaml): construct and destruct workloads, which insert all the keys into an empty index and delete all the keys from a full index in sorted or random order.
    - [`stream.yaml`](stream.yaml): timestamp workloads over the number of threads for the comparison of lock classes of Masstrees, which write current timestamps as keys like time-series data (only writes, because Masstree does not support scans).
    - [`interior_search.yaml`](interior_search.yaml): the read-only workload of integer keys over the number of threads for comparing methods of searching nodes, i.e., Masstree without/with AVX-512 instructions for interior nodes and prefetching (four versions) and Yakushima without/with splitting border nodes by key slices (the latter also in the same four versions).
    - The config files other than `stream.yaml` and `interior_search.yaml` use uniformly distributed 64-bit unsigned integers and three datasets of variable-length strings (`dataset`: `uniform`, `imdb`, `geonames`, and `enwiki`). Popular keys are always scattered over all the keys.
- [`template`](template): workload templates and datasets of the config files.
- Sample config files of `plot.py`, which list typical figures to be output at once:
    - [`fig/zipf.yaml`](fig/zipf.yaml): figures of results by `zipf.yaml`.
    - [`fig/basic.yaml`](fig/basic.yaml): figures comparing Masstree with SIX locks and the others by results of `basic.yaml`.
    - [`fig/timeline.yaml`](fig/timeline.yaml): figures of results by `timeline.yaml`.
    - [`fig/construct.yaml`](fig/construct.yaml): figures of results by `construct.yaml`.
    - [`fig/masstree.yaml`](fig/masstree.yaml): figures comparing Masstree with SIX locks and the others in three workloads derived from YCSB by results of `basic.yaml`, including latency with all CPUs and a half of them.
    - [`fig/interior_search.yaml`](fig/interior_search.yaml): figures of results by `interior_search.yaml`.
- [`fig/labels.yaml`](fig/labels.yaml): display names of competitors for `plot.py`, whose order fixes their styles among figures.
- [`fig/labels_interior_search.yaml`](fig/labels_interior_search.yaml): display names of competitors for `fig/interior_search.yaml`.

## Steps

Run the commands at the root of this repository.

### 1. Setup

Build `run_bench` in a release build (see [README.md](../README.md)) and install [uv](https://docs.astral.sh/uv/). The scripts need no other setup: they are run directly (e.g., `./bin/measure.py`) by `uv run` given in their shebangs, which finds [`pyproject.toml`](pyproject.toml) from the directory of the scripts and keeps a virtual environment `bin/.venv` in sync with it before running them. The first run thus creates the environment and installs the dependencies with the versions fixed by [`uv.lock`](uv.lock). See [the documentation of uv](https://docs.astral.sh/uv/concepts/projects/) for details.

### 2. Prepare Datasets

The templates load keys from `dataset/uniform_uint64.b2f`, which is saved from simulated keys in advance (see [`template/README.md`](template/README.md#datasets)).

```bash
./build/release/save_dataset --seed 1 bin/template/dataset/uniform_src.yaml dataset/uniform_uint64.b2f
```

The config files also load strings from `dataset/imdb_names.txt.zst`, `dataset/geonames.txt.zst`, and `dataset/enwiki_titles.txt.zst`. See [`dataset/README.md`](../dataset/README.md) for preparing them.

### 3. Measure Performance

Check the number of runs first, which helps to estimate the total time of measurement, and then measure performance. Results of each config file are output to `bin/out/raw/<name>.csv` by default (e.g., `bin/out/raw/basic.csv` for `bin/basic.yaml`), and `-o` gives another path.

```bash
# show the number of runs and generated workloads without running benchmarks
./bin/measure.py ./build/release/run_bench bin/zipf.yaml --dry-run

# measure and output results to bin/out/raw/{zipf,basic,timeline,construct,stream,interior_search}.csv
./bin/measure.py ./build/release/run_bench bin/zipf.yaml
./bin/measure.py ./build/release/run_bench bin/basic.yaml
./bin/measure.py ./build/release/run_bench bin/timeline.yaml
./bin/measure.py ./build/release/run_bench bin/construct.yaml
./bin/measure.py ./build/release/run_bench bin/stream.yaml
./bin/measure.py ./build/release/run_bench bin/interior_search.yaml
```

- The progress is output to the standard error with the date and time of each run, which also appears in the `datetime` column of results.
- A log beside each CSV file (e.g., `bin/out/raw/basic.csv.log`) records the completed runs, with which `--resume` continues interrupted measurement, and the environment of measurement (e.g., hardware, frequency scaling, and loads before and after each run). It is compressed with the CSV file into `.csv.log.zst`. Note that it has the host name when publishing it with results.
- If a run fails, the script reports it and continues the others, and finally exits with an error.
- Each CSV file is compressed into `.csv.zst` after all the runs are completed (e.g., `bin/out/raw/zipf.csv.zst`) to keep raw data. `plot.py` reads both of them by the path without `.zst`, and `zstdcat` shows the compressed one.
- An existing CSV file is not overwritten, including the compressed one. `--append` adds results to it if its header matches, and creates it otherwise (e.g., `bin/zipf.yaml --vary skew --append` to measure performance over skew parameters again).
- Results of `timeline.yaml` are output to a separate CSV file, because they include throughput, latency, and memory usage in each interval (e.g., `ThroughputTimeline` and `MemoryTimeline` rows), which `basic.yaml` does not need.
- The `cpus` column records the number of CPUs available in measurement, so that figures can select results with as many threads as CPUs by `num_thread=$cpus` regardless of machines.
- To bind CPUs and memory, run the script with `numactl` (e.g., `numactl -N 0 -m 0 ./bin/measure.py ...`). The benchmark processes inherit its policies, and the number of threads given by `max_cpus` and `divide_cpus` counts only the CPUs available to the script.

`--set NAME=VALUE` overrides values in a config file without editing it, which helps trial runs with small datasets and short phases (`dataset` is a parameter of the sample config files other than `stream.yaml`, where `geonames` is the smallest, and `duration` in seconds is that of those other than `construct.yaml`). Parameters with `default` are fixed to the given values, and those switching templates or operations are given some of their names (e.g., `workload=[read_only, write_intensive]` or `query=read`).

```bash
# a trial run of basic.yaml with the smallest dataset and phases of one second
./bin/measure.py ./build/release/run_bench bin/basic.yaml -o bin/out/raw/trial.csv \
  --set repeat=1 workload=read_only dataset=geonames duration=1 'num_thread=[1, 2]'
```

### 4. Plot Results

Output the figures listed in [`fig/zipf.yaml`](fig/zipf.yaml), [`fig/basic.yaml`](fig/basic.yaml), [`fig/timeline.yaml`](fig/timeline.yaml), [`fig/construct.yaml`](fig/construct.yaml), [`fig/masstree.yaml`](fig/masstree.yaml), and [`fig/interior_search.yaml`](fig/interior_search.yaml) at once, or a figure by giving a metric (`-y`), an x-axis (`-x`), and values of the other columns (`--where`). Conditions can also exclude values (e.g., `impl!=art`), compare numbers (e.g., `num_thread<=$cpus` without oversubscription), refer to another column (e.g., `num_thread=$cpus`), and select the maximum or minimum value (e.g., `skew=max()`). Each implementation is drawn as a line by default, and `--series` draws values of another column instead (e.g., `--series num_thread --where impl=masstree_six_omcs` for the numbers of threads of Masstree with SIX locks and OMCS, titled by its axis label in the legend). Repeated results are averaged.

```bash
# output all the figures in the config files to bin/out/fig/{zipf,basic,timeline,construct,masstree,interior_search}
# (`--only TEXT` selects those whose output paths contain the text), and tables of their statistics
# to bin/out/tab/{csv,md} and summaries of the environment of measurement to bin/out/env
./bin/plot.py --config bin/fig/zipf.yaml
./bin/plot.py --config bin/fig/basic.yaml
./bin/plot.py --config bin/fig/timeline.yaml
./bin/plot.py --config bin/fig/construct.yaml
./bin/plot.py --config bin/fig/masstree.yaml
./bin/plot.py --config bin/fig/interior_search.yaml

# output a figure of throughput over the number of threads
./bin/plot.py bin/out/raw/zipf.csv -o throughput \
  -y throughput -x num_thread --where dataset=uniform query=read write_ratio=0.05 skew=1.0

# output a figure of throughput over skew parameters with as many threads as CPUs
./bin/plot.py bin/out/raw/zipf.csv -o throughput_skew \
  -y throughput -x skew --where dataset=uniform query=read write_ratio=0.05 'num_thread=$cpus'

# output a figure of throughput over time until the first worker finished
./bin/plot.py bin/out/raw/timeline.csv -o throughput_time \
  -y throughput -x time --trim-tail --where workload=write_intensive dataset=uniform

# output a figure of memory usage over time
./bin/plot.py bin/out/raw/timeline.csv -o memory_time \
  -y rss -x time --trim-tail --where workload=write_intensive dataset=uniform
```

Metrics for `-y` are `throughput[:OP]`, `latency[:OP]:QUANTILE` (e.g., `latency:Read:0.99`), `latency[:OP]` (distributions with `-x percentile` or `--kind box`), and `memory[:Used|Allocated]` (with `mem_usage: true` in a config file). Results of `timeline.yaml` are drawn over time by `-x time`, where `QUANTILE` is one of those in its `target_latency`, and `rss` draws memory usage of indexes (the resident set size without that before constructing indexes, such as datasets). See `./bin/plot.py --help` and [the README of cpp-benchmark-plot](https://github.com/dbgroup-nagoya-u/cpp-benchmark/blob/main/tools/plot/README.md) for all the options and config files of figures.
