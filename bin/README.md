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
    - [`basic.yaml`](basic.yaml): the write-intensive workload derived from YCSB (see [`workload/README.md`](../workload/README.md)) for B<sup>+</sup>-trees with each lock class (SIX with OMCS and Opt., and X-SMO with OptiQL), for both popular keys scattered as YCSB (`hot_keys=scattered`) and clustered in adjacent leaf nodes (`hot_keys=clustered`).
    - [`optiql.yaml`](optiql.yaml): the same workload as `basic.yaml` for X-NoMask, X-InsDel, and X-SMO with OptiQL, only for scattered popular keys (`hot_keys=scattered`).
    - [`timeline.yaml`](timeline.yaml): the write-intensive workload over time under high load (as many threads as CPUs), measured with `--timeline_interval` and `--memory_timeline`.
    - [`stream.yaml`](stream.yaml): timestamp workloads over the number of threads for the ablation studies of lock protocols with OMCS, which write current timestamps as keys like time-series data and scan the latest records (write ratios are fixed to 0.05).
    - [`fallback_stream.yaml`](fallback_stream.yaml): the same workloads as `stream.yaml` for SIX with OMCS and Opt. over the maximum number of retries before reads fall back to shared locks (`--max_retry`) and page sizes from 1 KiB to 64 KiB, with write ratios of 0.05 and 0.5 and as many threads as CPUs.
    - [`fallback_update.yaml`](fallback_update.yaml): reads and updates in the same settings as `fallback_stream.yaml`, only for clustered popular keys (`hot_keys=clustered`).
- [`template`](template): workload templates and datasets of the config files.
- Sample config files of `plot.py`, which list typical figures to be output at once:
    - [`fig/timeline.yaml`](fig/timeline.yaml): figures of results by `timeline.yaml`.
    - [`fig/opt_lock.yaml`](fig/opt_lock.yaml): figures comparing lock protocols and lock classes of B<sup>+</sup>-trees by results of `stream.yaml` and `basic.yaml`.
    - [`fig/optiql.yaml`](fig/optiql.yaml): figures comparing X-NoMask, X-InsDel, and X-SMO with OptiQL by results of `optiql.yaml`.
- [`fig/labels.yaml`](fig/labels.yaml): display names of competitors for `plot.py`, whose order fixes their styles among figures. [`fig/labels_optiql.yaml`](fig/labels_optiql.yaml) is for `fig/optiql.yaml`, which omits the lock class.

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

Check the number of runs first, which helps to estimate the total time of measurement, and then measure performance. The following commands output results of `basic.yaml` to `bin/out/raw/basic.csv`, those of `optiql.yaml` to `bin/out/raw/optiql.csv`, those of `timeline.yaml` to `bin/out/raw/timeline.csv`, those of `stream.yaml` to `bin/out/raw/stream.csv`, and those of `fallback_stream.yaml` and `fallback_update.yaml` to `bin/out/raw/fallback_stream.csv` and `bin/out/raw/fallback_update.csv`.

```bash
# show the number of runs and generated workloads without running benchmarks
./bin/measure.py ./build/release/run_bench bin/stream.yaml --dry-run

# measure and output results to CSV files (with progress in log files)
mkdir -p bin/out/raw
./bin/measure.py ./build/release/run_bench bin/basic.yaml \
  -o bin/out/raw/basic.csv 2> bin/out/raw/basic.log
./bin/measure.py ./build/release/run_bench bin/optiql.yaml \
  -o bin/out/raw/optiql.csv 2> bin/out/raw/optiql.log
./bin/measure.py ./build/release/run_bench bin/timeline.yaml \
  -o bin/out/raw/timeline.csv 2> bin/out/raw/timeline.log
./bin/measure.py ./build/release/run_bench bin/stream.yaml \
  -o bin/out/raw/stream.csv 2> bin/out/raw/stream.log
./bin/measure.py ./build/release/run_bench bin/fallback_stream.yaml \
  -o bin/out/raw/fallback_stream.csv 2> bin/out/raw/fallback_stream.log
./bin/measure.py ./build/release/run_bench bin/fallback_update.yaml \
  -o bin/out/raw/fallback_update.csv 2> bin/out/raw/fallback_update.log
```

- The progress is output to the standard error with the date and time of each run, which also appears in the `datetime` column of results.
- A log beside each CSV file (e.g., `bin/out/raw/basic.csv.log`) records the completed runs, with which `--resume` continues interrupted measurement, and the environment of measurement (e.g., hardware, frequency scaling, and loads before and after each run). It is compressed with the CSV file into `.csv.log.zst`. Note that it has the host name when publishing it with results.
- If a run fails, the script reports it and continues the others, and finally exits with an error.
- Each CSV file is compressed into `.csv.zst` after all the runs are completed (e.g., `bin/out/raw/basic.csv.zst`) to keep raw data. `plot.py` reads both of them by the path without `.zst`, and `zstdcat` shows the compressed one.
- An existing CSV file is not overwritten, including the compressed one. `--append` adds results to it if its header matches, and creates it otherwise (e.g., `-o bin/out/raw/stream.csv --append` with `--set 'num_thread=[1]'` to add results with one thread).
- Results of `timeline.yaml` are output to a separate CSV file, because they include throughput, latency, and memory usage in each interval (e.g., `ThroughputTimeline` and `MemoryTimeline` rows), which `basic.yaml` does not need.
- The `cpus` column records the number of CPUs available in measurement, so that figures can select results with as many threads as CPUs by `num_thread=$cpus` regardless of machines.
- To bind CPUs and memory, run the script with `numactl` (e.g., `numactl -N 0 -m 0 ./bin/measure.py ...`). The benchmark processes inherit its policies, and the number of threads given by `max_cpus` and `divide_cpus` counts only the CPUs available to the script.

`--set NAME=VALUE` overrides values in a config file without editing it, which helps trial runs with small indexes and short phases (`index_size` and `duration` in seconds are parameters of all the sample config files). Parameters with `default` are fixed to the given values, and those with named values are given some of the names (e.g., `hot_keys=scattered`).

```bash
# a trial run of the write-intensive workload with 1e6 records and phases of one second
./bin/measure.py ./build/release/run_bench bin/basic.yaml -o bin/out/raw/trial.csv \
  --set repeat=1 index_size=1e6 duration=1 'num_thread=[1, 2]'
```

### 4. Plot Results

Output the figures listed in [`fig/timeline.yaml`](fig/timeline.yaml), [`fig/opt_lock.yaml`](fig/opt_lock.yaml), and [`fig/optiql.yaml`](fig/optiql.yaml) at once, or a figure by giving a metric (`-y`), an x-axis (`-x`), and values of the other columns (`--where`). Conditions can also exclude values (e.g., `impl!=art`), compare numbers (e.g., `num_thread<=$cpus` without oversubscription), refer to another column (e.g., `num_thread=$cpus`), and select the maximum or minimum value (e.g., `num_thread=max()`). Each implementation is drawn as a line by default, and `--series` draws values of another column instead (e.g., `--series num_thread --where impl=b_tree_six_omcs` for the numbers of threads of SIX (OMCS), titled by its axis label in the legend). Repeated results are averaged.

```bash
# output all the figures in the config files to bin/out/fig/{timeline,opt_lock,optiql}
# (`--only TEXT` selects those whose output paths contain the text), and tables of their statistics
# to bin/out/tab/{csv,md} and summaries of the environment of measurement to bin/out/env
./bin/plot.py --config bin/fig/timeline.yaml
./bin/plot.py --config bin/fig/opt_lock.yaml
./bin/plot.py --config bin/fig/optiql.yaml

# output a figure of throughput over the number of threads
./bin/plot.py bin/out/raw/stream.csv -o throughput \
  -y throughput -x num_thread --where write_ratio=0.05

# output a figure of latency distribution of writes with a half of CPUs as threads
./bin/plot.py bin/out/raw/stream.csv -o latency_write \
  -y latency:Write -x percentile --where write_ratio=0.05 'num_thread=$cpus/2'

# output a figure of throughput over time until the first worker finished
./bin/plot.py bin/out/raw/timeline.csv -o throughput_time \
  -y throughput -x time --trim-tail --where workload=write_intensive hot_keys=scattered

# output a figure of memory usage over time
./bin/plot.py bin/out/raw/timeline.csv -o memory_time \
  -y rss -x time --trim-tail --where workload=write_intensive hot_keys=scattered
```

Metrics for `-y` are `throughput[:OP]`, `latency[:OP]:QUANTILE` (e.g., `latency:Read:0.99`), `latency[:OP]` (distributions with `-x percentile` or `--kind box`), and `memory[:Used|Allocated]` (with `mem_usage: true` in a config file). Results of `timeline.yaml` are drawn over time by `-x time`, where `QUANTILE` is one of those in its `target_latency`, and `rss` draws memory usage of indexes (the resident set size without that before constructing indexes, such as datasets). See `./bin/plot.py --help` and [the README of cpp-benchmark-plot](https://github.com/dbgroup-nagoya-u/cpp-benchmark/blob/main/tools/plot/README.md) for all the options and config files of figures.
