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
    - [`zipf.yaml`](zipf.yaml): Zipf workloads of reads and updates over the number of threads, write ratios, skew parameters, and key distributions of datasets, each of which is varied in turn, for both scattered popular keys as YCSB (`hot_keys=scattered`) and clustered ones in adjacent leaf nodes (`hot_keys=clustered`).
    - [`basic.yaml`](basic.yaml): the read-latest workload for each key distribution of datasets (A to C are covered by `zipf.yaml`, and E is excluded because SALI does not support scans under concurrent writes).
    - [`timeline.yaml`](timeline.yaml): Zipf workloads over time under high load (as many threads as CPUs), measured with `--timeline_interval` for both scattered and clustered popular keys.
- [`template`](template): workload templates and datasets of the config files.
- Sample config files of `plot.py`, which list typical figures to be output at once:
    - [`fig/zipf.yaml`](fig/zipf.yaml): figures of results by `zipf.yaml`.
    - [`fig/basic.yaml`](fig/basic.yaml): figures of results by `basic.yaml`.
    - [`fig/timeline.yaml`](fig/timeline.yaml): figures of results by `timeline.yaml`.
- [`fig/labels.yaml`](fig/labels.yaml): display names of competitors for `plot.py`, whose order fixes their styles among figures.

## Steps

Run the commands at the root of this repository.

### 1. Setup

Build `run_bench` in a release build (see [README.md](../README.md)) and install [uv](https://docs.astral.sh/uv/). The scripts need no other setup: they are run directly (e.g., `./bin/measure.py`) by `uv run` given in their shebangs, which finds [`pyproject.toml`](pyproject.toml) from the directory of the scripts and keeps a virtual environment `bin/.venv` in sync with it before running them. The first run thus creates the environment and installs the dependencies with the versions fixed by [`uv.lock`](uv.lock). See [the documentation of uv](https://docs.astral.sh/uv/concepts/projects/) for details.

### 2. Prepare Datasets

The templates load keys from `dataset/uniform_uint64.b2f`, and the config files also load those of other distributions (`dataset/normal_uint64.b2f` and `dataset/lognormal_uint64.b2f`), which are saved from simulated keys in advance (see [`template/README.md`](template/README.md#datasets)).

```bash
./build/release/save_dataset --seed 1 bin/template/dataset/uniform_src.yaml dataset/uniform_uint64.b2f
./build/release/save_dataset --seed 1 bin/template/dataset/normal_src.yaml dataset/normal_uint64.b2f
./build/release/save_dataset --seed 1 bin/template/dataset/lognormal_src.yaml dataset/lognormal_uint64.b2f
```

### 3. Measure Performance

Check the number of runs first, which helps to estimate the total time of measurement, and then measure performance. The following commands output results of `zipf.yaml` to `bin/out/raw/zipf.csv`, those of `basic.yaml` to `bin/out/raw/basic.csv`, and those of `timeline.yaml` to `bin/out/raw/timeline.csv`.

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
```

- The progress is output to the standard error with the date and time of each run, which also appears in the `datetime` column of results.
- A log beside each CSV file (e.g., `bin/out/raw/basic.csv.log`) records the completed runs, with which `--resume` continues interrupted measurement, and the environment of measurement (e.g., hardware, frequency scaling, and loads before and after each run). It is compressed with the CSV file into `.csv.log.zst`. Note that it has the host name when publishing it with results.
- If a run fails, the script reports it and continues the others, and finally exits with an error.
- Each CSV file is compressed into `.csv.zst` after all the runs are completed (e.g., `bin/out/raw/zipf.csv.zst`) to keep raw data. `plot.py` reads both of them by the path without `.zst`, and `zstdcat` shows the compressed one.
- An existing CSV file is not overwritten, including the compressed one. `--append` adds results to it if its header matches, and creates it otherwise (e.g., `--vary skew -o bin/out/raw/zipf.csv --append` to measure performance over skew parameters again).
- Results of `timeline.yaml` are output to a separate CSV file, because they include throughput and latency in each interval (e.g., `ThroughputTimeline` rows), which `zipf.yaml` does not need.
- The `cpus` column records the number of CPUs available in measurement, so that figures can select results with as many threads as CPUs by `num_thread=$cpus` regardless of machines.
- To bind CPUs and memory, run the script with `numactl` (e.g., `numactl -N 0 -m 0 ./bin/measure.py ...`). The benchmark processes inherit its policies, and the number of threads given by `max_cpus` and `divide_cpus` counts only the CPUs available to the script.

`--set NAME=VALUE` overrides values in a config file without editing it, which helps trial runs with small indexes and short phases (`index_size` and `duration` in seconds are parameters of all the sample config files). Parameters with `default` are fixed to the given values, and those switching templates are given some of their names (e.g., `workload=[write_intensive, read_only]`).

```bash
# a trial run of the read-latest workload with 1e6 records and phases of one second
./bin/measure.py ./build/release/run_bench bin/basic.yaml -o bin/out/raw/trial.csv \
  --set repeat=1 index_size=1e6 duration=1 'num_thread=[1, 2]'
```

### 4. Plot Results

Output the figures listed in [`fig/zipf.yaml`](fig/zipf.yaml), [`fig/basic.yaml`](fig/basic.yaml), and [`fig/timeline.yaml`](fig/timeline.yaml) at once, or a figure by giving a metric (`-y`), an x-axis (`-x`), and values of the other columns (`--where`). Conditions can also exclude values (e.g., `impl!=art`), compare numbers (e.g., `num_thread<=$cpus` without oversubscription), refer to another column (e.g., `num_thread=$cpus`), and select the maximum or minimum value (e.g., `skew=max()`). Each implementation is drawn as a line by default, and `--series` draws values of another column instead (e.g., `--series op` for operations, titled by its axis label in the legend). Repeated results are averaged.

```bash
# output all the figures in the config files to bin/out/fig/{zipf,basic,timeline}
# (`--only TEXT` selects those whose output paths contain the text), and tables of their statistics
# to bin/out/tab/{csv,md} and summaries of the environment of measurement to bin/out/env
./bin/plot.py --config bin/fig/zipf.yaml
./bin/plot.py --config bin/fig/basic.yaml
./bin/plot.py --config bin/fig/timeline.yaml

# output a figure of throughput over the number of threads
./bin/plot.py bin/out/raw/zipf.csv -o throughput \
  -y throughput -x num_thread --where write_ratio=0.05 skew=1.0

# output a figure of throughput over skew parameters with as many threads as CPUs
./bin/plot.py bin/out/raw/zipf.csv -o throughput_skew \
  -y throughput -x skew --where write_ratio=0.05 'num_thread=$cpus'

# output a figure of throughput over time until the first worker finished
./bin/plot.py bin/out/raw/timeline.csv -o throughput_time \
  -y throughput -x time --trim-tail --where write_ratio=0.05
```

Metrics for `-y` are `throughput[:OP]`, `latency[:OP]:QUANTILE` (e.g., `latency:Read:0.99`), `latency[:OP]` (distributions with `-x percentile` or `--kind box`), and `memory[:Used|Allocated]` (with `mem_usage: true` in a config file). Results of `timeline.yaml` are drawn over time by `-x time`, where `QUANTILE` is one of those in its `target_latency`. See `./bin/plot.py --help` and [the README of cpp-benchmark-plot](https://github.com/dbgroup-nagoya-u/cpp-benchmark/blob/main/tools/plot/README.md) for all the options and config files of figures.
