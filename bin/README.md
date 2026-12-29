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
    - [`comparison.yaml`](comparison.yaml): the write-intensive workload derived from YCSB (see [`workload/README.md`](../workload/README.md)) to compare our method with the others by B<sup>+</sup>-trees with each lock class (SIX with OMCS and Opt., and X-SMO with OptiQL), for both popular keys scattered as YCSB (`hot_keys=scattered`) and clustered in adjacent leaf nodes (`hot_keys=clustered`).
    - [`motivation.yaml`](motivation.yaml): the same workload as `comparison.yaml` to explain our research motivation by X-NoMask, X-InsDel, and X-SMO with OptiQL, only for scattered popular keys (`hot_keys=scattered`).
    - [`ablation.yaml`](ablation.yaml): timestamp workloads over the number of threads for the ablation studies of lock protocols with OMCS, which write current timestamps as keys like time-series data and scan the latest records (write ratios are fixed to 0.05).
    - [`timeline.yaml`](timeline.yaml): the write-intensive workload over time under high load (as many threads as CPUs), measured with `--timeline_interval` and `--memory_timeline`.
- [`template`](template): workload templates and datasets of the config files.
- Sample config files of `plot.py`, which list typical figures to be output at once:
    - [`fig/comparison.yaml`](fig/comparison.yaml): figures comparing lock classes of B<sup>+</sup>-trees by results of `comparison.yaml`.
    - [`fig/motivation.yaml`](fig/motivation.yaml): figures comparing X-NoMask, X-InsDel, and X-SMO with OptiQL by results of `motivation.yaml`.
    - [`fig/ablation.yaml`](fig/ablation.yaml): figures comparing lock protocols of B<sup>+</sup>-trees with OMCS by results of `ablation.yaml`.
    - [`fig/timeline.yaml`](fig/timeline.yaml): figures of results by `timeline.yaml`.
- [`fig/labels.yaml`](fig/labels.yaml): display names of competitors for `plot.py`, whose order fixes their styles among figures. [`fig/labels_motivation.yaml`](fig/labels_motivation.yaml) is for `fig/motivation.yaml`, which omits the lock class.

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

Check the number of runs first, which helps to estimate the total time of measurement, and then measure performance. Results of each config file are output to `bin/out/raw/<name>.csv` by default (e.g., `bin/out/raw/comparison.csv` for `bin/comparison.yaml`), and `-o` gives another path.

```bash
# show the number of runs and generated workloads without running benchmarks
./bin/measure.py ./build/release/run_bench bin/ablation.yaml --dry-run

# measure and output results to bin/out/raw/{comparison,motivation,ablation,timeline}.csv
./bin/measure.py ./build/release/run_bench bin/comparison.yaml
./bin/measure.py ./build/release/run_bench bin/motivation.yaml
./bin/measure.py ./build/release/run_bench bin/ablation.yaml
./bin/measure.py ./build/release/run_bench bin/timeline.yaml
```

- The progress is output to the standard error with the date and time of each run, which also appears in the `datetime` column of results.
- A log beside each CSV file (e.g., `bin/out/raw/comparison.csv.log`) records the completed runs, with which `--resume` continues interrupted measurement, and the environment of measurement (e.g., hardware, frequency scaling, and loads before and after each run). It is compressed with the CSV file into `.csv.log.zst`. Note that it has the host name when publishing it with results.
- If a run fails, the script reports it and continues the others, and finally exits with an error.
- Each CSV file is compressed into `.csv.zst` after all the runs are completed (e.g., `bin/out/raw/comparison.csv.zst`) to keep raw data. `plot.py` reads both of them by the path without `.zst`, and `zstdcat` shows the compressed one.
- An existing CSV file is not overwritten, including the compressed one. `--append` adds results to it if its header matches, and creates it otherwise (e.g., `bin/ablation.yaml --set 'num_thread=[1]' --append` to add results with one thread).
- Results of `timeline.yaml` are output to a separate CSV file, because they include throughput, latency, and memory usage in each interval (e.g., `ThroughputTimeline` and `MemoryTimeline` rows), which `comparison.yaml` does not need.
- The `cpus` column records the number of CPUs available in measurement, so that figures can select results with as many threads as CPUs by `num_thread=$cpus` regardless of machines.
- To bind CPUs and memory, run the script with `numactl` (e.g., `numactl -N 0 -m 0 ./bin/measure.py ...`). The benchmark processes inherit its policies, and the number of threads given by `max_cpus` and `divide_cpus` counts only the CPUs available to the script.

`--set NAME=VALUE` overrides values in a config file without editing it, which helps trial runs with small indexes and short phases (`index_size` and `duration` in seconds are parameters of all the sample config files). Parameters with `default` are fixed to the given values, and those with named values are given some of the names (e.g., `hot_keys=scattered`).

```bash
# a trial run of the write-intensive workload with 1e6 records and phases of one second
./bin/measure.py ./build/release/run_bench bin/comparison.yaml -o bin/out/raw/trial.csv \
  --set repeat=1 index_size=1e6 duration=1 'num_thread=[1, 2]'
```

### 4. Plot Results

Output the figures listed in [`fig/comparison.yaml`](fig/comparison.yaml), [`fig/motivation.yaml`](fig/motivation.yaml), [`fig/ablation.yaml`](fig/ablation.yaml), and [`fig/timeline.yaml`](fig/timeline.yaml) at once, or a figure by giving a metric (`-y`), an x-axis (`-x`), and values of the other columns (`--where`). Conditions can also exclude values (e.g., `impl!=art`), compare numbers (e.g., `num_thread<=$cpus` without oversubscription), refer to another column (e.g., `num_thread=$cpus`), and select the maximum or minimum value (e.g., `num_thread=max()`). Each implementation is drawn as a line by default, and `--series` draws values of another column instead (e.g., `--series num_thread --where impl=b_tree_six_omcs` for the numbers of threads of SIX (OMCS), titled by its axis label in the legend). Repeated results are averaged.

```bash
# output all the figures in the config files to bin/out/fig/{comparison,motivation,ablation,timeline}
# (`--only TEXT` selects those whose output paths contain the text), and tables of their statistics
# to bin/out/tab/{csv,md} and summaries of the environment of measurement to bin/out/env
./bin/plot.py --config bin/fig/comparison.yaml
./bin/plot.py --config bin/fig/motivation.yaml
./bin/plot.py --config bin/fig/ablation.yaml
./bin/plot.py --config bin/fig/timeline.yaml

# output a figure of throughput over the number of threads
./bin/plot.py bin/out/raw/ablation.csv -o throughput \
  -y throughput -x num_thread --where write_ratio=0.05

# output a figure of latency distribution of writes with a half of CPUs as threads
./bin/plot.py bin/out/raw/ablation.csv -o latency_write \
  -y latency:Write -x percentile --where write_ratio=0.05 'num_thread=$cpus/2'

# output a figure of throughput over time until the first worker finished
./bin/plot.py bin/out/raw/timeline.csv -o throughput_time \
  -y throughput -x time --trim-tail --where workload=write_intensive hot_keys=scattered

# output a figure of memory usage over time
./bin/plot.py bin/out/raw/timeline.csv -o memory_time \
  -y rss -x time --trim-tail --where workload=write_intensive hot_keys=scattered
```

Metrics for `-y` are `throughput[:OP]`, `latency[:OP]:QUANTILE` (e.g., `latency:Read:0.99`), `latency[:OP]` (distributions with `-x percentile` or `--kind box`), and `memory[:Used|Allocated]` (with `mem_usage: true` in a config file). Results of `timeline.yaml` are drawn over time by `-x time`, where `QUANTILE` is one of those in its `target_latency`, and `rss` draws memory usage of indexes (the resident set size without that before constructing indexes, such as datasets). See `./bin/plot.py --help` and [the README of cpp-benchmark-plot](https://github.com/dbgroup-nagoya-u/cpp-benchmark/blob/main/tools/plot/README.md) for all the options and config files of figures.
