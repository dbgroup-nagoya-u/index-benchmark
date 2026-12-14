# Index Benchmark

[![Ubuntu 26.04](https://github.com/dbgroup-nagoya-u/index-benchmark/actions/workflows/ubuntu_26.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/index-benchmark/actions/workflows/ubuntu_26.yaml) [![Ubuntu 24.04](https://github.com/dbgroup-nagoya-u/index-benchmark/actions/workflows/ubuntu_24.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/index-benchmark/actions/workflows/ubuntu_24.yaml)

- [Build](#build)
    - [Prerequisites](#prerequisites)
    - [Build Options](#build-options)
    - [Build and Run Unit Tests](#build-and-run-unit-tests)
- [Usage](#usage)
- [Acknowledgments](#acknowledgments)

## Build

### Prerequisites

```bash
sudo apt update && sudo apt install -y build-essential cmake libzstd-dev
cd <path_to_your_workspace>
git clone --recursive https://github.com/dbgroup-nagoya-u/index-benchmark.git
```

#### Using An Efficient Memory Allocator

We optionally use [mimalloc](https://github.com/microsoft/mimalloc) for efficient memory allocation. If you want to use this feature in benchmarking, please [install mimalloc](https://github.com/microsoft/mimalloc#macos-linux-bsd-etc) in advance.

#### Preparation for Existing Implementations

Some existing indexes use [Intel OneAPI Toolkit](https://www.intel.com/content/www/us/en/developer/tools/oneapi/oneapi-toolkit.html) (i.e., Threading Building Blocks), so please [prepare Intel OneAPI Toolkit](https://www.intel.com/content/www/us/en/docs/oneapi-toolkit/installation-guide-linux/latest/overview.html) in advance if you want to compare the state-of-the-art indexes. If you prefer to install oneTBB separately, you can use the following targets instead of `intel-basekit`:

```bash
sudo apt install intel-oneapi-tbb-devel
```

You also need the following packages for Yakushima (`libgoogle-glog-dev`).

```bash
sudo apt install libgoogle-glog-dev
```

You also need the following packages for Masstree-beta (`autoconf`).

```bash
sudo apt install autoconf
```

### Build Options

#### Utility Options

- `INDEX_BENCH_BUILD_LONG_KEYS`: build keys with sizes of 16/32/64/128 bytes if `ON` (default: `OFF`).
- `INDEX_BENCH_USE_RDTSCP`: generate timestamps for timestamp workloads by RDTSCP if `ON` (default: `ON` if the build machine supports RDTSCP with invariant TSC).
- `INDEX_BENCH_USE_BLOSC2`: read and write SOSD datasets compressed by [Blosc2](https://github.com/Blosc/c-blosc2) (`.b2frame` or `.b2f`) if `ON` (default: `ON`). Blosc2 is fetched during the build.

#### Data and Page Sizes

- `INDEX_BENCH_MAX_VARLEN_DATA_SIZE`: the expected maximum size of variable-length keys in bytes (default: `32`). Set a larger value (e.g., `256`) when using datasets with long keys.
- `INDEX_BENCH_PAGE_SIZE`: the default page size in bytes for competitors that receive one (default: `1024`). The `--page_size` CLI option overrides this value at runtime, and a larger page size (e.g., `4096`) is required for long keys.

#### Memory Allocation

- `INDEX_BENCH_OVERRIDE_MIMALLOC`: override entire memory allocation with mimalloc if `ON` (default: `OFF`).

#### Optional Benchmarking Targets

- `INDEX_BENCH_BUILD_B_TREE`: build a benchmarker with OLC based B+tree if `ON` (default: `ON`).
- `INDEX_BENCH_BUILD_BW_TREE`: build a benchmarker with Bw-tree if `ON` (default: `ON`).
- `INDEX_BENCH_BUILD_MASSTREE_BETA`: build a benchmarker with Masstree if `ON` (default: `OFF`).
- `INDEX_BENCH_BUILD_YAKUSHIMA`: build a benchmarker with yakushima if `ON` (default: `OFF`).
- `INDEX_BENCH_BUILD_ART_OLC`: build a benchmarker with OLC based ART if `ON` (default: `OFF`). It supports only integer keys and read/write operations. Each write replaces a record under a node lock, and `competitors/art_olc/art_olc.patch` makes ART-OLC release the replaced records.

#### Adding Benchmarking Targets

Each benchmarking target (i.e., a competitor) has its own directory `competitors/<name>/` and registers itself in `competitors/<name>/competitor.cmake` (see `competitors/b_tree/competitor.cmake` and `cmake/competitor.cmake`). If a competitor does not provide the standard index APIs, put a wrapper class into `competitors/<name>/wrapper.hpp` (see `competitors/yakushima/`).

```cmake
index_bench_competitor_option(<name> <ON|OFF>)  # defines INDEX_BENCH_BUILD_<NAME>

# fetch and build the competitor here

index_bench_add_competitor(
  NAME    <name>                   # used as a CLI flag (e.g., `--<name>`)
  LABEL   <label for outputs>
  HEADER  <header to be included>  # e.g., `<name>/wrapper.hpp`
  CLASS   <class template>         # e.g., `::dbgroup::index::b_tree::BTree`
  LIBRARY <target to be linked>
  PAGE_SIZE                        # optional: the constructor receives a page size
  NO_TEST                          # optional: do not build unit tests of the competitor
)
```

Registered competitors are automatically added to the CLI options and unit tests (`<name>_single_thread_test` and `<name>_multi_thread_test`). Our indexes (i.e., `b_tree`, `bw_tree`, and `art`) are tested with [index-fixtures](https://github.com/dbgroup-nagoya-u/index-fixtures) in their own repositories, so they use `NO_TEST` to skip the unit tests in this repository.

#### Build Options for Unit Testing

- `INDEX_BENCH_BUILD_TESTS`: build unit tests if `ON` (default: `OFF`).

### Build and Run Unit Tests

```bash
mkdir build && cd build
cmake -DCMAKE_BUILD_TYPE=Release -DINDEX_BENCH_BUILD_TESTS=ON ..
make -j
ctest -C Release
```

## Usage

The following command displays available CLI options:

```bash
./build/run_bench --helpshort
```

The following command displays available indexes:

```bash
./build/run_bench --help | grep "as a competitor"
```

For example, if you want to measure Bw-tree's throughput in the YCSB-C workload with 8 threads, execute the following command:

```bash
./build/run_bench --bw_tree --num_thread 8 workload/ycsb_c.yaml
```

We parse CLI options by [Abseil Flags](https://abseil.io/docs/cpp/guides/flags), which is fetched with [cpp-benchmark](https://github.com/dbgroup-nagoya-u/cpp-benchmark) during the build. The common options of benchmarks (`--num_thread`, `--timeout`, `--seed`, `--affinity`, `--timeline_interval`, `--target_latency`, and `--csv`) are those of cpp-benchmark. Note the following points:

- `--num_thread` and `--num_init_thread` use half of logical cores by default.
- `--affinity` pins both worker threads and threads inserting initial data (threads of bulkloading are managed by each index).
- `--timeout` and `--timeline_interval` require units (e.g., `600s`, `10m`, or `1h`); `--timeout` is one hour by default.

Workload YAML files (e.g., [`workload/ycsb_c.yaml`](workload/ycsb_c.yaml)) select the distribution of simulated integer keys by `dataset.src.distribution` (`sequential` if omitted) and its parameters by `dataset.src.params` (defaults if omitted), whose defaults spread keys over the entire 64-bit space:

- `sequential`: keys equal to their IDs (i.e., 0, 1, 2, ...) without parameters.
- `uniform`: keys uniformly distributed within [`min`, `max`] (default: `0` and `0xFFFFFFFFFFFFFFFF`).
- `normal`: keys normally distributed with `mean` and `stddev` (default: 2^63 and 2^60).
- `lognormal`: keys of `floor(2^(log2_mean + log2_stddev * z))` for standard normal variables `z` (default: `log2_mean: 32` and `log2_stddev: 5`).
- `gaussian_mixture`: keys distributed according to a Gaussian mixture of `count` components evenly spaced over the 64-bit space, whose standard deviations are `stddev_ratio` times their spacing (default: `count: 8` and `stddev_ratio: 0.125`, i.e., separated clusters). Instead, `components` can specify arbitrary components, each of which has `mean`, `stddev`, and optional `weight` (default: `1`).

```yaml
dataset:
  type: integer
  src:
    type: simulation
    path: null
    distribution: uniform
    params: { min: 0, max: 0x7FFFFFFFFFFF } # keys in a 47-bit space
```

```yaml
    distribution: gaussian_mixture
    params:
      components:
        - { mean: 1e15, stddev: 1e13 }
        - { mean: 1e18, stddev: 1e16, weight: 3 } # three times as many keys
```

Workload YAML files can include other YAML files by `!include` tags, whose paths are relative to the including files, and merge included mappings by merge keys (`<<`), where keys written beside them take precedence. For example, [`workload/dataset`](workload/dataset) has `dataset` sections of each distribution with default parameters (2e8 keys), and a workload can use one of them as follows (see [`workload/ycsb_a.yaml`](workload/ycsb_a.yaml)).

```yaml
dataset:
  <<: !include dataset/lognormal.yaml
  num: 1e8 # override the number of keys
  has_locality: false
```

Keys of `uniform` accept unsigned integers (e.g., `0x7FFFFFFFFFFF`) or real numbers (e.g., `1e12`). Values out of [0, 2^64) are sampled again, so the tails of `normal` and `lognormal` are truncated. Keys other than sequential ones are generated with `--seed` and `--num_init_thread`, and stored in memory (8 bytes per key). String keys support only `sequential`.

Integer keys can also be loaded from datasets of the [SOSD](https://github.com/learnedsystems/SOSD) format, which consist of the number of keys (a 64-bit unsigned integer) and sorted keys in little endian. Datasets whose paths end with `.b2frame` or `.b2f` are Blosc2 frames that contain the same bytes.

```yaml
dataset:
  type: integer
  src:
    type: sosd
    path: data/books_200M_uint64
    key_type: uint64 # uint64 (default) or uint32; Blosc2 frames use their type size if omitted
  num: 1e8 # all the keys if omitted
```

Duplicate keys are removed with a warning, and unsorted keys are rejected. If a dataset has more keys than `dataset.num`, `--seed` selects them randomly (keeping their distribution), and `--num_init_thread` threads load the dataset. `initialization.num: all` inserts all the keys of a dataset initially, which is useful for workloads without inserts over an entire dataset (zipf workloads without inserts and destruct workloads).

`save_dataset` saves integer keys of a workload YAML file (generated keys or keys loaded from another dataset) as an SOSD dataset, which is compressed by Blosc2 with shuffle, bytedelta, and ZSTD if the output path ends with `.b2frame` or `.b2f`. Saving generated keys skips their generation in later benchmarks, and the same `--seed` reproduces the keys that `run_bench` generates.

```bash
./build/save_dataset --seed 1 workload/ycsb_c.yaml data/uniform_100M_uint64.b2frame
```

String keys can be loaded from text datasets, which consist of the number of keys in the first line and sorted keys in the following lines (one key per line). Datasets whose paths end with `.zst` are compressed by Zstandard.

```yaml
dataset:
  type: string
  src:
    type: text
    path: data/enwiki_titles.txt.zst
  num: 1e7 # all the keys if omitted
```

Keys are sorted in the byte order (e.g., `LC_ALL=C sort`), and line breaks of CRLF are also accepted. Duplicate keys are removed with a warning, and unsorted, empty, or long keys are rejected: each key with a null character must fit in `INDEX_BENCH_MAX_VARLEN_DATA_SIZE`. As integer keys, `--seed` selects `dataset.num` keys randomly if a dataset has more keys.

`format_str_dataset` converts a text file of one string per line (e.g., a column extracted from CSV) into a text dataset: it sorts strings, removes empty and duplicate ones, adds the header, and reports the longest key. `get_str_dataset_stat` outputs percentiles of key lengths in a text dataset.

```bash
./build/format_str_dataset dataset/enwiki-20260501-all-titles data/enwiki_titles.txt.zst
./build/get_str_dataset_stat data/enwiki_titles.txt.zst
```

We prepare scripts in `bin` directory to measure performance with a variety of parameters. You can set parameters for benchmarking by `bin/bench.env` (see [`bin/README.md`](bin/README.md)).

## Acknowledgments

<!-- cSpell:disable -->
This work is based on results from project JPNP16007 commissioned by the New Energy and Industrial Technology Development Organization (NEDO), and it was supported partially by KAKENHI (JP20K19804, JP21H03555, and JP22H03594). We also thank Takayuki Tanabe and our students for contributing to implementations.
