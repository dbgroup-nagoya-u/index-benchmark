# Index Benchmark

[![Ubuntu-20.04](https://github.com/dbgroup-nagoya-u/index-benchmark/actions/workflows/unit_tests.yaml/badge.svg)](https://github.com/dbgroup-nagoya-u/index-benchmark/actions/workflows/unit_tests.yaml)

- [Build](#build)
    - [Prerequisites](#prerequisites)
    - [Build Options](#build-options)
    - [Build and Run Unit Tests](#build-and-run-unit-tests)
- [Usage](#usage)
- [Acknowledgments](#acknowledgments)

## Build

### Prerequisites

```bash
sudo apt update && sudo apt install -y build-essential cmake libgflags-dev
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
- `INDEX_BENCH_BUILD_ALEX_OLC`: build a benchmarker with OLC based ALEX if `ON` (default: `OFF`). It supports only integer keys and requires workloads with bulkloading (`use_bulkload: true`) because inserting records into an empty or a small index spins forever. Note that its lookups update per-node statistics as in the original ALEX, which limits the scalability of read-heavy workloads with clustered hot keys.
    - `INDEX_BENCH_ALEX_OLC_LOOKUP_STATS`: count lookups per data node for the cost model if `ON` (default: `ON`). If `OFF`, lookups do not update the statistics, but the cost model regards data nodes as write-only ones.
- `INDEX_BENCH_BUILD_SALI`: build a benchmarker with SALI if `ON` (default: `OFF`). It supports only integer keys, and its write operations are fixed by `competitors/sali/sali.patch`.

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
  TEST_KEYS <key types>            # optional: key types for unit tests (default: `UInt8 Var`)
  TEST_FILTER <filter>             # optional: a GoogleTest filter for unit tests
  PAGE_SIZE                        # optional: the constructor receives a page size
)
```

Registered competitors are automatically added to the CLI options and unit tests (`<name>_single_thread_test` and `<name>_multi_thread_test`).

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

We prepare scripts in `bin` directory to measure performance with a variety of parameters. You can set parameters for benchmarking by `bin/bench.env` (see [`bin/README.md`](bin/README.md)).

## Acknowledgments

<!-- cSpell:disable -->
This work is based on results from project JPNP16007 commissioned by the New Energy and Industrial Technology Development Organization (NEDO), and it was supported partially by KAKENHI (JP20K19804, JP21H03555, and JP22H03594). We also thank Takayuki Tanabe and our students for contributing to implementations.
