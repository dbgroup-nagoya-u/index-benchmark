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
sudo apt update && sudo apt install -y \
  build-essential \
  cmake \
  libzstd-dev
cd <path_to_your_workspace>
git clone https://github.com/dbgroup-nagoya-u/index-benchmark.git
```

CMake fetches the other dependencies during the configuration: [cpp-utility](https://github.com/dbgroup-nagoya-u/cpp-utility), [cpp-benchmark](https://github.com/dbgroup-nagoya-u/cpp-benchmark) with [Abseil](https://abseil.io/), [yaml-cpp](https://github.com/jbeder/yaml-cpp), index implementations to be compared, and [index-fixtures](https://github.com/dbgroup-nagoya-u/index-fixtures) with [GoogleTest](https://github.com/google/googletest) for unit tests.

#### Using An Efficient Memory Allocator

We use [mimalloc](https://github.com/microsoft/mimalloc) for efficient memory allocation in release builds by default (see `INDEX_BENCH_OVERRIDE_MIMALLOC`). If mimalloc is not [installed](https://github.com/microsoft/mimalloc#macos-linux-bsd-etc), CMake fetches and builds it from GitHub.

#### Preparation for Existing Implementations

Yakushima uses Threading Building Blocks of [Intel oneAPI Toolkit](https://www.intel.com/content/www/us/en/developer/tools/oneapi/oneapi-toolkit.html), so please [prepare Intel oneAPI Toolkit](https://www.intel.com/content/www/us/en/docs/oneapi-toolkit/installation-guide-linux/latest/overview.html) in advance or turn off `INDEX_BENCH_BUILD_YAKUSHIMA`. If you prefer to install oneTBB separately, you can install the following package instead of `intel-basekit`:

```bash
sudo apt install intel-oneapi-tbb-devel
```

You also need the following package for Yakushima (`libgoogle-glog-dev`).

```bash
sudo apt install libgoogle-glog-dev
```

You also need the following package for Masstree-&beta; (`autoconf`).

```bash
sudo apt install autoconf
```

### Build Options

#### Utility Options

- `INDEX_BENCH_USE_RDTSCP`: generate timestamps for timestamp workloads by RDTSCP if `ON` (default: `ON` if the build machine supports RDTSCP with invariant TSC).
- `INDEX_BENCH_USE_BLOSC2`: read and write SOSD datasets compressed by [Blosc2](https://github.com/Blosc/c-blosc2) (`.b2frame` or `.b2f`) if `ON` (default: `ON`). Blosc2 is fetched during the configuration.

#### Data and Page Sizes

- `INDEX_BENCH_MAX_VARLEN_DATA_SIZE`: the expected maximum size of variable-length keys in bytes (default: `256`).
- `INDEX_BENCH_PAGE_SIZE`: the default page size in bytes for competitors that receive one (default: `1024`). The `--page_size` CLI option overrides this value at runtime.

#### Memory Allocation

- `INDEX_BENCH_OVERRIDE_MIMALLOC`: override entire memory allocation with mimalloc if `ON`, or only in release builds (i.e., `CMAKE_BUILD_TYPE=Release`) if `AUTO` (default: `AUTO`).

#### Benchmarking Targets

The following indexes are compared in benchmarks, and their options are `ON` by default.

- `INDEX_BENCH_BUILD_B_TREE`: build a benchmarker with a B<sup>+</sup>-tree if `ON` (default: `ON`).
- `INDEX_BENCH_BUILD_BW_TREE`: build a benchmarker with a Bw-tree if `ON` (default: `ON`).
- `INDEX_BENCH_BUILD_ART`: build a benchmarker with an adaptive radix tree (ART) if `ON` (default: `ON`).
- `INDEX_BENCH_BUILD_SKIP_LIST`: build a benchmarker with a skip list if `ON` (default: `ON`).
    - It does not support backward scans, and thus workloads with `scan_end` skip it.
- `INDEX_BENCH_BUILD_MASSTREE`: build a benchmarker with Masstree if `ON` (default: `ON`).
    - Its repository is private, so fetching it requires SSH access to GitHub. It does not support scan operations, and thus workloads with scans skip it.
    - It is registered for each lock class (`omcs`: `OMCSLock` and `opt`: `OptimisticLock`) as `masstree_six_<lock>` (e.g., `--masstree_six_omcs`), where `six` means that writers use SIX locks.
    - The latest version with AVX-512 instructions for searching interior nodes is also registered as `masstree_simd_<lock>` for evaluation if the build machine supports them. The default version does not use SIMD instructions, so compare it with `masstree_six_<lock>`.
    - The version prefetching nodes before searching them (the `eval/prefetch` branch) is also registered as `masstree_prefetch_<lock>`, and that with AVX-512 instructions as `masstree_prefetch_simd_<lock>`, for evaluation. Thus, Masstrees without/with SIMD instructions and prefetching (i.e., four versions) can be compared.
- `INDEX_BENCH_BUILD_MASSTREE_BETA`: build a benchmarker with Masstree-&beta; if `ON` (default: `ON`).
    - The reference implementation of Masstree by the authors of the original paper.
- `INDEX_BENCH_BUILD_YAKUSHIMA`: build a benchmarker with Yakushima if `ON` (default: `ON`).
    - A Masstree implementation in [Tsurugi DB](https://github.com/project-tsurugi/tsurugidb).
    - A patched version is also registered as `yakushima_slice` for evaluation (i.e., `--yakushima_slice`). It splits border nodes between different key slices as the original Masstree does, so that it searches interior nodes only by comparing key slices as integers (see [`split_by_key_slice.patch`](competitors/yakushima/split_by_key_slice.patch)).
    - The patched version that also prefetches nodes before searching them is registered as `yakushima_slice_prefetch` for evaluation (see [`prefetch_nodes.patch`](competitors/yakushima/prefetch_nodes.patch)).
    - The patched versions with AVX-512 instructions for searching interior nodes are registered as `yakushima_slice_simd` and `yakushima_slice_prefetch_simd` for evaluation if the build machine supports them (see [`search_with_avx512.patch`](competitors/yakushima/search_with_avx512.patch)). Thus, the patched versions without/with SIMD instructions and prefetching (i.e., four versions) can be compared as Masstrees.

##### Features of Our Indexes

The following table summarizes the features of our indexes. All of them support variable-length keys and bulkloading.

| Index | Concurrency control | Progress of point reads | Progress of writes | Key types | Scans | Atomic unit of scans |
|:--|:--|:--|:--|:--|:--|:--|
| B<sup>+</sup>-tree | Optimistic locks | Deadlock-free | Deadlock-free | Any types with comparators | Forward, backward | Leaf node |
| Bw-tree | CAS with delta records | Lock-free | Lock-free | Any types with comparators | Forward, backward | Leaf node |
| ART | ROWEX | Wait-free | Deadlock-free | Binary-comparable types | Forward, backward | Record |
| Skip list | CAS | Wait-free | Lock-free | Any types with comparators | Forward | Record |

- Progress (memory allocation and the assignment of thread IDs are excluded):
    - *Deadlock-free*: some thread always completes its operation unless a thread holding a lock stalls. Reads with optimistic locks do not acquire locks in general, but they wait for or retry after writes on the same node.
    - *Lock-free*: some thread always completes its operation even if others stall. In the Bw-tree, reads never wait for other threads but may retry after structure modifications, and writes wait for structure modifications by other threads for a fixed time and then help them.
    - *Wait-free*: every thread completes its operation in a finite number of its own steps regardless of the others. Reads in the ART and the skip list never retry. ROWEX (read-optimized write exclusion) achieves this in the ART, while writes lock the nodes to be modified.
- Key types: keys must be trivially copyable in all the indexes.
    - *Any types with comparators*: keys are sorted by a given comparator.
    - *Binary-comparable types*: the order of keys must be equal to that of their byte sequences because comparators are not available. Integers (up to 64 bits) and floating point numbers are converted into such sequences automatically, and byte strings are used as they are. The other types (e.g., structs) require specializing `::dbgroup::index::ConvertToBinaryData` and `::dbgroup::index::ConvertFromBinaryData` to keep their order.
- Atomic unit of scans: records in each unit are read consistently, but a scan over multiple units may observe concurrent writes partially.

##### Adding Benchmarking Targets

Each benchmarking target (i.e., a competitor) has its own directory in [`competitors`](competitors). See [`competitors/README.md`](competitors/README.md) for adding competitors.

#### Build Options for Unit Testing

- `INDEX_BENCH_BUILD_TESTS`: build unit tests if `ON` (default: `OFF`).
- `DBGROUP_TEST_THREAD_NUM`: the maximum number of threads to perform unit tests (default: `8`).
- `DBGROUP_TEST_SANITIZER`: sanitizers for unit tests and their dependencies (default: `none`). Do not use them with mimalloc, which is enabled in release builds by default.
    - `thread`: use ThreadSanitizer. We recommend Clang 18 or later.
    - `address`: use AddressSanitizer and UndefinedBehaviorSanitizer.

Please refer to [index-fixtures](https://github.com/dbgroup-nagoya-u/index-fixtures?tab=readme-ov-file#build-options) for more build options.

### Build and Run Unit Tests

```bash
cmake -S . -B build/release \
  -DCMAKE_BUILD_TYPE=Release \
  -DINDEX_BENCH_BUILD_TESTS=ON
cmake --build build/release --parallel
ctest --test-dir build/release
```

## Usage

The following command displays available CLI options:

```bash
./build/release/run_bench --helpshort
```

The following command displays available indexes (i.e., the names of their CLI options):

```bash
./build/release/run_bench --list_competitors
```

For example, if you want to measure Bw-tree's throughput in the read-only workload with 8 threads, execute the following command:

```bash
./build/release/run_bench --bw_tree --num_thread 8 workload/read_only.yaml
```

We parse CLI options by [Abseil Flags](https://abseil.io/docs/cpp/guides/flags), which is fetched with [cpp-benchmark](https://github.com/dbgroup-nagoya-u/cpp-benchmark) during the build. The common options of benchmarks (`--num_thread`, `--timeout`, `--seed`, `--affinity`, `--timeline_interval`, `--target_latency`, `--memory_timeline`, and `--csv`) are those of cpp-benchmark. Note the following points:

- `--num_thread` and `--num_init_thread` use half of logical cores by default.
- `--affinity` pins both worker threads and threads inserting initial data (threads of bulkloading are managed by each index).
- `--use_bulkload` builds initial indexes by bulkloading if competitors support it (default: `false`); otherwise, initial records are inserted one by one in a random order (timestamp workloads assign a contiguous range of records to each thread, which inserts them in ascending order of keys).
- `--timeout` and `--timeline_interval` require units (e.g., `600s`, `10m`, or `1h`); `--timeout` is one hour by default.
- `--memory_timeline` outputs memory usage for each interval of `--timeline_interval`, which excludes memory used before constructing indexes (e.g., datasets). It disables transparent huge pages of the process, because the RSS grows in units of huge pages and hides memory allocated during measurement, and thus performance may differ from runs without it.

Workload YAML files (e.g., [`workload/read_only.yaml`](workload/read_only.yaml)) specify operations, datasets, and initial records of benchmarks. See [`workload/README.md`](workload/README.md) for their settings and datasets.

We prepare scripts in `bin` directory to measure performance over a variety of parameters with workload templates and to plot the results (see [`bin/README.md`](bin/README.md)).

## Acknowledgments

<!-- cSpell:disable -->
This work is based on results from project JPNP16007 commissioned by the New Energy and Industrial Technology Development Organization (NEDO), and it was supported partially by KAKENHI (JP20K19804, JP21H03555, JP22H03594, and JP25K21206). We also thank Takayuki Tanabe and our students for contributing to implementations.

We used Claude, an AI model developed by Anthropic, to assist with development tasks such as debugging.
