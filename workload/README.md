# Workloads

`run_bench` receives a workload YAML file, which specifies operations, a dataset, and initial records of a benchmark. This directory has the following sample workloads, and commands in this file are run at the root of this repository (see [README.md](../README.md)).

| File | Workload | Operations |
|:--|:--|:--|
| [`write_intensive.yaml`](write_intensive.yaml) | `zipf` | 50% reads and 50% updates |
| [`read_intensive.yaml`](read_intensive.yaml) | `zipf` | 95% reads and 5% updates |
| [`read_only.yaml`](read_only.yaml) | `zipf` | 100% reads |
| [`read_latest.yaml`](read_latest.yaml) | `zipf` | 95% reads of the latest records and 5% inserts |
| [`scan_latest.yaml`](scan_latest.yaml) | `zipf` | 95% scans of 1 to 100 records from the latest ones and 5% inserts |
| [`insert_stream.yaml`](insert_stream.yaml) | `timestamp` | 100% writes of timestamps |
| [`scan_stream.yaml`](scan_stream.yaml) | `timestamp` | scans of 1 to 100 latest records and writes of timestamps by a half of threads each |
| [`construct.yaml`](construct.yaml) | `construct` | inserts of all the keys into an empty index |
| [`destruct.yaml`](destruct.yaml) | `destruct` | deletes of all the keys from a full index |

The first five workloads are derived from the YCSB workloads A to E in this order, but they do not reproduce YCSB exactly:

- `scan_latest.yaml` starts scans from the latest records, while YCSB-E selects records regardless of their insertion order.
- Zipf distributions have a skew of 1.0 instead of 0.99.
- `dataset.has_locality` selects whether popular records are scattered over all the keys as YCSB (`false`, the default of the samples) or adjacent (`true`). With `true`, `read_latest.yaml` and `scan_latest.yaml` also insert records at the tail of keys, and their initial records are the smallest keys of a dataset.

Give one of them to `run_bench` as follows:

```bash
./build/release/run_bench --bw_tree --num_thread 8 workload/read_only.yaml
```

- [Workload Types](#workload-types)
    - [Operations](#operations)
    - [Zipf Workloads](#zipf-workloads)
    - [Timestamp Workloads](#timestamp-workloads)
    - [Construct/Destruct Workloads](#constructdestruct-workloads)
- [Datasets](#datasets)
    - [Simulated Integer Keys](#simulated-integer-keys)
    - [Including YAML Files](#including-yaml-files)
    - [SOSD Datasets](#sosd-datasets)
    - [Text Datasets](#text-datasets)

## Workload Types

`workload` selects one of `zipf`, `timestamp`, `construct`, and `destruct`.

### Operations

`zipf` and `timestamp` workloads consist of a list of phases in `operations`, but a single phase may be given as a map. Each phase has the following settings, and `warm_up_phases` regards leading phases as warm-up, which are excluded from overall results.

- `ratios`: the ratios of operation types, which do not need to be normalized (e.g., `{ read: 50, update: 50 }`).
- `scan_size`: the number of records read by each scan, which is a fixed value (e.g., `100`) or a uniform distribution with a closed range (e.g., `{ min: 1, max: 100 }`, as YCSB-E does).
- `per_thread`: assign operation types to worker threads according to `ratios` if `true`, instead of selecting them for each operation.
- `duration`: the duration of the phase in seconds.

Operation types are as follows. `insert_relevant` and `update_relevant` use available operations of each index, so they are useful to compare indexes with different APIs.

- `read`: read the payload of a key.
- `scan`: scan records from a key in ascending order.
- `scan_begin`: scan records from the head of an index in ascending order.
- `scan_end`: scan records from the tail of an index in descending order (only for indexes with backward scans).
- `write`: write a key/payload pair blindly.
- `upsert`: insert or update a key/payload pair.
- `insert`: insert a key/payload pair if the key does not exist.
- `update`: update the payload of an existing key.
- `insert_relevant`: perform `write`, `insert`, or `upsert` (in this order of preference).
- `update_relevant`: perform `write` or `update` (in this order of preference).
- `delete`: delete a key and its payload.

### Zipf Workloads

Records have IDs in [0, `dataset.num`), and those in [0, `initialization.num`) are inserted initially. Insert operations (i.e., `insert` and `insert_relevant`) add new records with sequential IDs, and the other operations choose existing records by `key_distribution` of each phase, as YCSB does.

- `key_distribution`: `zipfian` (the oldest records are popular), `scrambled_zipfian` (popular records are scattered), or `latest` (recently inserted records are popular).
- `skew_parameter`: the skew of Zipf distributions (e.g., `1.0`).
- `vary_hot_spot`: change popular records in each phase if `true` (optional), which `zipfian` with inserts does not support.
- `dataset.has_locality`: map record IDs to sorted keys as is if `true`, or scatter them over all the keys by a permutation otherwise (i.e., initial records are selected randomly from the entire key space).
- `initialization.num`: the number of initial records. `all` inserts all the keys of a dataset, which is useful for workloads without inserts.

### Timestamp Workloads

Write operations use the current timestamps as keys, which are generated by RDTSCP or `std::chrono` (see `INDEX_BENCH_USE_RDTSCP` in [README.md](../README.md)).

- `reversed`: reverse the order of timestamps (i.e., bitwise NOT) if `true`, so that `scan_begin` reads the latest records.
- `initialization.num`: the number of initial records with past timestamps (optional).
- `initialization.interval`: the interval of initial timestamps (default: `1`).

### Construct/Destruct Workloads

Construct workloads insert records other than initial ones into an index, and destruct workloads delete the initial ones. These workloads have no phases and finish when all the records are processed.

- `partitioned`: assign a contiguous range of records to each worker thread if `true`, or interleave records among worker threads otherwise.
- `reversed`: process records in the descending order if `true`.
- `dataset.has_locality`: process records in the order of keys if `true`, or in a random order otherwise.
- `initialization.num`: the number of initial records (e.g., `all` for destruct workloads).

## Datasets

### Simulated Integer Keys

Workload YAML files select the distribution of simulated integer keys by `dataset.src.distribution` (`sequential` if omitted) and its parameters by `dataset.src.params` (defaults if omitted), whose defaults spread keys over the entire 64-bit space:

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

Keys of `uniform` accept unsigned integers (e.g., `0x7FFFFFFFFFFF`) or real numbers (e.g., `1e12`). Values out of [0, 2^64) are sampled again, so the tails of `normal` and `lognormal` are truncated. Keys other than sequential ones are generated with `--seed` and `--num_init_thread`, and stored in memory (8 bytes per key). String keys support only `sequential`.

### Including YAML Files

Workload YAML files can include other YAML files by `!include` tags, whose paths are relative to the including files, and merge included mappings by merge keys (`<<`), where keys written beside them take precedence. For example, [`dataset`](dataset) has `dataset` sections of each distribution with default parameters (2e8 keys), and a workload can use one of them as follows (see [`write_intensive.yaml`](write_intensive.yaml)).

```yaml
dataset:
  <<: !include dataset/lognormal.yaml
  num: 1e8 # override the number of keys
  has_locality: false
```

### SOSD Datasets

Integer keys can also be loaded from datasets of the [SOSD](https://github.com/learnedsystems/SOSD) format, which consist of the number of keys (a 64-bit unsigned integer) and sorted keys in little endian. Datasets whose paths end with `.b2frame` or `.b2f` are Blosc2 frames that contain the same bytes (see `INDEX_BENCH_USE_BLOSC2` in [README.md](../README.md)).

```yaml
dataset:
  type: integer
  src:
    type: sosd
    path: dataset/books_200M_uint64
    key_type: uint64 # uint64 (default) or uint32; Blosc2 frames use their type size if omitted
  num: 1e8 # all the keys if omitted
```

Duplicate keys are removed with a warning, and unsorted keys are rejected. If a dataset has more keys than `dataset.num`, `--seed` selects them randomly (keeping their distribution), and `--num_init_thread` threads load the dataset.

`save_dataset` saves integer keys of a workload YAML file (generated keys or keys loaded from another dataset) as an SOSD dataset, which is compressed by Blosc2 with shuffle, bytedelta, and Zstandard if the output path ends with `.b2frame` or `.b2f`. Saving generated keys skips their generation in later benchmarks, and the same `--seed` reproduces the keys that `run_bench` generates.

```bash
./build/release/save_dataset --seed 1 workload/read_only.yaml dataset/uniform_100M_uint64.b2frame
```

### Text Datasets

String keys can be loaded from text datasets, which consist of the number of keys in the first line and sorted keys in the following lines (one key per line). Datasets whose paths end with `.zst` are compressed by Zstandard.

```yaml
dataset:
  type: string
  src:
    type: text
    path: dataset/enwiki_titles.txt.zst
  num: 1e7 # all the keys if omitted
```

Keys are sorted in the byte order (e.g., `LC_ALL=C sort`), and line breaks of CRLF are also accepted. Duplicate keys are removed with a warning, and unsorted, empty, or long keys are rejected: each key with a null character must fit in `INDEX_BENCH_MAX_VARLEN_DATA_SIZE`. As integer keys, `--seed` selects `dataset.num` keys randomly if a dataset has more keys.

`format_str_dataset` converts a text file of one string per line (e.g., a column extracted from CSV) into a text dataset: it sorts strings, removes empty and duplicate ones, adds the header, and reports the longest key. `get_str_dataset_stat` outputs percentiles of key lengths in a text dataset. See [`dataset/README.md`](../dataset/README.md) for preparing datasets.

```bash
./build/release/format_str_dataset dataset/enwiki_titles.raw dataset/enwiki_titles.txt.zst
./build/release/get_str_dataset_stat dataset/enwiki_titles.txt.zst
```
