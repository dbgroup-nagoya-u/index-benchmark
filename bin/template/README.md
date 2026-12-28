# Config Files and Workload Templates

This file describes config files of [`measure.py`](../measure.py), workload templates in this directory, and output CSV files. See [the README of cpp-benchmark-measure](https://github.com/dbgroup-nagoya-u/cpp-benchmark/blob/main/tools/measure/README.md) for all the forms of values and parameters.

- [Config Files](#config-files)
- [Workload Parameters](#workload-parameters)
    - [Overriding Fields](#overriding-fields)
    - [Switching Read and Scan Operations](#switching-read-and-scan-operations)
    - [Switching Templates](#switching-templates)
    - [Varying Parameters One at a Time](#varying-parameters-one-at-a-time)
- [Templates](#templates)
- [Datasets](#datasets)
- [Output CSV Files](#output-csv-files)

## Config Files

A config file gives a workload YAML file as a template, workload parameters overriding the template, competitors, and CLI options of `run_bench` (e.g., [`zipf.yaml`](../zipf.yaml)). Paths are relative to the config file.

```yaml
template: template/zipf.yaml  # a workload YAML file used as a template
repeat: 5                     # repeat each benchmark (default: 1)

competitors: [b_tree, bw_tree, art]  # names given by `run_bench --list_competitors`

# the other keys are CLI options of run_bench (a list is swept)
num_thread: { divide_cpus: 8 }  # e.g., [1, 2, 4, ..., 14, 16] with 16 CPUs
affinity: scatter
page_size: { start: 512, stop: 65536, factor: 2 }
seed: null  # omitted (i.e., the default value)
timeout: 1h

params:  # workload parameters overriding the template (see below)
  skew:
    path: operations.skew_parameter
    values: { start: 0.0, stop: 2.0, step: 0.25 }
```

- CLI options are checked with `run_bench --helpfull` before measurement. `--csv` and `--list_competitors` are given by the script, and competitors are given only by `competitors`.
- Values of CLI options are a value, a list, a range (`{start, stop, step}`, `{start, stop, divide}`, or `{start, stop, factor}`), or the number of threads depending on available CPUs (`{max_cpus: true}` or `{divide_cpus: n}`).
- Give options that affect performance (e.g., `num_thread` and `page_size`) even if they are default ones, so that the results show them.
- Competitors that do not receive a page size (i.e., those other than the B<sup>+</sup>-tree and the Bw-tree) are measured for each value of `page_size` with the same settings.

## Workload Parameters

Each parameter in `params` is output as a CSV column with its name. The script expands `!include` tags and merge keys (`<<`) of templates as `run_bench` does, overrides their fields, and gives the generated workloads to `run_bench` as temporary files.

### Overriding Fields

`path` gives a dot-separated path of a field in a template, and `values` gives a list or a range of its values. `complement` sets one minus each value to other fields, which keeps the sum of ratios.

```yaml
params:
  index_size:
    path: dataset.num
    values: [1e8]  # a list even for a single value
  write_ratio:
    path: operations.ratios.update_relevant
    complement: operations.ratios.read  # set to one minus each value
    values: { start: 0.0, stop: 1.0, step: 0.1 }
```

Give fixed fields that may change results as parameters with a single value (e.g., `index_size` above), so that the results show them and the results of different config files have the same columns.

### Switching Read and Scan Operations

`values` can also map values of a parameter to fields to be set. The sample config files combine it with `complement` of multiple fields to measure write ratios with read or scan operations: `write_ratio` sets one minus each value to both `read` and `scan`, and then `query` sets the other to zero.

```yaml
params:
  write_ratio:
    path: operations.ratios.update_relevant
    complement: [operations.ratios.read, operations.ratios.scan]
    values: [0.0, 0.05, 0.5]
  query:  # after write_ratio
    values:
      read: { operations.ratios.scan: 0 }
      scan: { operations.ratios.read: 0 }
```

Parameters override fields in the order of their declarations, so give `query` after `write_ratio`. Otherwise, `write_ratio` overwrites the zero ratio, and read and scan operations are mixed. The template needs `scan_size` for scan operations.

### Switching Templates

`template` in a parameter switches templates instead of `template` at the top level (e.g., [`basic.yaml`](../basic.yaml)). Its keys are values of the parameter.

```yaml
params:
  workload:
    template:
      write_intensive: template/write_intensive.yaml
      read_only: template/read_only.yaml
  duration:  # after workload, overriding a field of each template
    path: operations.duration
    values: [10]
```

Parameters declared after it override fields of each template, so the templates of [`basic.yaml`](../basic.yaml) have the same paths of the fields. For example, `dataset` replaces integer keys of the templates with strings, and gives the number of initial records (`initialization.num`) instead of `dataset.num` for integers as the other templates of Zipf workloads with inserts require (e.g., [`read_latest.yaml`](read_latest.yaml)).

### Varying Parameters One at a Time

Parameters and CLI options with `default` are varied one at a time, while the others are fixed to their defaults (e.g., [`zipf.yaml`](../zipf.yaml)). This measures performance over each of them in one config file, and outputs the results to the same CSV file.

```yaml
num_thread: { values: { divide_cpus: 8 }, default: { max_cpus: true } }

params:
  write_ratio:
    path: operations.ratios.update_relevant
    complement: [operations.ratios.read, operations.ratios.scan]
    values: { start: 0.0, stop: 1.0, step: 0.1 }
    default: [0.05, 0.5]
  skew:
    path: operations.skew_parameter
    values: { start: 0.0, stop: 2.0, step: 0.25 }
    default: 1.0
```

- The above config file varies `num_thread` with `write_ratio` of 0.05 and 0.5 and `skew` of 1.0, then `write_ratio` with all the available CPUs, and finally `skew`. Parameters without `default` (e.g., `query`) take all their values in each of them.
- Combinations measured before are skipped (e.g., those with all the defaults), so that each combination is measured once.
- `--vary` selects parameters to be varied (e.g., `--vary skew` to measure performance over skew parameters again).

## Templates

Templates in this directory are placed apart from [sample workloads](../../workload) with their datasets, so that changes of the samples do not affect measurement. See [`workload/README.md`](../../workload/README.md) for fields of workloads.

- [`zipf.yaml`](zipf.yaml): Zipf workloads of [`zipf.yaml`](../zipf.yaml), whose overridden fields are marked by comments.
- [`write_intensive.yaml`](write_intensive.yaml), [`read_intensive.yaml`](read_intensive.yaml), [`read_only.yaml`](read_only.yaml), [`read_latest.yaml`](read_latest.yaml), and [`scan_latest.yaml`](scan_latest.yaml): workloads of [`basic.yaml`](../basic.yaml) and [`timeline.yaml`](../timeline.yaml), whose overridden fields are marked by comments. The config files do not use `read_latest.yaml` and `scan_latest.yaml`. Those without inserts select keys by `zipfian` instead of `scrambled_zipfian`, because `has_locality: false` scatters popular records with the same effect.
- [`construct.yaml`](construct.yaml) and [`destruct.yaml`](destruct.yaml): construct and destruct workloads of [`construct.yaml`](../construct.yaml), where `dataset` gives keys to be inserted or deleted.
- [`stream.yaml`](stream.yaml): timestamp workloads of [`stream.yaml`](../stream.yaml), where `index_size` is the number of initial records with past timestamps, and `write_ratio` divides operations into writes and scans of the latest records (`scan_begin`). It does not use datasets.

## Datasets

The templates include [`dataset/uniform.yaml`](dataset/uniform.yaml), which loads keys from `dataset/uniform_uint64.b2f`. Paths of datasets are relative to the current directory (i.e., the root of this repository), unlike `!include` tags. [`dataset/uniform_src.yaml`](dataset/uniform_src.yaml) generates the keys for the file by `save_dataset` (see [`dataset/README.md`](../../dataset/README.md)).

```bash
./build/release/save_dataset --seed 1 bin/template/dataset/uniform_src.yaml dataset/uniform_uint64.b2f
```

The dataset has 4e8 keys, which are more than initial records of the templates (1e8) so that `read_latest` and `scan_latest` can insert keys.

## Output CSV Files

Each row consists of `datetime` (the local date and time when each run starts, also output in the progress), the workload parameters, `impl`, CLI options, and `cpus` (the number of logical CPUs available in measurement) in lexicographical order of their names, and the following columns output by `run_bench` (e.g., `datetime,affinity,cpus,duration,impl,index_size,num_thread,page_size,query,skew,use_bulkload,write_ratio,metric,op,stat,value`). The order does not depend on config files, so that results of config files with the same parameters and options can be added to one CSV file with `--append`. Options that do not affect performance (`mem_usage`, `memory_timeline`, `target_latency`, `timeline_interval`, and `timeout`) and those omitted by `null` are not output as columns.

| `metric`     | `op`                                    | `stat`                     | `value`        |
| ------------ | --------------------------------------- | -------------------------- | -------------- |
| `Throughput` | an operation (e.g., `Read`) or `Total`  | `Avg`                      | ops/s          |
| `Latency`    | an operation (e.g., `Read`) or `Total`  | a quantile (e.g., `0.99`)  | ns             |
| `Memory`     | `Used` or `Allocated`                   | `Total`                    | bytes          |

Throughput counts processed records rather than operations: each scan (`Scan`, `ScanBegin`, and `ScanEnd`) counts the records it reads (e.g., 100 for `scan_size: 100`), and the other operations count one record each. Scan throughput is thus that of read records, and `Total` with scans is dominated by them; divide scan throughput by the average scan size to obtain the number of scans.
