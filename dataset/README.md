# Datasets

This directory holds datasets for benchmarks, which are ignored by Git except for this file. Run the following commands at the root of this repository after building benchmarks (see [README.md](../README.md)).

## Integer Keys

Integer keys are loaded from datasets of the [SOSD](https://github.com/learnedsystems/SOSD) format (e.g., `books_200M_uint64`), which can be downloaded by the scripts of the SOSD repository. `save_dataset` compresses them into Blosc2 frames (`.b2frame` or `.b2f`) through a workload YAML file whose `dataset.src` loads an SOSD dataset:

```yaml
dataset:
  type: integer
  src:
    type: sosd
    path: dataset/books_200M_uint64
```

```bash
./build/release/save_dataset <workload_yaml> dataset/books_200M_uint64.b2frame
```

`save_dataset` also saves simulated keys as an SOSD dataset, which skips generating keys in later benchmarks. [`workload/dataset`](../workload/dataset) has sample `dataset` sections of each distribution with default parameters and 2e8 keys, which `save_dataset` accepts as well as workload YAML files.

```bash
./build/release/save_dataset --seed 1 workload/dataset/lognormal.yaml dataset/lognormal_200M_uint64.b2frame
```

Saved keys are fixed by `--seed` of `save_dataset`, and `--seed` of benchmarks only selects some of them if `dataset.num` is smaller than the number of saved keys.

## String Keys

String keys are loaded from text datasets, which consist of the number of keys in the first line and sorted keys in the following lines. Extract target strings from a source file (one string per line), and then `format_str_dataset` sorts them, removes empty and duplicate ones, and adds the header. Output paths ending with `.zst` are compressed by Zstandard.

Note that `cut` and `awk` split lines by delimiters even in quoted fields of CSV, so check that target columns do not include delimiters.

### GeoNames

[GeoNames](https://www.geonames.org/) provides [names of places all over the world](https://download.geonames.org/export/dump/) as TSV without a header (`name` is the second column). The names include non-ASCII characters in UTF-8, but this does not matter because strings are sorted and compared in byte order. Use the third column (`asciiname`) if you need only ASCII characters.

```bash
wget -P dataset/ https://download.geonames.org/export/dump/allCountries.zip
unzip -p dataset/allCountries.zip | cut -f 2 > dataset/geonames.raw
./build/release/format_str_dataset dataset/geonames.raw dataset/geonames.txt.zst
```

### IMDb Names

[IMDb non-commercial datasets](https://developer.imdb.com/non-commercial-datasets/) provide names of people as TSV with a header (`primaryName` is the second column).

```bash
wget -P dataset/ https://datasets.imdbws.com/name.basics.tsv.gz
zcat dataset/name.basics.tsv.gz | tail -n +2 | cut -f 2 > dataset/imdb_names.raw
./build/release/format_str_dataset dataset/imdb_names.raw dataset/imdb_names.txt.zst
```

### Wikipedia Titles

[All the page titles of English Wikipedia](https://dumps.wikimedia.org/enwiki/latest/) are listed as TSV with a header (`page_namespace` and `page_title`).

```bash
wget -P dataset/ https://dumps.wikimedia.org/enwiki/latest/enwiki-latest-all-titles.gz
zcat dataset/enwiki-latest-all-titles.gz | tail -n +2 | cut -f 2 > dataset/enwiki_titles.raw
./build/release/format_str_dataset dataset/enwiki_titles.raw dataset/enwiki_titles.txt.zst
```

### Statistics

`format_str_dataset` reports the longest key, and `get_str_dataset_stat` outputs percentiles of key lengths. Build benchmarks with `INDEX_BENCH_MAX_VARLEN_DATA_SIZE` that is larger than the longest key (including a null character), or remove long keys before formatting (e.g., `LC_ALL=C awk 'length($0) < 256'` keeps keys of 255 bytes or less).

```bash
./build/release/get_str_dataset_stat dataset/enwiki_titles.txt.zst
```
