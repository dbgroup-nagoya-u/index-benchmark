# Competitors

Each benchmarking target (i.e., a competitor) has its own directory `competitors/<name>/` and registers itself in `competitors/<name>/competitor.cmake` (see [`b_tree/competitor.cmake`](b_tree/competitor.cmake) and [`cmake/competitor.cmake`](../cmake/competitor.cmake)). If a competitor does not provide the standard index APIs, put a wrapper class into `competitors/<name>/wrapper.hpp` (see [`yakushima`](yakushima)).

```cmake
index_bench_competitor_option(<name> <ON|OFF>)  # defines INDEX_BENCH_BUILD_<NAME>

# fetch and build the competitor here

index_bench_add_competitor(
  NAME    <name>                   # used as a CLI flag (e.g., `--<name>`)
  LABEL   <label for outputs>
  HEADER  <header to be included>  # e.g., `<name>/wrapper.hpp`
  CLASS   <class template>         # e.g., `::dbgroup::index::b_tree::BTree`
  LIBRARY <target to be linked>
  TEST_KEYS <key types>            # optional: key types of unit tests (default: `UInt8 Var`)
  TEST_FILTER <filter>             # optional: a GoogleTest filter of unit tests (default: all tests)
  PAGE_SIZE                        # optional: the constructor receives a page size
  NO_TEST                          # optional: do not build unit tests of the competitor
)
```

Registered competitors are automatically added to the CLI options and unit tests (`<name>_single_thread_test` and `<name>_multi_thread_test`). Our indexes (i.e., `b_tree`, `bw_tree`, `art`, and `skip_list`) are tested with [index-fixtures](https://github.com/dbgroup-nagoya-u/index-fixtures) in their own repositories, so they use `NO_TEST` to skip the unit tests in this repository.
