index_bench_competitor_option(skip_list ON)

#------------------------------------------------------------------------------#
# Configuration
#------------------------------------------------------------------------------#

set(
  SKIP_LIST_MAX_VARLEN_KEY_SIZE
  ${INDEX_BENCH_MAX_VARLEN_DATA_SIZE}
  CACHE STRING "" FORCE
)

FetchContent_Declare(
  skip_list
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/skip-list"
  GIT_TAG "4d8aba6eada05aa563dcd7c49d790db35539ed01" # v0.2.0
)
FetchContent_MakeAvailable(skip_list)

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#

index_bench_add_competitor(
  NAME    skip_list
  LABEL   "dbgroup::skip_list"
  HEADER  "skip_list/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::SkipListWrapper"
  LIBRARY dbgroup::skip_list
  NO_TEST  # tested with index-fixtures in its repository
)
