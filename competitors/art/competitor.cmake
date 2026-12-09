index_bench_competitor_option(art ON)

#------------------------------------------------------------------------------#
# Configuration
#------------------------------------------------------------------------------#

set(
  ART_MAX_VARLEN_KEY_SIZE
  ${INDEX_BENCH_MAX_VARLEN_DATA_SIZE}
  CACHE STRING "" FORCE
)

FetchContent_Declare(
  art
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/art"
  GIT_TAG "abc7b044bb7256c85f993c2dc61b5626006bd7fc" # v0.2.0
)
FetchContent_MakeAvailable(art)

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#

index_bench_add_competitor(
  NAME    art
  LABEL   "dbgroup::art"
  HEADER  "art/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::ArtWrapper"
  LIBRARY dbgroup::art
  NO_TEST  # tested with index-fixtures in its repository
)
