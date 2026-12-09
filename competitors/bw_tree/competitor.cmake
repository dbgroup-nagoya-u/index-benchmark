index_bench_competitor_option(bw_tree ON)

#------------------------------------------------------------------------------#
# Configuration
#------------------------------------------------------------------------------#

set(
  BW_TREE_MAX_VARLEN_KEY_SIZE
  ${INDEX_BENCH_MAX_VARLEN_DATA_SIZE}
  CACHE STRING "" FORCE
)

FetchContent_Declare(
  bw_tree
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/bw-tree"
  GIT_TAG "80eb0f1a9f8f223ab14d62c8bad535cd3b6416d7" # v0.2.0
)
FetchContent_MakeAvailable(bw_tree)

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#

index_bench_add_competitor(
  NAME    bw_tree
  LABEL   "dbgroup::bw_tree"
  HEADER  "dbgroup/index/bw_tree/bw_tree.hpp"
  CLASS   "::dbgroup::index::bw_tree::BwTree"
  LIBRARY dbgroup::bw_tree
  PAGE_SIZE
  NO_TEST  # tested with index-fixtures in its repository
)
