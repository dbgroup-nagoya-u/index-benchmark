index_bench_competitor_option(b_tree ON)

#------------------------------------------------------------------------------#
# Configuration
#------------------------------------------------------------------------------#

set(
  B_TREE_DEFAULT_PAGE_SIZE
  ${INDEX_BENCH_PAGE_SIZE}
  CACHE STRING "" FORCE
)
set(
  B_TREE_MAX_VARLEN_KEY_SIZE
  ${INDEX_BENCH_MAX_VARLEN_DATA_SIZE}
  CACHE STRING "" FORCE
)

FetchContent_Declare(
  b_tree
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/b-tree"
  GIT_TAG "5a9011d69b853ae6f4958342b6729bcdfb0682bc" # v0.3.0
)
FetchContent_MakeAvailable(b_tree)

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#

index_bench_add_competitor(
  NAME    b_tree
  LABEL   "dbgroup::b_tree"
  HEADER  "dbgroup/b_tree/b_tree.hpp"
  CLASS   "::dbgroup::index::b_tree::BTree"
  LIBRARY dbgroup::b_tree
  PAGE_SIZE
)
