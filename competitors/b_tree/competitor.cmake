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
  GIT_TAG "f590645ac3b86d928f04ebe63526d69585950ba4" # v0.4.0
)
FetchContent_MakeAvailable(b_tree)

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#
# B-trees are registered for each lock class as follows:
#
#   index_bench_add_b_tree(
#     NAME  <name>
#     LABEL <a label for outputs>
#     LOCK  <a lock class (e.g., "::dbgroup::lock::OMCSLock")>
#   )
#
# The lock class must satisfy `::dbgroup::lock::OptimisticallyLockable` and must
# not contain commas because it is passed through C++ macros.

function(index_bench_add_b_tree)
  cmake_parse_arguments(PARSE_ARGV 0 B_TREE "" "NAME;LABEL;LOCK" "")
  foreach(KEY NAME LABEL LOCK)
    if(NOT B_TREE_${KEY})
      message(FATAL_ERROR "[index_bench_add_b_tree] ${KEY} is required.")
    endif()
  endforeach()
  if(B_TREE_LOCK MATCHES ",")
    message(FATAL_ERROR "[index_bench_add_b_tree] LOCK must not contain commas.")
  endif()

  index_bench_add_competitor(
    NAME    ${B_TREE_NAME}
    LABEL   "${B_TREE_LABEL}"
    HEADER  "b_tree/wrapper.hpp"
    CLASS   "::dbgroup::index_bench::BTreeWithLock<${B_TREE_LOCK}>::Type"
    LIBRARY dbgroup::b_tree
    PAGE_SIZE
    NO_TEST  # tested with index-fixtures in its repository
  )
endfunction()

index_bench_add_b_tree(
  NAME  b_tree
  LABEL "dbgroup::b_tree"
  LOCK  "::dbgroup::lock::OMCSLock"
)
