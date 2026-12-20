index_bench_competitor_option(masstree ON)

#------------------------------------------------------------------------------#
# Configuration
#------------------------------------------------------------------------------#

set(
  MASSTREE_MAX_VARLEN_KEY_SIZE
  ${INDEX_BENCH_MAX_VARLEN_DATA_SIZE}
  CACHE STRING "" FORCE
)

# a private repository, which requires SSH access to GitHub
FetchContent_Declare(
  masstree
  GIT_REPOSITORY "git@github.com:dbgroup-nagoya-u/masstree.git"
  GIT_TAG "develop" # follow the branch until its first release
)
FetchContent_MakeAvailable(masstree)

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#

index_bench_add_competitor(
  NAME    masstree
  LABEL   "dbgroup::masstree"
  HEADER  "masstree/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::MasstreeWrapper"
  LIBRARY dbgroup::masstree
  NO_TEST  # tested with index-fixtures in its repository
)
