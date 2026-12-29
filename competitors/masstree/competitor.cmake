index_bench_competitor_option(masstree ON)

#------------------------------------------------------------------------------#
# Configuration
#------------------------------------------------------------------------------#

set(
  MASSTREE_MAX_VARLEN_KEY_SIZE
  ${INDEX_BENCH_MAX_VARLEN_DATA_SIZE}
  CACHE STRING "" FORCE
)

# search interior nodes with AVX-512 instructions if the build machine has them
set(MASSTREE_USE_SIMD_IF_POSSIBLE ON CACHE BOOL "" FORCE)

# a private repository, which requires SSH access to GitHub
FetchContent_Declare(
  masstree
  GIT_REPOSITORY "git@github.com:dbgroup-nagoya-u/masstree.git"
  GIT_TAG "fd37855cef34c392e9690065dca0c3833b3c2975" # develop
)
FetchContent_MakeAvailable(masstree)

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#
# Lock classes must satisfy `::dbgroup::lock::OptimisticallyLockable`. Note that
# OptiQL cannot be used because Masstree uses S locks for updates.

index_bench_add_competitor(
  NAME    masstree_omcs
  LABEL   "dbgroup::masstree<OMCSLock>"
  HEADER  "masstree/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::MasstreeWithLock<::dbgroup::lock::OMCSLock>::Type"
  LIBRARY dbgroup::masstree
  NO_TEST  # tested with index-fixtures in its repository
)

index_bench_add_competitor(
  NAME    masstree_opt
  LABEL   "dbgroup::masstree<OptimisticLock>"
  HEADER  "masstree/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::MasstreeWithLock<::dbgroup::lock::OptimisticLock>::Type"
  LIBRARY dbgroup::masstree
  NO_TEST  # tested with index-fixtures in its repository
)
