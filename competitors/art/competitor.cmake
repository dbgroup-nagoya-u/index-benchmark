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
  GIT_TAG "73af7385ab23bd85b884abb3d791d8fd067fe874" # v0.2.0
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
