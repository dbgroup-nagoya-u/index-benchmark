set(ORGANIZATION "tsurugi")
set(COMPETITOR "yakushima")
string(TOUPPER ${COMPETITOR} COMPETITOR_FLAG)

index_bench_competitor_option(${COMPETITOR} OFF)

#------------------------------------------------------------------------------#
# Configuration
#------------------------------------------------------------------------------#

FetchContent_Declare(
  ${COMPETITOR}
  GIT_REPOSITORY "https://github.com/project-tsurugi/yakushima"
  GIT_TAG "c584ca806f9d440ff895887916438c00064dc6e5" # latest at Mar 25, 2026
)
FetchContent_Populate(${COMPETITOR})

#------------------------------------------------------------------------------#
# Build targets
#------------------------------------------------------------------------------#

if(NOT TARGET ${ORGANIZATION}::${COMPETITOR})
  find_package(TBB REQUIRED)
  find_package(PkgConfig REQUIRED QUIET)
  pkg_check_modules(glog REQUIRED QUIET libglog)

  add_library(${COMPETITOR} INTERFACE)
  add_library(${ORGANIZATION}::${COMPETITOR} ALIAS ${COMPETITOR})
  target_compile_features(${COMPETITOR} INTERFACE
    "cxx_std_20"
  )
  target_compile_options(${COMPETITOR} INTERFACE
    -fsized-deallocation
  )
  target_include_directories(${COMPETITOR} INTERFACE
    "${yakushima_SOURCE_DIR}/include"
    ${glog_INCLUDE_DIRS}
  )
  target_link_libraries(${COMPETITOR} INTERFACE
    TBB::tbb
    ${glog_LIBRARIES}
  )
endif()

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#

index_bench_add_competitor(
  NAME    ${COMPETITOR}
  LABEL   "tsurugi::yakushima"
  HEADER  "${COMPETITOR}/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::YakushimaWrapper"
  LIBRARY ${ORGANIZATION}::${COMPETITOR}
)
