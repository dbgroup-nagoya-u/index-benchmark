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
  GIT_TAG "fe330a54d9fea1e51c8c36260db0334d8c7532cd" # Dec 6, 2026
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
  target_include_directories(${COMPETITOR} SYSTEM INTERFACE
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
