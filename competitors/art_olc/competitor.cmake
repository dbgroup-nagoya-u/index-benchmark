set(ORGANIZATION "microbench")
set(COMPETITOR "art_olc")
string(TOUPPER ${COMPETITOR} COMPETITOR_FLAG)

index_bench_competitor_option(${COMPETITOR} OFF)

#------------------------------------------------------------------------------#
# Configuration
#------------------------------------------------------------------------------#

FetchContent_GetProperties(${ORGANIZATION})
if(NOT ${ORGANIZATION}_POPULATED)
  FetchContent_Declare(
    ${ORGANIZATION}
    GIT_REPOSITORY "https://github.com/wangziqi2016/index-microbench.git"
    GIT_TAG "74cafa57d74798f209d8fcbce8c4f317ce066eae" # latest at May 25, 2026
  )
  FetchContent_Populate(${ORGANIZATION})
endif()
set(SOURCE_DIR "${${ORGANIZATION}_SOURCE_DIR}/ARTOLC")

# patch the fetched sources only once
set(PATCHED_FLAG "${SOURCE_DIR}/.index_bench_patched")
if(NOT EXISTS "${PATCHED_FLAG}")
  # discard local modifications (e.g., by previous versions of this file) and
  # fix the reclamation of records (see `art_olc.patch`)
  # NOTE: commands in one `execute_process` run concurrently as a pipeline
  execute_process(
    COMMAND git checkout -- ARTOLC
    WORKING_DIRECTORY "${${ORGANIZATION}_SOURCE_DIR}"
    RESULT_VARIABLE CHECKOUT_RESULT
  )
  execute_process(
    COMMAND git apply "${CMAKE_CURRENT_LIST_DIR}/art_olc.patch"
    WORKING_DIRECTORY "${${ORGANIZATION}_SOURCE_DIR}"
    RESULT_VARIABLE PATCH_RESULT
  )
  if(NOT CHECKOUT_RESULT EQUAL 0 OR NOT PATCH_RESULT EQUAL 0)
    message(FATAL_ERROR "[${COMPETITOR}] Failed to apply `art_olc.patch`.")
  endif()
  file(TOUCH "${PATCHED_FLAG}")
  message(STATUS "[${COMPETITOR}] The fetched sources have been patched.")
endif()

#------------------------------------------------------------------------------#
# Build targets
#------------------------------------------------------------------------------#

if(NOT TARGET ${ORGANIZATION}::${COMPETITOR})
  find_package(TBB REQUIRED)

  add_library(${COMPETITOR} STATIC
    "${SOURCE_DIR}/Epoche.cpp"
    "${SOURCE_DIR}/Tree.cpp"
  )
  add_library(${ORGANIZATION}::${COMPETITOR} ALIAS ${COMPETITOR})
  target_compile_features(${COMPETITOR} PRIVATE
    "cxx_std_14"
  )
  target_compile_options(${COMPETITOR} PRIVATE
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Release">:-march=native>
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Debug">:-g3>
  )
  target_include_directories(${COMPETITOR} PUBLIC
    "${SOURCE_DIR}"
  )
  target_link_libraries(${COMPETITOR} PUBLIC
    TBB::tbb
  )
endif()

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#

index_bench_add_competitor(
  NAME    ${COMPETITOR}
  LABEL   "microbench::art_olc"
  HEADER  "${COMPETITOR}/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::ARTOLCWrapper"
  LIBRARY ${ORGANIZATION}::${COMPETITOR}
  TEST_KEYS UInt8  # variable-length keys are not supported
)
