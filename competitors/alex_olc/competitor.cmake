set(ORGANIZATION "cds_ruc")
set(COMPETITOR "alex_olc")
string(TOUPPER ${COMPETITOR} COMPETITOR_FLAG)

index_bench_competitor_option(${COMPETITOR} OFF)

option(
  INDEX_BENCH_ALEX_OLC_LOOKUP_STATS
  "Count lookups per data node of ALEX-OLC for its cost model"
  ON
)

# NOTE: the original ALEX-OLC does not work without bulkloading enough records
# (e.g., it spins forever when inserting records into an empty index), and its
# structural modifications break the index under concurrent inserts, which
# `alex_olc.patch` fixes.
#
# NOTE: as in the original ALEX, each lookup updates a statistic counter of its
# data node for the cost model, which causes contention among threads and limits
# the scalability of read-heavy workloads with clustered hot keys. Turn off
# `INDEX_BENCH_ALEX_OLC_LOOKUP_STATS` to disable the counter, although the cost
# model then regards data nodes as write-only ones.

#------------------------------------------------------------------------------#
# Configuration
#------------------------------------------------------------------------------#

FetchContent_Declare(
  ${COMPETITOR}
  GIT_REPOSITORY "https://github.com/cds-ruc/IndexRepo.git"
  GIT_TAG "bdc480bbc1cc1f41e4e97fe6dc12db9a7e13e737" # the `alexolc` branch used by RoBin
)
FetchContent_Populate(${COMPETITOR})
set(SOURCE_DIR "${${COMPETITOR}_SOURCE_DIR}/src")

# patch the fetched sources only once
set(PATCHED_FLAG "${SOURCE_DIR}/.index_bench_patched")
if(NOT EXISTS "${PATCHED_FLAG}")
  # oneTBB has removed this header, which is not used
  file(READ "${SOURCE_DIR}/concurrency.h" CONTENT)
  string(REPLACE "#include \"tbb/reader_writer_lock.h\"\n" "" CONTENT "${CONTENT}")
  file(WRITE "${SOURCE_DIR}/concurrency.h" "${CONTENT}")

  # C++20 has removed `std::allocator<T>::rebind` and `std::allocator<T>::destroy`
  foreach(FILE "alex.h" "alex_nodes.h")
    file(READ "${SOURCE_DIR}/${FILE}" CONTENT)
    string(REGEX REPLACE
      "typename Alloc::template rebind<([^;]*)>::other"
      "typename std::allocator_traits<Alloc>::template rebind_alloc<\\1>"
      CONTENT "${CONTENT}"
    )
    string(REGEX REPLACE "[a-z_]+_allocator\\(\\)\\.destroy\\(" "std::destroy_at(" CONTENT "${CONTENT}")
    file(WRITE "${SOURCE_DIR}/${FILE}" "${CONTENT}")
  endforeach()

  index_bench_suppress_output(
    "${SOURCE_DIR}/alex.h"
    "${SOURCE_DIR}/alex_base.h"
    "${SOURCE_DIR}/alex_nodes.h"
    "${SOURCE_DIR}/util.h"
  )
  file(TOUCH "${PATCHED_FLAG}")
  message(STATUS "[${COMPETITOR}] The fetched sources have been patched.")
endif()

# make the lookup counter of data nodes switchable by a macro (this is checked
# separately from the above patches to handle previously patched sources)
file(READ "${SOURCE_DIR}/alex_nodes.h" CONTENT)
if(NOT CONTENT MATCHES "INDEX_BENCH_ALEX_OLC_NO_LOOKUP_STATS")
  string(REGEX REPLACE
    "\n([ ]*)num_lookups_\\+\\+;"
    "\n#ifndef INDEX_BENCH_ALEX_OLC_NO_LOOKUP_STATS\n\\1num_lookups_++;\n#endif"
    CONTENT "${CONTENT}"
  )
  file(WRITE "${SOURCE_DIR}/alex_nodes.h" "${CONTENT}")
endif()

# fix structural modifications (see `alex_olc.patch`), which is also checked
# separately to handle previously patched sources
file(READ "${SOURCE_DIR}/alex.h" CONTENT)
if(NOT CONTENT MATCHES "Scale the tolerance also by the intercept")
  execute_process(
    COMMAND git apply "${CMAKE_CURRENT_LIST_DIR}/alex_olc.patch"
    WORKING_DIRECTORY "${${COMPETITOR}_SOURCE_DIR}"
    RESULT_VARIABLE PATCH_RESULT
  )
  if(NOT PATCH_RESULT EQUAL 0)
    message(FATAL_ERROR "[${COMPETITOR}] Failed to apply `alex_olc.patch`.")
  endif()
endif()

#------------------------------------------------------------------------------#
# Build targets
#------------------------------------------------------------------------------#

if(NOT TARGET ${ORGANIZATION}::${COMPETITOR})
  find_package(TBB REQUIRED)

  add_library(${COMPETITOR} INTERFACE)
  add_library(${ORGANIZATION}::${COMPETITOR} ALIAS ${COMPETITOR})
  # treat the fetched headers as system ones to suppress their warnings
  target_include_directories(${COMPETITOR} SYSTEM INTERFACE
    "${SOURCE_DIR}"
  )
  target_link_libraries(${COMPETITOR} INTERFACE
    TBB::tbb
  )
  if(NOT ${INDEX_BENCH_ALEX_OLC_LOOKUP_STATS})
    target_compile_definitions(${COMPETITOR} INTERFACE
      INDEX_BENCH_ALEX_OLC_NO_LOOKUP_STATS
    )
  endif()
endif()

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#

index_bench_add_competitor(
  NAME    ${COMPETITOR}
  LABEL   "cds_ruc::alex_olc"
  HEADER  "${COMPETITOR}/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::ALEXOLCWrapper"
  LIBRARY ${ORGANIZATION}::${COMPETITOR}
  TEST_KEYS UInt8  # variable-length keys are not supported
)
