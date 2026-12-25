set(ORGANIZATION "cds_ruc")
set(COMPETITOR "alex_olc")
string(TOUPPER ${COMPETITOR} COMPETITOR_FLAG)

index_bench_competitor_option(${COMPETITOR} OFF)

# NOTE: the original ALEX-OLC does not work without bulkloading enough records
# (e.g., it spins forever when inserting records into an empty index), and its
# structural modifications break the index under concurrent inserts, which
# `alex_olc.patch` fixes.
#
# NOTE: as in the original ALEX, lookups update statistic counters of data nodes
# for the cost model (`num_lookups_` for each lookup and
# `num_exp_search_iterations_` for each iteration of exponential search), which
# cause contention among threads and limit the scalability of read-heavy
# workloads, especially with clustered hot keys. A variant whose lookups update
# neither of them (`alex_olc_no_stats`) is thus also registered to compare them,
# although its cost model regards data nodes as write-only ones.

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

# patch the fetched sources only once for each version of `alex_olc.patch`, whose
# hash is written in a flag file
set(PATCH_FILE "${CMAKE_CURRENT_LIST_DIR}/alex_olc.patch")
file(SHA256 "${PATCH_FILE}" PATCH_HASH)
set(PATCHED_FLAG "${SOURCE_DIR}/.index_bench_patched")
set(PATCHED_HASH "")
if(EXISTS "${PATCHED_FLAG}")
  file(READ "${PATCHED_FLAG}" PATCHED_HASH)
  if(NOT "${PATCHED_HASH}" STREQUAL "${PATCH_HASH}")
    # restore the sources patched by another version
    execute_process(
      COMMAND git checkout -- src
      WORKING_DIRECTORY "${${COMPETITOR}_SOURCE_DIR}"
      RESULT_VARIABLE RESTORE_RESULT
    )
    if(NOT RESTORE_RESULT EQUAL 0)
      message(FATAL_ERROR "[${COMPETITOR}] Failed to restore the fetched sources.")
    endif()
    file(REMOVE "${PATCHED_FLAG}")
  endif()
endif()
if(NOT "${PATCHED_HASH}" STREQUAL "${PATCH_HASH}")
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

  # fix structural modifications (see `alex_olc.patch`)
  execute_process(
    COMMAND git apply "${PATCH_FILE}"
    WORKING_DIRECTORY "${${COMPETITOR}_SOURCE_DIR}"
    RESULT_VARIABLE PATCH_RESULT
  )
  if(NOT PATCH_RESULT EQUAL 0)
    message(FATAL_ERROR "[${COMPETITOR}] Failed to apply `alex_olc.patch`.")
  endif()
  file(WRITE "${PATCHED_FLAG}" "${PATCH_HASH}")
  message(STATUS "[${COMPETITOR}] The fetched sources have been patched.")
endif()

# define functions and variables in the headers as inline ones to include them in
# multiple sources, which does not change already patched sources
foreach(HEADER "alex_base.h" "alex_fanout_tree.h" "util.h")
  file(READ "${SOURCE_DIR}/${HEADER}" CONTENT)
  string(REGEX REPLACE
    "\n((void|bool|int) (align_z?alloc|cpu_supports_bmi|msleep|collect_used_nodes)\\(|double k[A-Za-z]+Weight =)"
    "\ninline \\1"
    PATCHED_CONTENT "${CONTENT}"
  )
  if(NOT "${PATCHED_CONTENT}" STREQUAL "${CONTENT}")
    file(WRITE "${SOURCE_DIR}/${HEADER}" "${PATCHED_CONTENT}")
  endif()
endforeach()

#------------------------------------------------------------------------------#
# Generate a variant without lookup statistics
#------------------------------------------------------------------------------#
# The patched headers are copied with the namespace `alexol` renamed into
# `alexol_no_stats` to coexist with the original ones in a binary. Iterations of
# exponential search are counted only for finding positions to insert keys, where
# data nodes are locked, so that the cost model, which divides them by the number
# of inserts and (uncounted) lookups, still estimates the costs of inserts.

# Replace a string in `CONTENT`, or raise an error if the string is not found.
function(alex_olc_replace OLD NEW)
  string(REPLACE "${OLD}" "${NEW}" REPLACED "${CONTENT}")
  if("${REPLACED}" STREQUAL "${CONTENT}")
    message(FATAL_ERROR "[alex_olc] `${OLD}` is not found in the fetched sources.")
  endif()
  set(CONTENT "${REPLACED}" PARENT_SCOPE)
endfunction()

set(NO_STATS_INCLUDE_DIR "${INDEX_BENCH_GENERATED_DIR}/alex_olc_no_stats/include")
set(TMP_FILE "${CMAKE_CURRENT_BINARY_DIR}/alex_olc_no_stats.tmp")
foreach(HEADER "alex.h" "alex_base.h" "alex_fanout_tree.h" "alex_nodes.h" "concurrency.h" "util.h")
  file(READ "${SOURCE_DIR}/${HEADER}" CONTENT)
  string(REPLACE "namespace alexol" "namespace alexol_no_stats" CONTENT "${CONTENT}")
  if("${HEADER}" STREQUAL "alex_nodes.h")
    alex_olc_replace("num_lookups_++;" "")
    alex_olc_replace(
      "num_exp_search_iterations_++;"
      "if constexpr (kCountIterations) num_exp_search_iterations_++;"
    )
    alex_olc_replace(
      "template <class K>\n  inline int exponential_search_"
      "template <bool kCountIterations = false, class K>\n  inline int exponential_search_"
    )
    alex_olc_replace(  # in `find_insert_position`
      "int pos = exponential_search_upper_bound(predicted_pos, key);\n    if (predicted_pos <= pos"
      "int pos = exponential_search_upper_bound<true>(predicted_pos, key);\n    if (predicted_pos <= pos"
    )
  endif()
  # `configure_file` does not touch the output if its content is not changed
  file(WRITE "${TMP_FILE}" "${CONTENT}")
  configure_file("${TMP_FILE}" "${NO_STATS_INCLUDE_DIR}/alex_olc_no_stats/${HEADER}" COPYONLY)
endforeach()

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
    "${NO_STATS_INCLUDE_DIR}"
  )
  target_link_libraries(${COMPETITOR} INTERFACE
    TBB::tbb
  )
endif()

#------------------------------------------------------------------------------#
# Register this competitor and its variant
#------------------------------------------------------------------------------#

index_bench_add_competitor(
  NAME    ${COMPETITOR}
  LABEL   "cds_ruc::alex_olc"
  HEADER  "${COMPETITOR}/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::ALEXOLC"
  LIBRARY ${ORGANIZATION}::${COMPETITOR}
  TEST_KEYS UInt8  # variable-length keys are not supported
)

index_bench_add_competitor(
  NAME    alex_olc_no_stats
  LABEL   "cds_ruc::alex_olc<NoStats>"
  HEADER  "${COMPETITOR}/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::ALEXOLCNoStats"
  LIBRARY ${ORGANIZATION}::${COMPETITOR}
  TEST_KEYS UInt8  # variable-length keys are not supported
)
