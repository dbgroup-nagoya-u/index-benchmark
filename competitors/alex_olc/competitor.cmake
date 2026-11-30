set(ORGANIZATION "cds_ruc")
set(COMPETITOR "alex_olc")
string(TOUPPER ${COMPETITOR} COMPETITOR_FLAG)

index_bench_competitor_option(${COMPETITOR} OFF)

# NOTE: ALEX-OLC does not work without bulkloading enough records (e.g., it
# spins forever when inserting records into an empty index), so use workloads
# that bulkload initial records and run only unit tests with bulkloading.
#
# NOTE: as in the original ALEX, each lookup updates a statistic counter of its
# data node for the cost model, which causes contention among threads and limits
# the scalability of read-heavy workloads with clustered hot keys.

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
  TEST_FILTER "*Bulkload*"  # other tests insert records into an empty index
)
