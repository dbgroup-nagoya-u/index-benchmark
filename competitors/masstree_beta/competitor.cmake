set(ORGANIZATION "kohler")
set(COMPETITOR "masstree_beta")
string(TOUPPER ${COMPETITOR} COMPETITOR_FLAG)

index_bench_competitor_option(${COMPETITOR} OFF)

#------------------------------------------------------------------------------#
# Configuration
#------------------------------------------------------------------------------#

FetchContent_Declare(
  ${COMPETITOR}
  GIT_REPOSITORY "https://github.com/kohler/masstree-beta"
  GIT_TAG "11198427a1170654ca646dd20d96c8f349bca2bd" # latest at May 25, 2026
)
FetchContent_Populate(${COMPETITOR})
set(SOURCE_DIR "${${COMPETITOR}_SOURCE_DIR}")

if(NOT EXISTS "${SOURCE_DIR}/config.h")
  index_bench_execute_quietly(${COMPETITOR}
    COMMAND ./bootstrap.sh
    WORKING_DIRECTORY ${SOURCE_DIR}
  )
  index_bench_execute_quietly(${COMPETITOR}
    COMMAND ./configure --disable-assertions
    WORKING_DIRECTORY ${SOURCE_DIR}
  )

  # use `constexpr` for `CACHE_LINE_SIZE`
  file(READ "${SOURCE_DIR}/config.h" CONTENT)
  string(REGEX REPLACE
    "#define CACHE_LINE_SIZE ([0-9]+)"
    "constexpr unsigned long CACHE_LINE_SIZE = \\1;"
    CONTENT "${CONTENT}"
  )
  file(WRITE "${SOURCE_DIR}/config.h" "${CONTENT}")

  # include config.h in compiler.hh
  file(READ "${SOURCE_DIR}/compiler.hh" CONTENT)
  string(REPLACE
    "#define MASSTREE_COMPILER_HH 1\n"
    "#define MASSTREE_COMPILER_HH 1\n#include \"config.h\"\n"
    CONTENT "${CONTENT}"
  )
  file(WRITE "${SOURCE_DIR}/compiler.hh" "${CONTENT}")
endif()

#------------------------------------------------------------------------------#
# Build targets
#------------------------------------------------------------------------------#

if(NOT TARGET ${ORGANIZATION}::${COMPETITOR})
  add_library(${COMPETITOR} STATIC # cSpell:disable
    "${SOURCE_DIR}/checkpoint.cc"
    "${SOURCE_DIR}/clp.c"
    "${SOURCE_DIR}/compiler.cc"
    "${SOURCE_DIR}/file.cc"
    "${SOURCE_DIR}/json.cc"
    "${SOURCE_DIR}/kvio.cc"
    "${SOURCE_DIR}/kvrandom.cc"
    "${SOURCE_DIR}/kvthread.cc"
    "${SOURCE_DIR}/log.cc"
    "${SOURCE_DIR}/memdebug.cc"
    "${SOURCE_DIR}/misc.cc"
    "${SOURCE_DIR}/msgpack.cc"
    "${SOURCE_DIR}/str.cc"
    "${SOURCE_DIR}/straccum.cc"
    "${SOURCE_DIR}/string.cc"
    "${SOURCE_DIR}/string_slice.cc"
    "${SOURCE_DIR}/query_masstree.cc"
    "${SOURCE_DIR}/value_array.cc"
    "${SOURCE_DIR}/value_string.cc"
    "${SOURCE_DIR}/value_versioned_array.cc"
  ) # cSpell:enable
  add_library(${ORGANIZATION}::${COMPETITOR} ALIAS ${COMPETITOR})
  target_compile_options(${COMPETITOR} PRIVATE
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Release">:-march=native>
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Debug">:-g3>
    -w # disable warnings
  )
  target_include_directories(${COMPETITOR} SYSTEM PUBLIC
    "${SOURCE_DIR}"
  )
endif()

#------------------------------------------------------------------------------#
# Register this competitor
#------------------------------------------------------------------------------#

index_bench_add_competitor(
  NAME    ${COMPETITOR}
  LABEL   "kohler::masstree_beta"
  HEADER  "${COMPETITOR}/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::MasstreeBetaWrapper"
  LIBRARY ${ORGANIZATION}::${COMPETITOR}
)
