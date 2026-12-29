set(ORGANIZATION "tsurugi")
set(COMPETITOR "yakushima")
string(TOUPPER ${COMPETITOR} COMPETITOR_FLAG)

index_bench_competitor_option(${COMPETITOR} ON)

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
# Prepare patched versions
#------------------------------------------------------------------------------#
# Patched versions (e.g., for evaluation) are prepared as follows:
#
#   index_bench_patch_yakushima(
#     VARIANT <a suffix of the namespace (e.g., slice)>
#     PATCHES <patch files in this directory, which are applied in this order>
#     [SIMD]
#   )
#
# `SIMD` enables AVX-512 instructions, which some of the patches require.
#
# Headers are copied with the namespace `::yakushima` renamed into
# `::yakushima_<VARIANT>` to coexist with the original version, and they are
# linked as `tsurugi::yakushima_<VARIANT>` with a header
# `yakushima_<VARIANT>/wrapper.hpp`, which has the wrapper class
# `::dbgroup::index_bench::yakushima_<VARIANT>_wrapper::YakushimaWrapper`.

function(index_bench_patch_yakushima)
  cmake_parse_arguments(PARSE_ARGV 0 YK "SIMD" "VARIANT" "PATCHES")
  foreach(KEY VARIANT PATCHES)
    if(NOT YK_${KEY})
      message(FATAL_ERROR "[index_bench_patch_yakushima] ${KEY} is required.")
    endif()
  endforeach()
  set(YK_NAME "yakushima_${YK_VARIANT}")
  string(TOUPPER "${YK_NAME}" YK_GUARD)
  set(YK_WRAPPER "${PROJECT_SOURCE_DIR}/competitors/yakushima/wrapper.hpp")

  # patch a copy of the headers to keep the fetched sources
  find_package(Git REQUIRED QUIET)
  set(YK_TMP_DIR "${CMAKE_CURRENT_BINARY_DIR}/${YK_NAME}.tmp")
  file(REMOVE_RECURSE "${YK_TMP_DIR}")
  file(COPY "${yakushima_SOURCE_DIR}/include" DESTINATION "${YK_TMP_DIR}")
  foreach(PATCH IN LISTS YK_PATCHES)
    set(PATCH "${PROJECT_SOURCE_DIR}/competitors/yakushima/${PATCH}")
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${PATCH}")
    # NOTE: git silently skips patches in ignored directories (e.g., `build`) if
    # it finds the repository of this project.
    index_bench_execute_quietly(${YK_NAME}
      COMMAND "${CMAKE_COMMAND}" -E env "GIT_CEILING_DIRECTORIES=${CMAKE_CURRENT_BINARY_DIR}"
              "${GIT_EXECUTABLE}" apply "${PATCH}"
      WORKING_DIRECTORY "${YK_TMP_DIR}"
    )
  endforeach()

  # copy headers with the renamed namespace
  set(YK_INCLUDE_DIR "${INDEX_BENCH_GENERATED_DIR}/${YK_NAME}/include")
  set(TMP_FILE "${YK_TMP_DIR}/header.tmp")
  file(GLOB YK_HEADERS RELATIVE "${YK_TMP_DIR}/include" "${YK_TMP_DIR}/include/*.h")
  foreach(HEADER IN LISTS YK_HEADERS)
    file(READ "${YK_TMP_DIR}/include/${HEADER}" CONTENT)
    string(REPLACE "namespace yakushima" "namespace ${YK_NAME}" CONTENT "${CONTENT}")
    file(WRITE "${TMP_FILE}" "${CONTENT}")
    # `configure_file` does not touch the output if its content is not changed
    configure_file("${TMP_FILE}" "${YK_INCLUDE_DIR}/${YK_NAME}/${HEADER}" COPYONLY)
  endforeach()

  # generate a wrapper from that of the original version
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${YK_WRAPPER}")
  file(READ "${YK_WRAPPER}" CONTENT)
  foreach(HEADER IN LISTS YK_HEADERS)
    string(REPLACE "#include <${HEADER}>" "#include <${YK_NAME}/${HEADER}>" CONTENT "${CONTENT}")
  endforeach()
  string(REPLACE "yakushima::" "${YK_NAME}::" CONTENT "${CONTENT}")
  string(REPLACE "COMPETITORS_YAKUSHIMA_" "COMPETITORS_${YK_GUARD}_" CONTENT "${CONTENT}")
  string(REPLACE
    "namespace dbgroup::index_bench\n" "namespace dbgroup::index_bench::${YK_NAME}_wrapper\n"
    CONTENT "${CONTENT}"
  )
  file(WRITE "${TMP_FILE}" "${CONTENT}")
  configure_file("${TMP_FILE}" "${YK_INCLUDE_DIR}/${YK_NAME}/wrapper.hpp" COPYONLY)

  add_library(${YK_NAME} INTERFACE)
  add_library(tsurugi::${YK_NAME} ALIAS ${YK_NAME})
  # regard generated headers as external ones to suppress warnings
  target_include_directories(${YK_NAME} SYSTEM INTERFACE
    "${YK_INCLUDE_DIR}"
  )
  # reuse the compile options and dependencies of the original version
  target_link_libraries(${YK_NAME} INTERFACE
    tsurugi::yakushima
  )
  if(YK_SIMD)
    # NOTE: this option is also applied to the other competitors, but release
    # builds already have it as a part of `-march=native`.
    target_compile_options(${YK_NAME} INTERFACE
      -mavx512f
    )
  endif()
endfunction()

# split border nodes between different key slices, and search interior nodes only
# by key slices without the lengths of keys
index_bench_patch_yakushima(
  VARIANT slice
  PATCHES "split_by_key_slice.patch"
)

# also prefetch nodes before searching them
index_bench_patch_yakushima(
  VARIANT slice_prefetch
  PATCHES "split_by_key_slice.patch" "prefetch_nodes.patch"
)

# also search interior nodes with AVX-512 instructions
if(INDEX_BENCH_HAS_AVX512F)
  index_bench_patch_yakushima(
    VARIANT slice_simd
    PATCHES "split_by_key_slice.patch" "search_with_avx512.patch"
    SIMD
  )
  index_bench_patch_yakushima(
    VARIANT slice_prefetch_simd
    PATCHES "split_by_key_slice.patch" "prefetch_nodes.patch" "search_with_avx512.patch"
    SIMD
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

index_bench_add_competitor(
  NAME    yakushima_slice
  LABEL   "tsurugi::yakushima<KeySlice>"
  HEADER  "yakushima_slice/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::yakushima_slice_wrapper::YakushimaWrapper"
  LIBRARY tsurugi::yakushima_slice
)

index_bench_add_competitor(
  NAME    yakushima_slice_prefetch
  LABEL   "tsurugi::yakushima<KeySlice+prefetch>"
  HEADER  "yakushima_slice_prefetch/wrapper.hpp"
  CLASS   "::dbgroup::index_bench::yakushima_slice_prefetch_wrapper::YakushimaWrapper"
  LIBRARY tsurugi::yakushima_slice_prefetch
)

if(INDEX_BENCH_HAS_AVX512F)
  index_bench_add_competitor(
    NAME    yakushima_slice_simd
    LABEL   "tsurugi::yakushima<KeySlice+SIMD>"
    HEADER  "yakushima_slice_simd/wrapper.hpp"
    CLASS   "::dbgroup::index_bench::yakushima_slice_simd_wrapper::YakushimaWrapper"
    LIBRARY tsurugi::yakushima_slice_simd
  )

  index_bench_add_competitor(
    NAME    yakushima_slice_prefetch_simd
    LABEL   "tsurugi::yakushima<KeySlice+prefetch+SIMD>"
    HEADER  "yakushima_slice_prefetch_simd/wrapper.hpp"
    CLASS   "::dbgroup::index_bench::yakushima_slice_prefetch_simd_wrapper::YakushimaWrapper"
    LIBRARY tsurugi::yakushima_slice_prefetch_simd
  )
else()
  message(STATUS "[yakushima] Ignore the SIMD versions because AVX-512 is not available.")
endif()
