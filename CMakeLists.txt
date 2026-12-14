cmake_minimum_required(VERSION "3.11")

# decline in-source build
if("${CMAKE_SOURCE_DIR}" STREQUAL "${CMAKE_BINARY_DIR}")
  message(FATAL_ERROR "In-source builds are not allowed.")
endif()

# project information
project(
  index_bench
  VERSION "0.1.0"
  DESCRIPTION "A benchmark for thread-safe index implementations."
  LANGUAGES "CXX" "C"
)

# enable features
include(FetchContent)

#------------------------------------------------------------------------------#
# Build options for benchmark
#------------------------------------------------------------------------------#

set(
  INDEX_BENCH_PAGE_SIZE
  "1024" CACHE STRING
  "A default page size (overridden by the --page_size CLI option)"
)

set(
  INDEX_BENCH_MAX_VARLEN_DATA_SIZE
  "32" CACHE STRING
  "The expected maximum size of a variable-length data."
)

option(
  INDEX_BENCH_USE_BLOSC2
  "Read and write SOSD datasets compressed by Blosc2 (.b2frame or .b2f)."
  ON
)

option(
  INDEX_BENCH_OVERRIDE_MIMALLOC
  "Override entire memory allocation with mimalloc."
  OFF
)

# detect CPU features of the build machine
include("${CMAKE_CURRENT_SOURCE_DIR}/cmake/cpu.cmake")

#------------------------------------------------------------------------------#
# Configurations
#------------------------------------------------------------------------------#

# use our utility
FetchContent_Declare(
  cpp-utility
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/cpp-utility"
  GIT_TAG "daf40ee820032ab2ee459e6f73a09767e737712e" # v0.24.0
)
FetchContent_MakeAvailable(cpp-utility)

# use our benchmark utility with its command line options defined by Abseil Flags
set(CPP_BENCH_BUILD_ABSL_FLAGS ON)
FetchContent_Declare(
  cpp-benchmark
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/cpp-benchmark"
  GIT_TAG "6dca7fd2d270cc85a3e6a8a8244c35805ff65f15" # v2.6.0
)
FetchContent_MakeAvailable(cpp-benchmark)

# use YAML parser
set(YAML_CPP_BUILD_TOOLS OFF CACHE INTERNAL "Disable parse tools")
FetchContent_Declare(
  yaml-cpp
  GIT_REPOSITORY "https://github.com/jbeder/yaml-cpp"
  GIT_TAG        "56e3bb550c91fd7005566f19c079cb7a503223cf" # v0.9.0
)
FetchContent_MakeAvailable(yaml-cpp)

# use Zstandard to compress string datasets
find_package(zstd CONFIG REQUIRED)
if(NOT TARGET zstd::libzstd)
  # older packages (e.g., v1.5.5 of Ubuntu 24.04) lack the unified target
  add_library(zstd::libzstd ALIAS zstd::libzstd_shared)
endif()

# use Blosc2 to compress integer datasets
if(${INDEX_BENCH_USE_BLOSC2})
  set(PREFER_EXTERNAL_ZSTD ON CACHE BOOL "Use the same Zstandard in Blosc2." FORCE)
  set(BUILD_SHARED OFF CACHE BOOL "Disable shared libraries of Blosc2." FORCE)
  set(BUILD_TESTS OFF CACHE BOOL "Disable unit tests of Blosc2." FORCE)
  set(BUILD_FUZZERS OFF CACHE BOOL "Disable fuzzers of Blosc2." FORCE)
  set(BUILD_BENCHMARKS OFF CACHE BOOL "Disable benchmarks of Blosc2." FORCE)
  set(BUILD_EXAMPLES OFF CACHE BOOL "Disable examples of Blosc2." FORCE)
  FetchContent_Declare(
    blosc2
    GIT_REPOSITORY "https://github.com/Blosc/c-blosc2"
    GIT_TAG        "1386ef42f58b61c876edf714a2af84bd7b59dc5d" # v2.23.1
    EXCLUDE_FROM_ALL
  )
  FetchContent_MakeAvailable(blosc2)
endif()

# use mimalloc as efficient memory allocator
if(${INDEX_BENCH_OVERRIDE_MIMALLOC})
  find_package(mimalloc CONFIG REQUIRED)

  if(mimalloc_FOUND)
    message(STATUS "mimalloc found: ver. ${mimalloc_VERSION}")
  else()
    message(STATUS "mimalloc not found: fetching from GitHub")
    set(MI_BUILD_SHARED OFF CACHE BOOL "Disable mimalloc's unit tests." FORCE)
    set(MI_BUILD_OBJECT OFF CACHE BOOL "Disable mimalloc's unit tests." FORCE)
    set(MI_BUILD_TESTS OFF CACHE BOOL "Disable mimalloc's unit tests." FORCE)
    FetchContent_Declare(
      mimalloc
      GIT_REPOSITORY "https://github.com/microsoft/mimalloc"
      GIT_TAG "1ed67b5156a763441d2ec3c20221a7b3cd866129" # v3.7.0
    )
    FetchContent_MakeAvailable(mimalloc)
    message(STATUS "mimalloc fetched: ver. ${mimalloc_VERSION}")
  endif()
endif()

#------------------------------------------------------------------------------#
# Build benchmark library
#------------------------------------------------------------------------------#

# define as library
add_library(${PROJECT_NAME} STATIC
  "${CMAKE_CURRENT_SOURCE_DIR}/src/workload/key_distribution.cpp"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/workload/key_space.cpp"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/workload/operation_selector.cpp"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/workload/scan_size_selector.cpp"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/workload/sosd.cpp"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/workload/string_dataset.cpp"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/workload/yaml_include.cpp"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/workload/zipf_workload.cpp"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/workload/timestamp_workload.cpp"
  "${CMAKE_CURRENT_SOURCE_DIR}/src/workload/construct_destruct_workload.cpp"
)
add_library(dbgroup::${PROJECT_NAME} ALIAS ${PROJECT_NAME})
target_compile_features(${PROJECT_NAME} PUBLIC
  "cxx_std_20"
)
target_compile_options(${PROJECT_NAME} PRIVATE
  $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Release">:-march=native>
  $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","RelWithDebInfo">:-fno-omit-frame-pointer>
  $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Debug">:-g3>
  -Wall
  -Wextra
)
target_compile_definitions(${PROJECT_NAME} PUBLIC
  INDEX_BENCH_MAX_VARLEN_DATA_SIZE=${INDEX_BENCH_MAX_VARLEN_DATA_SIZE}
  INDEX_BENCH_PAGE_SIZE=${INDEX_BENCH_PAGE_SIZE}
  INDEX_BENCH_MAX_WORKER_NUM=${INDEX_BENCH_MAX_WORKER_NUM}
  $<$<BOOL:${INDEX_BENCH_USE_RDTSCP}>:INDEX_BENCH_USE_RDTSCP>
  $<$<BOOL:${INDEX_BENCH_USE_BLOSC2}>:INDEX_BENCH_USE_BLOSC2>
)
target_include_directories(${PROJECT_NAME} PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(${PROJECT_NAME} PUBLIC
  dbgroup::cpp_utility
  dbgroup::cpp_bench
  yaml-cpp::yaml-cpp
  zstd::libzstd
  $<$<BOOL:${INDEX_BENCH_OVERRIDE_MIMALLOC}>:mimalloc-static>
  $<$<BOOL:${INDEX_BENCH_USE_BLOSC2}>:blosc2_static>
)

#------------------------------------------------------------------------------#
# Configure competitors
#------------------------------------------------------------------------------#

include("${CMAKE_CURRENT_SOURCE_DIR}/cmake/competitor.cmake")

# competitors registered by `competitors/<name>/competitor.cmake`
file(GLOB INDEX_BENCH_COMPETITORS CONFIGURE_DEPENDS
  "${CMAKE_CURRENT_SOURCE_DIR}/competitors/*/competitor.cmake"
)
foreach(INDEX_BENCH_COMPETITOR ${INDEX_BENCH_COMPETITORS})
  include(${INDEX_BENCH_COMPETITOR})
endforeach()
index_bench_generate_competitor_list()

#------------------------------------------------------------------------------#
# Build each benchmark
#------------------------------------------------------------------------------#

# define function to add unit tests in the same format
function(ADD_BENCHMARK BENCHMARK_TARGET)
  add_executable(${BENCHMARK_TARGET}
    "${CMAKE_CURRENT_SOURCE_DIR}/src/${BENCHMARK_TARGET}.cpp"
  )
  target_compile_features(${BENCHMARK_TARGET} PRIVATE
    "cxx_std_20"
  )
  target_compile_options(${BENCHMARK_TARGET} PRIVATE
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Release">:-march=native>
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Debug">:-g3>
    -Wall
    -Wextra
  )
  target_link_libraries(${BENCHMARK_TARGET} PRIVATE
    dbgroup::${PROJECT_NAME}
  )
endfunction()

# add executables
ADD_BENCHMARK("run_bench")
target_link_libraries(run_bench PRIVATE
  dbgroup::cpp_bench_absl
)
index_bench_add_competitor_runners(run_bench)
ADD_BENCHMARK("get_str_dataset_stat")
ADD_BENCHMARK("format_str_dataset")
target_link_libraries(format_str_dataset PRIVATE
  absl::flags
  absl::flags_parse
  absl::flags_usage
)
ADD_BENCHMARK("save_dataset")
target_link_libraries(save_dataset PRIVATE
  absl::flags
  absl::flags_parse
  absl::flags_usage
)

#------------------------------------------------------------------------------#
# Build unit tests if required
#------------------------------------------------------------------------------#
option(INDEX_BENCH_BUILD_TESTS "Build unit tests" OFF)
if(${INDEX_BENCH_BUILD_TESTS})
  # enable CTest
  enable_testing()
  # include unit tests
  add_subdirectory("${CMAKE_CURRENT_SOURCE_DIR}/test")
endif()
