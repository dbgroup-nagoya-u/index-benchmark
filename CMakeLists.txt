cmake_minimum_required(VERSION "3.28")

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
  "256" CACHE STRING
  "The expected maximum size of a variable-length data."
)

option(
  INDEX_BENCH_USE_BLOSC2
  "Read and write SOSD datasets compressed by Blosc2 (.b2frame or .b2f)."
  ON
)

set(
  INDEX_BENCH_OVERRIDE_MIMALLOC
  "AUTO" CACHE STRING
  "Override entire memory allocation with mimalloc (AUTO: only in release builds)."
)
set_property(CACHE INDEX_BENCH_OVERRIDE_MIMALLOC PROPERTY STRINGS "AUTO" "ON" "OFF")

# resolve AUTO in every configuration to follow changes of build types
string(TOUPPER "${INDEX_BENCH_OVERRIDE_MIMALLOC}" INDEX_BENCH_OVERRIDE_MIMALLOC_UPPER)
if(INDEX_BENCH_OVERRIDE_MIMALLOC_UPPER STREQUAL "AUTO")
  if(CMAKE_BUILD_TYPE STREQUAL "Release")
    set(INDEX_BENCH_USE_MIMALLOC ON)
  else()
    set(INDEX_BENCH_USE_MIMALLOC OFF)
  endif()
elseif(INDEX_BENCH_OVERRIDE_MIMALLOC)
  set(INDEX_BENCH_USE_MIMALLOC ON)
else()
  set(INDEX_BENCH_USE_MIMALLOC OFF)
endif()

# detect CPU features of the build machine
include("${CMAKE_CURRENT_SOURCE_DIR}/cmake/cpu.cmake")

#------------------------------------------------------------------------------#
# Configurations
#------------------------------------------------------------------------------#

# utilities for external libraries
include("${CMAKE_CURRENT_SOURCE_DIR}/cmake/external.cmake")

# use our utility
FetchContent_Declare(
  cpp-utility
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/cpp-utility"
  GIT_TAG "2f1f1bef949d7e009913c15cce6908455ccc8e40" # omcs/simplify-shared-lock
)
FetchContent_MakeAvailable(cpp-utility)

# use our benchmark utility with its command line options defined by Abseil Flags
set(CPP_BENCH_BUILD_ABSL_FLAGS ON)
FetchContent_Declare(
  cpp-benchmark
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/cpp-benchmark"
  GIT_TAG "0eff599f35d03fdeaa6f29a76084f077ae65c6c2" # develop (after v2.12.0)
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
index_bench_suppress_warnings(yaml-cpp)

# use Zstandard and Blosc2 to compress datasets
include("${CMAKE_CURRENT_SOURCE_DIR}/cmake/compression.cmake")

# use mimalloc as efficient memory allocator
if(${INDEX_BENCH_USE_MIMALLOC})
  include("${CMAKE_CURRENT_SOURCE_DIR}/cmake/mimalloc.cmake")
endif()

#------------------------------------------------------------------------------#
# Build benchmark library
#------------------------------------------------------------------------------#

# define as library
add_library(${PROJECT_NAME} STATIC
  "${CMAKE_CURRENT_SOURCE_DIR}/src/memory.cpp"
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
  $<$<BOOL:${INDEX_BENCH_USE_RDTSCP}>:INDEX_BENCH_USE_RDTSCP>
  $<$<BOOL:${INDEX_BENCH_USE_BLOSC2}>:INDEX_BENCH_USE_BLOSC2>
)
target_compile_definitions(${PROJECT_NAME} PRIVATE
  $<$<BOOL:${INDEX_BENCH_USE_MIMALLOC}>:INDEX_BENCH_USE_MIMALLOC>
)
target_include_directories(${PROJECT_NAME} PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(${PROJECT_NAME} PUBLIC
  dbgroup::cpp_utility
  dbgroup::cpp_bench
  yaml-cpp::yaml-cpp
)
target_link_libraries(${PROJECT_NAME} PRIVATE
  zstd::libzstd
  $<$<BOOL:${INDEX_BENCH_USE_MIMALLOC}>:mimalloc-static>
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
