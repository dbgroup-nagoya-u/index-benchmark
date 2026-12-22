#------------------------------------------------------------------------------#
# Configure GoogleTest
#------------------------------------------------------------------------------#

include(FetchContent)

# disable tests for not implemented APIs
set(DBGROUP_TEST_DISABLE_SCAN_VERIFIER_TEST ON CACHE BOOL "" FORCE)
set(DBGROUP_TEST_DISABLE_RECORD_MERGING ON CACHE BOOL "" FORCE)

# the maximum number of threads to perform unit tests (used by index_fixtures)
set(DBGROUP_TEST_THREAD_NUM "8" CACHE STRING "The maximum number of threads for unit testing.")

# instrument our library in addition to unit tests if sanitizers are used
set(DBGROUP_TEST_SANITIZER_TARGETS ${PROJECT_NAME})

FetchContent_Declare(
  index_fixtures
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/index-fixtures"
  GIT_TAG "846a78d38b2982d7e041143261dd4d7f2372ddfb" # v0.6.0
)
FetchContent_MakeAvailable(index_fixtures)
index_bench_suppress_warnings(googletest) # fetched by index-fixtures if not installed

# index-fixtures instruments our libraries if `DBGROUP_TEST_SANITIZER` is set, so
# link sanitizer runtimes to benchmarks, which do not link index-fixtures
get_target_property(INDEX_BENCH_SANITIZER_FLAGS index_fixtures INTERFACE_LINK_OPTIONS)
if(INDEX_BENCH_SANITIZER_FLAGS)
  target_link_options(${PROJECT_NAME} INTERFACE ${INDEX_BENCH_SANITIZER_FLAGS})
endif()

#------------------------------------------------------------------------------#
# Build Unit Tests
#------------------------------------------------------------------------------#

# define function to add unit tests in the same format
# NOTE: an optional second argument specifies the path of a source file
function(ADD_INDEX_BENCH_TEST INDEX_BENCH_TEST_TARGET)
  if(ARGC GREATER 1)
    set(INDEX_BENCH_TEST_SOURCE "${ARGV1}")
  else()
    set(INDEX_BENCH_TEST_SOURCE "${CMAKE_CURRENT_SOURCE_DIR}/${INDEX_BENCH_TEST_TARGET}.cpp")
  endif()
  add_executable(${INDEX_BENCH_TEST_TARGET}
    "${INDEX_BENCH_TEST_SOURCE}"
  )
  target_compile_features(${INDEX_BENCH_TEST_TARGET} PRIVATE
    "cxx_std_20"
  )
  target_compile_options(${INDEX_BENCH_TEST_TARGET} PRIVATE
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Release">:-march=native>
    $<$<STREQUAL:"${CMAKE_BUILD_TYPE}","Debug">:-g3>
    -Wall
    -Wextra
  )
  target_include_directories(${INDEX_BENCH_TEST_TARGET} PRIVATE
    "${PROJECT_SOURCE_DIR}/src"
  )
  target_link_libraries(${INDEX_BENCH_TEST_TARGET} PRIVATE
    dbgroup::${PROJECT_NAME}
    dbgroup::index_fixtures
  )

  add_test(NAME ${INDEX_BENCH_TEST_TARGET} COMMAND $<TARGET_FILE:${INDEX_BENCH_TEST_TARGET}>)
endfunction()

# add unit tests to build targets
ADD_INDEX_BENCH_TEST("key_distribution_test")
ADD_INDEX_BENCH_TEST("key_space_test")
ADD_INDEX_BENCH_TEST("sosd_test")
ADD_INDEX_BENCH_TEST("string_dataset_test")
ADD_INDEX_BENCH_TEST("var_len_data_test")
ADD_INDEX_BENCH_TEST("yaml_include_test")
ADD_INDEX_BENCH_TEST("zipf_workload_test")

# add unit tests for competitors
add_subdirectory(${CMAKE_CURRENT_SOURCE_DIR}/competitors)
