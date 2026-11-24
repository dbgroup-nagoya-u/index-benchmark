#------------------------------------------------------------------------------#
# Configure GoogleTest
#------------------------------------------------------------------------------#

include(FetchContent)

# disable tests for not implemented APIs
set(DBGROUP_TEST_DISABLE_SCAN_VERIFIER_TEST ON CACHE BOOL "" FORCE)
set(DBGROUP_TEST_DISABLE_RECORD_MERGER ON CACHE BOOL "" FORCE)

FetchContent_Declare(
  index_fixtures
  GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/index-fixtures"
  GIT_TAG "36f51571d4177508e74d5b842d1365304a356bcb" # latest at Nov. 24, 2026
)
FetchContent_MakeAvailable(index_fixtures)

#------------------------------------------------------------------------------#
# Build Unit Tests
#------------------------------------------------------------------------------#

# tuning parameters for testing
set(INDEX_BENCH_TEST_THREAD_NUM "8" CACHE STRING "the maximum number of threads to perform unit tests.")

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
ADD_INDEX_BENCH_TEST("var_len_data_test")
# ADD_INDEX_BENCH_TEST("workload_test")
# ADD_INDEX_BENCH_TEST("operation_engine_test")

# add unit tests for competitors
add_subdirectory(${CMAKE_CURRENT_SOURCE_DIR}/competitors)
