#------------------------------------------------------------------------------#
# Generate unit tests for competitors registered by `competitors/<name>/`
#------------------------------------------------------------------------------#
# NOTE: competitors registered with `NO_TEST` are skipped.

get_property(INDEX_BENCH_TEST_COMPETITORS GLOBAL PROPERTY INDEX_BENCH_COMPETITOR_NAMES)
foreach(INDEX_BENCH_TEST_COMPETITOR IN LISTS INDEX_BENCH_TEST_COMPETITORS)
  get_property(INDEX_BENCH_TEST_NO_TEST GLOBAL PROPERTY
    INDEX_BENCH_COMPETITOR_${INDEX_BENCH_TEST_COMPETITOR}_NO_TEST
  )
  if(INDEX_BENCH_TEST_NO_TEST)
    continue()
  endif()
  get_property(INDEX_BENCH_TEST_HEADER GLOBAL PROPERTY
    INDEX_BENCH_COMPETITOR_${INDEX_BENCH_TEST_COMPETITOR}_HEADER
  )
  get_property(INDEX_BENCH_TEST_CLASS GLOBAL PROPERTY
    INDEX_BENCH_COMPETITOR_${INDEX_BENCH_TEST_COMPETITOR}_CLASS
  )
  get_property(INDEX_BENCH_TEST_KEYS GLOBAL PROPERTY
    INDEX_BENCH_COMPETITOR_${INDEX_BENCH_TEST_COMPETITOR}_TEST_KEYS
  )
  get_property(INDEX_BENCH_TEST_FILTER GLOBAL PROPERTY
    INDEX_BENCH_COMPETITOR_${INDEX_BENCH_TEST_COMPETITOR}_TEST_FILTER
  )
  list(TRANSFORM INDEX_BENCH_TEST_KEYS REPLACE "(.+)" "IndexInfo<Index, \\1, UInt8>"
    OUTPUT_VARIABLE INDEX_BENCH_TEST_TARGETS
  )
  list(JOIN INDEX_BENCH_TEST_TARGETS ", " INDEX_BENCH_TEST_TARGETS)
  foreach(INDEX_BENCH_TEST_TYPE "single_thread" "multi_thread")
    set(INDEX_BENCH_TEST_TARGET "${INDEX_BENCH_TEST_COMPETITOR}_${INDEX_BENCH_TEST_TYPE}_test")
    configure_file(
      "${CMAKE_CURRENT_SOURCE_DIR}/${INDEX_BENCH_TEST_TYPE}_test.cpp.in"
      "${CMAKE_CURRENT_BINARY_DIR}/${INDEX_BENCH_TEST_TARGET}.cpp"
      @ONLY
    )
    ADD_INDEX_BENCH_TEST(
      "${INDEX_BENCH_TEST_TARGET}"
      "${CMAKE_CURRENT_BINARY_DIR}/${INDEX_BENCH_TEST_TARGET}.cpp"
    )
    if(INDEX_BENCH_TEST_FILTER)
      set_tests_properties(${INDEX_BENCH_TEST_TARGET} PROPERTIES
        ENVIRONMENT "GTEST_FILTER=${INDEX_BENCH_TEST_FILTER}"
      )
    endif()
  endforeach()

  # let CTest schedule multi-threaded tests by the number of their worker threads
  set_tests_properties(
    "${INDEX_BENCH_TEST_COMPETITOR}_multi_thread_test"
    PROPERTIES PROCESSORS ${DBGROUP_TEST_THREAD_NUM}
  )
endforeach()
