#------------------------------------------------------------------------------#
# Utilities for registering competitors
#------------------------------------------------------------------------------#
# Each competitor has its own directory `competitors/<name>/` and registers
# itself in `competitors/<name>/competitor.cmake` as follows:
#
#   index_bench_competitor_option(<name> <ON|OFF>)
#   ... fetch and build the competitor ...
#   index_bench_add_competitor(
#     NAME    <name>
#     LABEL   <a label for outputs (e.g., "dbgroup::b_tree")>
#     HEADER  <a header to be included (e.g., "<name>/wrapper.hpp")>
#     CLASS   <a class template of the competitor>
#     LIBRARY <a target to be linked>
#     [TEST_KEYS <key types for unit tests (default: UInt8 Var)>]
#     [TEST_FILTER <a GoogleTest filter for unit tests (default: all tests)>]
#     [PAGE_SIZE]
#   )
#
# `PAGE_SIZE` indicates that the constructor of the competitor receives a page
# size, which is given by the `--page_size` CLI option.
#
# Registered competitors are listed in a generated header (see
# `index_bench_generate_competitor_list`), and their unit tests are generated
# from templates in `test/competitors/`.

# the directory for generated sources
set(INDEX_BENCH_GENERATED_DIR "${PROJECT_BINARY_DIR}/generated")

#------------------------------------------------------------------------------#
# Declare an option for building a competitor
#------------------------------------------------------------------------------#
# NOTE: this is a macro to return from the calling `competitor.cmake` if the
# competitor is disabled.
macro(index_bench_competitor_option INDEX_BENCH_COMP_NAME INDEX_BENCH_COMP_DEFAULT)
  string(TOUPPER "${INDEX_BENCH_COMP_NAME}" INDEX_BENCH_COMP_FLAG)
  option(
    INDEX_BENCH_BUILD_${INDEX_BENCH_COMP_FLAG}
    "Build ${INDEX_BENCH_COMP_NAME} as a competitor"
    ${INDEX_BENCH_COMP_DEFAULT}
  )
  if(NOT ${INDEX_BENCH_BUILD_${INDEX_BENCH_COMP_FLAG}})
    message(STATUS "[${INDEX_BENCH_COMP_NAME}] Ignore this competitor.")
    return()
  endif()
  message(STATUS "[${INDEX_BENCH_COMP_NAME}] Prepare this competitor.")
endmacro()

#------------------------------------------------------------------------------#
# Register a competitor
#------------------------------------------------------------------------------#
function(index_bench_add_competitor)
  cmake_parse_arguments(
    PARSE_ARGV 0 COMP "PAGE_SIZE" "NAME;LABEL;HEADER;CLASS;LIBRARY;TEST_FILTER" "TEST_KEYS"
  )
  foreach(KEY NAME LABEL HEADER CLASS LIBRARY)
    if(NOT COMP_${KEY})
      message(FATAL_ERROR "[index_bench_add_competitor] ${KEY} is required.")
    endif()
  endforeach()
  if(NOT COMP_TEST_KEYS)
    set(COMP_TEST_KEYS "UInt8" "Var")
  endif()

  target_link_libraries(${PROJECT_NAME} PUBLIC
    ${COMP_LIBRARY}
  )
  # wrappers are placed in `competitors/<name>/`
  target_include_directories(${PROJECT_NAME} PUBLIC
    "${PROJECT_SOURCE_DIR}/competitors"
  )

  # append this competitor to the list
  set_property(GLOBAL APPEND PROPERTY INDEX_BENCH_COMPETITOR_NAMES "${COMP_NAME}")
  if(COMP_PAGE_SIZE)
    set(COMP_PAGE_SIZE "true")
  else()
    set(COMP_PAGE_SIZE "false")
  endif()
  foreach(KEY LABEL HEADER CLASS TEST_KEYS TEST_FILTER PAGE_SIZE)
    set_property(GLOBAL PROPERTY INDEX_BENCH_COMPETITOR_${COMP_NAME}_${KEY} "${COMP_${KEY}}")
  endforeach()

  message(STATUS "[${COMP_NAME}] Preparation completed.")
endfunction()

#------------------------------------------------------------------------------#
# Generate a header listing registered competitors
#------------------------------------------------------------------------------#
function(index_bench_generate_competitor_list)
  get_property(NAMES GLOBAL PROPERTY INDEX_BENCH_COMPETITOR_NAMES)
  set(INDEX_BENCH_COMPETITOR_INCLUDES "")
  set(INDEX_BENCH_COMPETITOR_ENTRIES "")
  foreach(NAME IN LISTS NAMES)
    get_property(LABEL GLOBAL PROPERTY INDEX_BENCH_COMPETITOR_${NAME}_LABEL)
    get_property(HEADER GLOBAL PROPERTY INDEX_BENCH_COMPETITOR_${NAME}_HEADER)
    get_property(CLASS GLOBAL PROPERTY INDEX_BENCH_COMPETITOR_${NAME}_CLASS)
    get_property(PAGE_SIZE GLOBAL PROPERTY INDEX_BENCH_COMPETITOR_${NAME}_PAGE_SIZE)
    string(APPEND INDEX_BENCH_COMPETITOR_INCLUDES "#include \"${HEADER}\"\n")
    string(APPEND INDEX_BENCH_COMPETITOR_ENTRIES
      "  X(${NAME}, ${CLASS}, \"${LABEL}\", ${PAGE_SIZE}) \\\n"
    )
  endforeach()

  # `configure_file` does not touch the output if its content is not changed
  configure_file(
    "${PROJECT_SOURCE_DIR}/cmake/competitor_list.hpp.in"
    "${INDEX_BENCH_GENERATED_DIR}/competitor_list.hpp"
    @ONLY
  )
  target_include_directories(${PROJECT_NAME} PUBLIC
    "${INDEX_BENCH_GENERATED_DIR}"
  )
endfunction()

#------------------------------------------------------------------------------#
# Suppress outputs of fetched sources
#------------------------------------------------------------------------------#
# Some competitors print messages to the standard output, which are mixed into
# benchmark results. This function replaces `std::cout` and `printf` in given
# files with no-op ones defined in `include/wrappers/null_output.hpp`, which is
# included at the head of each file. Error messages to the standard error are
# kept as is.

function(index_bench_suppress_output)
  foreach(FILE IN LISTS ARGN)
    file(READ "${FILE}" CONTENT)
    string(REPLACE "std::cout" "::dbgroup::index_bench::NullOut()" CONTENT "${CONTENT}")
    string(REGEX REPLACE "([^A-Za-z0-9_:])printf\\(" "\\1::dbgroup::index_bench::NullPrintf("
      CONTENT "${CONTENT}"
    )
    file(WRITE "${FILE}" "#include \"wrappers/null_output.hpp\"\n${CONTENT}")
  endforeach()
endfunction()
