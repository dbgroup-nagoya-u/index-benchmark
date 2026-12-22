#------------------------------------------------------------------------------#
# Suppress compiler warnings of external libraries
#------------------------------------------------------------------------------#
# External libraries may enable compiler warnings by themselves, so suppress
# them to keep our build logs clean as follows:
#
#   index_bench_suppress_warnings(<name of fetched content>...)
#
# This function disables warnings in the sources of all the targets defined by
# the given contents and treats their headers as system ones. Contents that are
# not fetched (e.g., because installed packages are used) are ignored.

function(index_bench_suppress_warnings)
  foreach(CONTENT IN LISTS ARGN)
    FetchContent_GetProperties(${CONTENT})
    if(${CONTENT}_POPULATED)
      index_bench_suppress_warnings_in_directory("${${CONTENT}_SOURCE_DIR}")
    endif()
  endforeach()
endfunction()

function(index_bench_suppress_warnings_in_directory DIR)
  get_property(TARGETS DIRECTORY "${DIR}" PROPERTY BUILDSYSTEM_TARGETS)
  foreach(TARGET IN LISTS TARGETS)
    get_target_property(TYPE ${TARGET} TYPE)
    if(TYPE STREQUAL "UTILITY")
      continue()
    endif()
    set_target_properties(${TARGET} PROPERTIES SYSTEM ON)
    if(NOT TYPE STREQUAL "INTERFACE_LIBRARY")
      target_compile_options(${TARGET} PRIVATE -w)
    endif()
  endforeach()

  get_property(SUBDIRS DIRECTORY "${DIR}" PROPERTY SUBDIRECTORIES)
  foreach(SUBDIR IN LISTS SUBDIRS)
    index_bench_suppress_warnings_in_directory("${SUBDIR}")
  endforeach()
endfunction()
