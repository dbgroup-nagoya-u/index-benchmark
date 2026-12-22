#------------------------------------------------------------------------------#
# Override memory allocation with mimalloc
#------------------------------------------------------------------------------#
# NOTE: this file is included only if `INDEX_BENCH_USE_MIMALLOC` is ON, and it
# uses installed mimalloc if any or fetches it from GitHub otherwise.

message(STATUS "[${PROJECT_NAME}] override malloc/free using mimalloc.")
find_package(mimalloc CONFIG QUIET)
if(mimalloc_FOUND)
  message(STATUS "[${PROJECT_NAME}] mimalloc found: ver. ${mimalloc_VERSION}")
else()
  message(STATUS "[${PROJECT_NAME}] mimalloc not found: fetching from GitHub")
  set(MI_BUILD_SHARED OFF CACHE BOOL "Disable mimalloc's shared library." FORCE)
  set(MI_BUILD_OBJECT OFF CACHE BOOL "Disable mimalloc's object library." FORCE)
  set(MI_BUILD_TESTS OFF CACHE BOOL "Disable mimalloc's unit tests." FORCE)
  FetchContent_Declare(
    mimalloc
    GIT_REPOSITORY "https://github.com/microsoft/mimalloc"
    GIT_TAG "1c842769cd1ef35f044f659804806505b58f0b48" # v3.7.1
  )

  # suppress verbose messages of mimalloc (warnings and errors are still shown, and
  # `--log-level` overrides this setting)
  set(CMAKE_MESSAGE_LOG_LEVEL WARNING)
  FetchContent_MakeAvailable(mimalloc)
  unset(CMAKE_MESSAGE_LOG_LEVEL)
  index_bench_suppress_warnings(mimalloc)

  # mimalloc sets its version only in its own scope, so read it in a function scope
  function(dbgroup_get_mimalloc_version OUT_VAR)
    include("${mimalloc_SOURCE_DIR}/cmake/mimalloc-config-version.cmake")
    set(${OUT_VAR} "${mi_version}" PARENT_SCOPE)
  endfunction()
  dbgroup_get_mimalloc_version(DBGROUP_MIMALLOC_VERSION)
  message(STATUS "[${PROJECT_NAME}] mimalloc fetched: ver. ${DBGROUP_MIMALLOC_VERSION}")
endif()
