#------------------------------------------------------------------------------#
# Compression libraries for datasets
#------------------------------------------------------------------------------#
# NOTE: Blosc2 must be configured after Zstandard because it uses the same
# Zstandard (see `PREFER_EXTERNAL_ZSTD`).

# use Zstandard to compress string datasets
find_package(zstd CONFIG REQUIRED)
message(STATUS "[${PROJECT_NAME}] Zstandard found: ver. ${zstd_VERSION}")
if(NOT TARGET zstd::libzstd)
  # older packages (e.g., v1.5.5 of Ubuntu 24.04) lack the unified target
  add_library(zstd::libzstd ALIAS zstd::libzstd_shared)
endif()

# use Blosc2 to compress integer datasets
if(${INDEX_BENCH_USE_BLOSC2})
  message(STATUS "[${PROJECT_NAME}] read/write SOSD datasets compressed by Blosc2.")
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

  # suppress verbose messages of Blosc2 and its internal libraries (warnings and errors
  # are still shown, and `--log-level` overrides this setting)
  set(CMAKE_MESSAGE_LOG_LEVEL WARNING)
  FetchContent_MakeAvailable(blosc2)
  unset(CMAKE_MESSAGE_LOG_LEVEL)

  # Blosc2 enables compiler warnings by itself, so suppress them in its sources
  # (including bundled libraries such as zlib-ng) to keep our build logs clean
  target_compile_options(blosc2_static PRIVATE -w)

  # Blosc2 sets its version only in its own scope, so read it from its header
  file(
    STRINGS "${blosc2_SOURCE_DIR}/include/blosc2.h" INDEX_BENCH_BLOSC2_VERSION
    REGEX "^#define[ \t]+BLOSC2_VERSION_STRING[ \t]+"
  )
  string(REGEX REPLACE ".*\"([^\"]+)\".*" "\\1" INDEX_BENCH_BLOSC2_VERSION "${INDEX_BENCH_BLOSC2_VERSION}")
  message(STATUS "[${PROJECT_NAME}] Blosc2 fetched: ver. ${INDEX_BENCH_BLOSC2_VERSION}")
else()
  message(STATUS "[${PROJECT_NAME}] do not use Blosc2 (SOSD datasets must be uncompressed).")
endif()
