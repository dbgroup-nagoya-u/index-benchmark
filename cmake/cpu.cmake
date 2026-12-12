#------------------------------------------------------------------------------#
# Detect CPU features of the build machine
#------------------------------------------------------------------------------#
# NOTE: this benchmark assumes that it runs on the build machine (e.g., we use
# `-march=native` for release builds), so we detect CPU features at
# configuration time.

include(CheckCXXSourceRuns)
include(ProcessorCount)

#------------------------------------------------------------------------------#
# The number of cores
#------------------------------------------------------------------------------#

ProcessorCount(INDEX_BENCH_MAX_CORE_NUM)
if(NOT INDEX_BENCH_MAX_CORE_NUM EQUAL 0)
  # compute the default value to define a plain integer as a macro
  math(EXPR INDEX_BENCH_DEFAULT_WORKER_NUM "2 * ${INDEX_BENCH_MAX_CORE_NUM}")
  set(
    INDEX_BENCH_MAX_WORKER_NUM
    "${INDEX_BENCH_DEFAULT_WORKER_NUM}" CACHE STRING
    "The maximums number of workers."
  )
  message(STATUS
    "[${PROJECT_NAME}] The detected number of cores: ${INDEX_BENCH_MAX_CORE_NUM}."
  )
  message(STATUS
    "[${PROJECT_NAME}] We use ${INDEX_BENCH_MAX_WORKER_NUM} as the maximum number of workers."
  )
else()
  set(
    INDEX_BENCH_MAX_CORE_NUM
    "64" CACHE STRING
    "The maximums number of workers."
  )
  set(
    INDEX_BENCH_MAX_WORKER_NUM
    "128" CACHE STRING
    "The maximums number of workers."
  )
  message(WARNING
    "[${PROJECT_NAME}] The number of cores could not be detected. Please set INDEX_BENCH_MAX_CORE_NUM and INDEX_BENCH_MAX_WORKER_NUM explicitly."
  )
endif()

#------------------------------------------------------------------------------#
# RDTSCP with invariant TSC
#------------------------------------------------------------------------------#

# this check fails to compile on non-x86 machines and fails to run on CPUs
# without RDTSCP or invariant TSC
check_cxx_source_runs([=[
#include <cpuid.h>
#include <x86intrin.h>
int main() {
  unsigned int eax{}, ebx{}, ecx{}, edx{};
  if (__get_cpuid(0x80000001U, &eax, &ebx, &ecx, &edx) == 0) return 1;
  if ((edx & (1U << 27U)) == 0) return 1;  // RDTSCP
  if (__get_cpuid(0x80000007U, &eax, &ebx, &ecx, &edx) == 0) return 1;
  if ((edx & (1U << 8U)) == 0) return 1;  // invariant TSC
  unsigned int aux{};
  return __rdtscp(&aux) == 0 ? 1 : 0;
}
]=] INDEX_BENCH_HAS_INVARIANT_RDTSCP)

if(INDEX_BENCH_HAS_INVARIANT_RDTSCP)
  set(INDEX_BENCH_USE_RDTSCP_DEFAULT ON)
else()
  set(INDEX_BENCH_USE_RDTSCP_DEFAULT OFF)
endif()

option(
  INDEX_BENCH_USE_RDTSCP
  "Use RDTSCP to generate timestamps."
  ${INDEX_BENCH_USE_RDTSCP_DEFAULT}
)

if(INDEX_BENCH_USE_RDTSCP)
  message(STATUS "[${PROJECT_NAME}] Use RDTSCP to generate timestamps.")
  if(NOT INDEX_BENCH_HAS_INVARIANT_RDTSCP)
    message(WARNING
      "[${PROJECT_NAME}] RDTSCP with invariant TSC is not detected on this machine, but INDEX_BENCH_USE_RDTSCP is enabled."
    )
  endif()

  # TSC values may not be synchronized among cores if Linux does not use TSC
  # as its clock source
  set(INDEX_BENCH_CLOCKSOURCE_PATH
    "/sys/devices/system/clocksource/clocksource0/current_clocksource"
  )
  if(EXISTS "${INDEX_BENCH_CLOCKSOURCE_PATH}")
    file(READ "${INDEX_BENCH_CLOCKSOURCE_PATH}" INDEX_BENCH_CLOCKSOURCE)
    string(STRIP "${INDEX_BENCH_CLOCKSOURCE}" INDEX_BENCH_CLOCKSOURCE)
    if(NOT INDEX_BENCH_CLOCKSOURCE STREQUAL "tsc")
      message(WARNING
        "[${PROJECT_NAME}] The current clock source is \"${INDEX_BENCH_CLOCKSOURCE}\", so TSC values may not be synchronized among cores. Please consider setting INDEX_BENCH_USE_RDTSCP=OFF."
      )
    endif()
  else()
    message(STATUS
      "[${PROJECT_NAME}] Could not check the current clock source, so we assume that TSC values are synchronized among cores."
    )
  endif()
else()
  message(STATUS "[${PROJECT_NAME}] Use std::chrono to generate timestamps.")
endif()
