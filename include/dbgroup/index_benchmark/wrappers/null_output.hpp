/*
 * Copyright 2026 Database Group, Nagoya University
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef DBGROUP_INDEX_BENCHMARK_WRAPPERS_NULL_OUTPUT_HPP_
#define DBGROUP_INDEX_BENCHMARK_WRAPPERS_NULL_OUTPUT_HPP_

// C++ standard libraries
#include <ostream>
#include <streambuf>

namespace dbgroup::index_bench
{
/*############################################################################*
 * Utilities for suppressing outputs of competitors
 *############################################################################*/

/**
 * @brief A stream buffer that discards all the characters.
 *
 */
class NullBuf : public std::streambuf
{
 protected:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Discard a given character.
   *
   * @param ch A character to be written.
   * @return The given character to indicate success.
   */
  auto
  overflow(               //
      const int_type ch)  //
      -> int_type final
  {
    return ch;
  }
};

/**
 * @return A thread-local output stream that discards all the outputs.
 * @note `index_bench_suppress_output` in `cmake/competitor.cmake` replaces
 * `std::cout` in competitors with this function.
 */
inline auto
NullOut()  //
    -> std::ostream&
{
  thread_local NullBuf buf{};
  thread_local std::ostream out{&buf};
  return out;
}

/**
 * @brief Discard a given formatted string.
 *
 * @return Zero as the number of written characters.
 * @note `index_bench_suppress_output` in `cmake/competitor.cmake` replaces
 * `printf` in competitors with this function.
 */
inline auto
NullPrintf(  // NOLINT(cert-dcl50-cpp): this must accept the same arguments as printf
    const char* /*format*/,
    ...)  //
    -> int
{
  return 0;
}

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WRAPPERS_NULL_OUTPUT_HPP_
