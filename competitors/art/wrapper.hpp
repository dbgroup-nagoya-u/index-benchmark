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

#ifndef INDEX_BENCHMARK_COMPETITORS_ART_WRAPPER_HPP_
#define INDEX_BENCHMARK_COMPETITORS_ART_WRAPPER_HPP_

// C++ standard libraries
#include <cstdint>
#include <functional>

// external C++ libraries
#include <dbgroup/index/art/art.hpp>
#include <dbgroup/index/art/utility.hpp>

namespace dbgroup::index::art
{
/*############################################################################*
 * Specialization for inlining payloads
 *############################################################################*/

/**
 * @brief Inline `uint64_t` payloads into ART nodes.
 *
 * @retval true always.
 * @note ARTs use the MSB of an inlined payload to distinguish it from child
 * nodes, so every `uint64_t` payload given to ARTs must be less than 2^63.
 * @note This specialization must precede any use of `Art` with `uint64_t`
 * payloads, so include this header before such uses.
 */
template <>
constexpr auto
IsInlinable<uint64_t>() noexcept  //
    -> bool
{
  return true;
}

}  // namespace dbgroup::index::art

namespace dbgroup::index_bench
{
/**
 * @brief An ART that ignores a given comparator.
 *
 * ARTs sort keys by their binary representations, so they do not receive
 * comparators.
 *
 * @tparam Key A class of stored keys.
 * @tparam Payload A class of stored payloads.
 * @tparam Comp A comparator class for keys (ignored).
 */
template <class Key, class Payload, class Comp = std::less<Key>>
using ArtWrapper = ::dbgroup::index::art::Art<Key, Payload>;

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_ART_WRAPPER_HPP_
