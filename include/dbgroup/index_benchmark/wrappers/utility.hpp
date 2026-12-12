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

#ifndef DBGROUP_INDEX_BENCHMARK_WRAPPERS_UTILITY_HPP_
#define DBGROUP_INDEX_BENCHMARK_WRAPPERS_UTILITY_HPP_

// C++ standard libraries
#include <cstring>

// our libraries
#include <dbgroup/index/utility.hpp>

namespace dbgroup::index_bench
{
/*############################################################################*
 * Global types
 *############################################################################*/

/**
 * @brief A buffer for receiving fixed-length payloads from wrapped indexes.
 *
 * @tparam Payload A class of fixed-length payloads.
 */
template <class Payload>
using PayloadBuf = ::dbgroup::index::PayloadBuf<Payload, sizeof(Payload)>;

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @brief Copy a given payload into a payload buffer.
 *
 * @tparam Payload A class of fixed-length payloads.
 * @param[in] payload A payload to be copied.
 * @param[out] buf A destination buffer (ignored if nullptr).
 */
template <class Payload>
void
CopyToPayloadBuf(  //
    const Payload& payload,
    PayloadBuf<Payload>* const buf) noexcept
{
  if (!buf) return;
  std::memcpy(buf->data, &payload, sizeof(Payload));
  buf->len = sizeof(Payload);
}

/**
 * @brief Copy a dummy payload into a payload buffer.
 *
 * Some wrapped indexes cannot output existing payloads, so the wrappers return
 * a dummy payload instead.
 *
 * @tparam Payload A class of fixed-length payloads.
 * @param[out] buf A destination buffer (ignored if nullptr).
 */
template <class Payload>
void
CopyDummyToPayloadBuf(  //
    PayloadBuf<Payload>* const buf) noexcept
{
  CopyToPayloadBuf(Payload{1}, buf);
}

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WRAPPERS_UTILITY_HPP_
