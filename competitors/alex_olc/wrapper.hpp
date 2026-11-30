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

#ifndef INDEX_BENCHMARK_COMPETITORS_ALEX_OLC_WRAPPER_HPP_
#define INDEX_BENCHMARK_COMPETITORS_ALEX_OLC_WRAPPER_HPP_

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <functional>
#include <memory>
#include <queue>  // NOLINT(misc-include-cleaner): ALEX-OLC uses it without including
#include <stdexcept>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

// external libraries
#include <alex.h>

// remove macros defined by ALEX-OLC to avoid conflicts with other competitors
#undef forceinline
#undef PRINT_DEBUG
#undef ALEX_SAFE_LOOKUP
#undef ALEX_DATA_NODE_SEP_ARRAYS
#undef ALEX_DATA_NODE_KEY_AT
#undef ALEX_DATA_NODE_PAYLOAD_AT
#undef ALEX_USE_LZCNT
#undef LOG_FATAL
#undef LOG
#undef CAS
#undef ADD
#undef SUB
#undef LOAD
#undef STORE
#undef SIMD
#undef SIMD_CMP8
#undef SSE_CMP8
#undef CHECK_BIT
#undef LOG2
#undef CACHE_LINE_SIZE
#undef GET_LINE
#undef Isaligned_Atline

// our libraries
#include <dbgroup/index/utility.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"  // IWYU pragma: keep
#include "dbgroup/index_benchmark/wrappers/utility.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A wrapper class of ALEX with optimistic lock coupling.
 *
 * ALEX-OLC supports only numeric keys, so this primary template provides no
 * operations for the other key types.
 *
 * @tparam Key A class of keys.
 * @tparam Payload A class of payloads.
 * @tparam Comp A comparator class for keys (unused).
 */
template <class Key, class Payload, class Comp = std::less<Key>>
class ALEXOLCWrapper
{
 public:
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  /// @brief A class of keys.
  using KeyType = Key;

  /// @brief A class of payloads.
  using PayloadType = Payload;

  /// @brief A buffer for receiving payloads from this index.
  using PayloadBuf = ::dbgroup::index_bench::PayloadBuf<Payload>;
};

/**
 * @brief A wrapper class of ALEX with optimistic lock coupling for numeric keys.
 *
 * @tparam Key A class of keys.
 * @tparam Payload A class of payloads.
 * @tparam Comp A comparator class for keys (unused).
 * @warning ALEX-OLC does not work without bulkloading enough records: inserting
 * records into an empty or a small index (e.g., 1,000 records) spins forever or
 * loses some of the records. Use workloads that bulkload initial records.
 * @note As in the original ALEX, each lookup increments a statistic counter of
 * its data node (`num_lookups_`) for the cost model, which causes contention on
 * the data node among threads. This limits the scalability of read-heavy
 * workloads, especially when hot keys are clustered in the same data nodes.
 * Turn off `INDEX_BENCH_ALEX_OLC_LOOKUP_STATS` in CMake to disable the counter.
 */
template <class Key, class Payload, class Comp>
  requires std::is_arithmetic_v<Key>
class ALEXOLCWrapper<Key, Payload, Comp>
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Record = std::pair<Key, Payload>;
  using Index = ::alexol::Alex<Key, Payload, ::alexol::AlexCompare, std::allocator<Record>, false>;

 public:
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  /// @brief A class of keys.
  using KeyType = Key;

  /// @brief A class of payloads.
  using PayloadType = Payload;

  /// @brief A buffer for receiving payloads from this index.
  using PayloadBuf = ::dbgroup::index_bench::PayloadBuf<Payload>;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  ALEXOLCWrapper() = default;

  ALEXOLCWrapper(const ALEXOLCWrapper&) = delete;
  ALEXOLCWrapper(ALEXOLCWrapper&&) = delete;

  auto operator=(const ALEXOLCWrapper&) -> ALEXOLCWrapper& = delete;
  auto operator=(ALEXOLCWrapper&&) -> ALEXOLCWrapper& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~ALEXOLCWrapper() = default;

  /*##########################################################################*
   * Public read/write APIs
   *##########################################################################*/

  /**
   * @brief Read the payload of a given key.
   *
   * @param key A target key.
   * @param key_len The length of the key (unused).
   * @param out A buffer for receiving the payload.
   * @retval true if the key exists.
   * @retval false otherwise.
   */
  auto
  Read(  //
      const Key& key,
      [[maybe_unused]] const size_t key_len,
      PayloadBuf* const out)  //
      -> bool
  {
    Payload payload{};
    if (!index_.get_payload(key, &payload)) return false;
    CopyToPayloadBuf(payload, out);
    return true;
  }

  /**
   * @brief Insert a given key/payload pair if the key does not exist.
   *
   * @param key A target key.
   * @param key_len The length of the key (unused).
   * @param payload A payload to be inserted.
   * @param pay_len The length of the payload (unused).
   * @param old A buffer for receiving an existing payload.
   * @retval true if the pair is inserted.
   * @retval false otherwise.
   * @note This wrapper outputs a dummy payload instead of an existing one via
   * `old`.
   */
  auto
  Insert(  //
      const Key& key,
      [[maybe_unused]] const size_t key_len,
      const Payload& payload,
      [[maybe_unused]] const size_t pay_len,
      PayloadBuf* const old = nullptr)  //
      -> bool
  {
    if (index_.insert(key, payload)) return true;
    CopyDummyToPayloadBuf(old);
    return false;
  }

  /**
   * @brief Update the payload of a given key if the key exists.
   *
   * @param key A target key.
   * @param key_len The length of the key (unused).
   * @param payload A new payload.
   * @param pay_len The length of the payload (unused).
   * @param old A buffer for receiving the old payload.
   * @param merger A function for merging payloads (unused).
   * @retval true if the payload is updated.
   * @retval false otherwise.
   * @note This wrapper outputs a dummy payload instead of the old one via
   * `old` and does not support merging payloads via `merger`.
   */
  auto
  Update(  //
      const Key& key,
      [[maybe_unused]] const size_t key_len,
      const Payload& payload,
      [[maybe_unused]] const size_t pay_len,
      PayloadBuf* const old = nullptr,
      [[maybe_unused]] index::Merger<Payload, Payload> merger = nullptr)  //
      -> bool
  {
    if (!index_.update(key, payload)) return false;
    CopyDummyToPayloadBuf(old);
    return true;
  }

  /**
   * @brief Delete a given key and its payload.
   *
   * @param key A target key.
   * @param key_len The length of the key (unused).
   * @param old A buffer for receiving a deleted payload.
   * @retval true if the key is deleted.
   * @retval false otherwise.
   * @note This wrapper outputs a dummy payload instead of a deleted one via
   * `old`.
   */
  auto
  Delete(  //
      const Key& key,
      [[maybe_unused]] const size_t key_len,
      PayloadBuf* const old = nullptr)  //
      -> bool
  {
    if (index_.erase(key) == 0) return false;
    CopyDummyToPayloadBuf(old);
    return true;
  }

  /**
   * @brief Bulkload given records into this empty index.
   *
   * @tparam Entry A class of entries that begin with a key and its payload.
   * @param entries Records to be bulkloaded.
   * @param thread_num The number of threads (unused).
   */
  template <class Entry>
  void
  Bulkload(  //
      const std::vector<Entry>& entries,
      [[maybe_unused]] const size_t thread_num)
  {
    // ALEX requires records sorted by their keys without duplicates
    std::vector<Record> records{};
    records.reserve(entries.size());
    for (const auto& entry : entries) {
      records.emplace_back(std::get<0>(entry), std::get<1>(entry));
    }
    std::sort(records.begin(), records.end());
    const auto& dup =
        std::adjacent_find(records.begin(), records.end(),  //
                           [](const auto& a, const auto& b) { return a.first == b.first; });
    if (dup != records.end()) {
      throw std::invalid_argument{"Bulkload entries must not have duplicate keys."};
    }

    index_.bulk_load(records.data(), static_cast<int>(records.size()));
  }

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The wrapped index.
  Index index_{};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_ALEX_OLC_WRAPPER_HPP_
