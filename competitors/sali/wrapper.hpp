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

#ifndef INDEX_BENCHMARK_COMPETITORS_SALI_WRAPPER_HPP_
#define INDEX_BENCHMARK_COMPETITORS_SALI_WRAPPER_HPP_

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <fstream>  // NOLINT(misc-include-cleaner): SALI uses it without including
#include <functional>
#include <iostream>  // NOLINT(misc-include-cleaner): SALI uses it without including
#include <mutex>
#include <stdexcept>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

// external libraries
#include <omp.h>  // declare `omp_get_thread_num` before replacing it below

namespace dbgroup::index_bench
{
/**
 * @brief A class for assigning IDs to threads using SALI.
 *
 * SALI uses `omp_get_thread_num()` as an index of its per-thread arrays, but it
 * returns zero for all the threads not created by OpenMP. This class instead
 * assigns unique IDs to living threads, which are reused after their threads
 * exit.
 */
class SALIThreadID
{
 public:
  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @return The ID of the current thread.
   */
  [[nodiscard]]
  static auto
  Get()  //
      -> int
  {
    thread_local const Holder holder{};
    return holder.id;
  }

 private:
  /*##########################################################################*
   * Internal types
   *##########################################################################*/

  /**
   * @brief A holder of a thread ID, which releases the ID on thread exit.
   *
   */
  struct Holder {
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    Holder()
    {
      const std::lock_guard lock{mtx};
      if (free_ids.empty()) {
        if (next_id >= kMaxThreadNum) {
          throw std::runtime_error{"SALI cannot be used by more than 1024 threads."};
        }
        id = next_id++;
      } else {
        id = free_ids.back();
        free_ids.pop_back();
      }
    }

    Holder(const Holder&) = delete;
    Holder(Holder&&) = delete;

    auto operator=(const Holder&) -> Holder& = delete;
    auto operator=(Holder&&) -> Holder& = delete;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    ~Holder()
    {
      const std::lock_guard lock{mtx};
      free_ids.push_back(id);
    }

    /*########################################################################*
     * Public member variables
     *########################################################################*/

    /// @brief The ID of the current thread.
    int id{};
  };

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The maximum number of threads (i.e., the length of SALI's arrays).
  static constexpr int kMaxThreadNum = 1024;

  /*##########################################################################*
   * Internal static variables
   *##########################################################################*/

  /// @brief A mutex for assigning IDs.
  static inline std::mutex mtx{};  // NOLINT

  /// @brief IDs released by exited threads.
  static inline std::vector<int> free_ids{};  // NOLINT

  /// @brief The next ID to be assigned.
  static inline int next_id{0};  // NOLINT
};

}  // namespace dbgroup::index_bench

// replace OpenMP's thread IDs in SALI with the above ones
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define omp_get_thread_num() ::dbgroup::index_bench::SALIThreadID::Get()
#include <sali.h>
#undef omp_get_thread_num

// remove macros defined by SALI to avoid conflicts with other competitors
#undef likely
#undef unlikely
#undef READ_EVOLVE
#undef COMPRESS
#undef RT_ASSERT
#undef PRINT_DEBUG
#undef RESET
#undef RED
#undef GREEN
#undef YELLOW
#undef BLUE
#undef MAGENTA
#undef CYAN
#undef WHITE
#undef RT_DEBUG
#undef COLLECT_TIME

// our libraries
#include <dbgroup/index/utility.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"  // IWYU pragma: keep
#include "dbgroup/index_benchmark/wrappers/utility.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A wrapper class of SALI.
 *
 * SALI supports only numeric keys, so this primary template provides no
 * operations for the other key types.
 *
 * @tparam Key A class of keys.
 * @tparam Payload A class of payloads.
 * @tparam Comp A comparator class for keys (unused).
 */
template <class Key, class Payload, class Comp = std::less<Key>>
class SALIWrapper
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
 * @brief A wrapper class of SALI for numeric keys.
 *
 * @tparam Key A class of keys.
 * @tparam Payload A class of payloads.
 * @tparam Comp A comparator class for keys (unused).
 * @note The fetched SALI is patched to fix its write operations (see
 * `competitors/sali/sali.patch`).
 */
template <class Key, class Payload, class Comp>
  requires std::is_arithmetic_v<Key>
class SALIWrapper<Key, Payload, Comp>
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Record = std::pair<Key, Payload>;
  using Index = ::sali::SALI<Key, Payload>;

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

  SALIWrapper() = default;

  SALIWrapper(const SALIWrapper&) = delete;
  SALIWrapper(SALIWrapper&&) = delete;

  auto operator=(const SALIWrapper&) -> SALIWrapper& = delete;
  auto operator=(SALIWrapper&&) -> SALIWrapper& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~SALIWrapper() = default;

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
    if (!index_.at(key, payload)) return false;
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
    if (!index_.remove(key)) return false;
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
    // SALI requires records sorted by their keys without duplicates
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
   * Internal constants
   *##########################################################################*/

  /// @brief Skip optional messages of SALI.
  static constexpr bool kQuiet = true;

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The wrapped index.
  Index index_{0, kQuiet};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_SALI_WRAPPER_HPP_
