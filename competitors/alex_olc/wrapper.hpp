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
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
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
 * @note The original ALEX-OLC does not work without bulkloading enough records:
 * inserting records into an empty or a small index spins forever or loses some
 * of the records. `alex_olc.patch` fixes this and its concurrency control.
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
  using DataNode = typename Index::data_node_type;
  using ScanKey = std::optional<std::tuple<Key, size_t, bool>>;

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
   * Public class declarations
   *##########################################################################*/

  class Iterator;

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
   * @brief Perform a range scan with given keys.
   *
   * @param begin_key A begin key (scan from the head if empty).
   * @param end_key An end key (scan to the tail if empty).
   * @param limit The maximum number of records to be scanned.
   * @return An iterator of scanned records.
   * @note This wrapper copies records in batches, reading each data node
   * optimistically, so a scan is atomic only within each data node.
   */
  auto
  Scan(  //
      const ScanKey& begin_key = std::nullopt,
      const ScanKey& end_key = std::nullopt,
      const size_t limit = kNoLimit)  //
      -> Iterator
  {
    thread_local std::vector<Record> records = [] {
      std::vector<Record> buf{};
      buf.reserve(kScanSize);
      return buf;
    }();

    std::optional<Key> e_key{};
    auto e_closed = false;
    if (end_key) {
      const auto& [key, key_len, closed] = *end_key;
      e_key.emplace(key);
      e_closed = closed;
    }

    auto b_key = std::numeric_limits<Key>::lowest();
    auto b_closed = true;
    if (begin_key) {
      const auto& [key, key_len, closed] = *begin_key;
      b_key = key;
      b_closed = closed;
    }

    const auto batch = std::min(limit, kScanSize);
    ScanBatch(index_, b_key, b_closed, batch, records);
    return Iterator{&index_, &records, e_key, e_closed, batch, limit - batch};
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

  /*##########################################################################*
   * Public class definitions
   *##########################################################################*/

  /**
   * @brief A class for iterating scanned records.
   *
   */
  class Iterator
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr Iterator() = default;

    /**
     * @param index The wrapped index for subsequent scans.
     * @param records A buffer of scanned records.
     * @param e_key An end key (scan to the tail if empty).
     * @param e_closed A flag for including the end key.
     * @param batch The number of records requested by the last scan.
     * @param remain The remaining number of records to be scanned.
     */
    Iterator(  //
        const Index* index,
        std::vector<Record>* records,
        const std::optional<Key> e_key,
        const bool e_closed,
        const size_t batch,
        const size_t remain) noexcept
        : index_{index}
        , records_{records}
        , e_key_{e_key}
        , e_closed_{e_closed}
        , batch_{batch}
        , remain_{remain}
    {
    }

    constexpr Iterator(Iterator&&) = default;
    constexpr auto operator=(Iterator&&) -> Iterator& = default;

    // forbid copying
    Iterator(const Iterator&) = delete;
    auto operator=(const Iterator&) -> Iterator& = delete;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    ~Iterator() = default;

    /*########################################################################*
     * Public operators for iterators
     *########################################################################*/

    /**
     * @retval true if this iterator points to a record.
     * @retval false otherwise.
     */
    explicit
    operator bool()
    {
      if (!records_) return false;
      while (true) {
        const auto size = records_->size();
        if (pos_ < size) [[likely]] {
          if (!e_key_) return true;
          const auto key = (*records_)[pos_].first;
          return key < *e_key_ || (e_closed_ && key == *e_key_);
        }
        if (size < batch_ || remain_ == 0) return false;

        const auto key = records_->back().first;
        batch_ = std::min(remain_, kScanSize);
        remain_ -= batch_;
        ScanBatch(*index_, key, index::kOpen, batch_, *records_);
        pos_ = 0;
      }
    }

    /**
     * @brief Advance this iterator.
     *
     */
    constexpr void
    operator++() noexcept
    {
      ++pos_;
    }

    /**
     * @retval 1st: The key of the current record.
     * @retval 2nd: The payload of the current record.
     */
    auto
    operator*() const noexcept  //
        -> std::pair<Key, Payload>
    {
      return (*records_)[pos_];
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @return The key of the current record.
     */
    [[nodiscard]]
    auto
    GetKey() const noexcept  //
        -> Key
    {
      return (*records_)[pos_].first;
    }

    /**
     * @return The payload of the current record.
     */
    [[nodiscard]]
    auto
    GetPayload() const noexcept  //
        -> Payload
    {
      return (*records_)[pos_].second;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The wrapped index for subsequent scans.
    const Index* index_{};

    /// @brief A buffer of scanned records.
    std::vector<Record>* records_{};

    /// @brief The position of the current record.
    size_t pos_{};

    /// @brief An end key (scan to the tail if empty).
    std::optional<Key> e_key_{};

    /// @brief A flag for including the end key.
    bool e_closed_{};

    /// @brief The number of records requested by the last scan.
    size_t batch_{};

    /// @brief The remaining number of records to be scanned.
    size_t remain_{};
  };

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The maximum number of records copied by one batch of a scan.
  static constexpr size_t kScanSize = 128;

  /// @brief A dummy limit for scanning all the records.
  static constexpr size_t kNoLimit = std::numeric_limits<size_t>::max();

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Copy records in ascending order of their keys into a buffer.
   *
   * ALEX-OLC's `range_scan_by_size` retries reading a data node until its
   * version is unchanged, but a data node replaced by a resize or a split stays
   * locked, so the retries never finish. This function instead traverses the
   * index again from the last copied key, as lookups do, if a data node is
   * locked or modified during reading it.
   *
   * @param index The wrapped index.
   * @param begin_key A begin key.
   * @param closed A flag for including the begin key.
   * @param num The maximum number of records to be copied.
   * @param records A buffer for receiving copied records.
   */
  static void
  ScanBatch(  //
      const Index& index,
      Key begin_key,
      bool closed,
      const size_t num,
      std::vector<Record>& records)
  {
    records.clear();
    if (num == 0) return;

    const typename Index::EpochGuard guard{};
    DataNode* leaf = nullptr;
    auto from_root = true;
    while (records.size() < num) {
      if (from_root) {
        leaf = index.get_leaf(begin_key);
        if (!leaf) continue;
      }
      uint32_t version{};
      if (leaf->test_lock_set(version)) {
        from_root = true;
        continue;
      }

      // copy the records in the data node, skipping gaps
      const auto size = records.size();
      const auto cap = leaf->data_capacity_;
      for (auto pos = from_root ? leaf->lower_bound(begin_key) : 0;  //
           pos < cap && records.size() < num; ++pos) {
        if (!leaf->check_exists(pos)) continue;
        const auto key = leaf->key_slots_[pos];
        if (key < begin_key || (!closed && key == begin_key)) continue;
        records.emplace_back(key, leaf->payload_slots_[pos]);
      }
      auto* next = leaf->next_leaf_;
      if (leaf->test_lock_version_change(version)) {
        records.erase(records.begin() + static_cast<std::ptrdiff_t>(size), records.end());
        from_root = true;
        continue;
      }

      if (records.size() > size) {
        begin_key = records.back().first;
        closed = false;
      }
      if (!next) break;
      leaf = next;
      from_root = false;
    }
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The wrapped index.
  Index index_{};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_ALEX_OLC_WRAPPER_HPP_
