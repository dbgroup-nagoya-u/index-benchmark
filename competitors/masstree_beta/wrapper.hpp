/*
 * Copyright 2021 Database Group, Nagoya University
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

#ifndef INDEX_BENCHMARK_COMPETITORS_MASSTREE_BETA_WRAPPER_HPP_
#define INDEX_BENCHMARK_COMPETITORS_MASSTREE_BETA_WRAPPER_HPP_

// C++ standard libraries
#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstring>
#include <functional>
#include <limits>
#include <mutex>
#include <optional>
#include <stop_token>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#include <json.hh>
#include <kvrow.hh>
#include <kvthread.hh>
#include <masstree_insert.hh>
#include <masstree_remove.hh>
#include <masstree_scan.hh>
#include <masstree_tcursor.hh>
#include <query_masstree.hh>
#include <timestamp.hh>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/thread/id_manager.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"  // IWYU pragma: keep
#include "dbgroup/index_benchmark/wrappers/utility.hpp"

/*############################################################################*
 * Global variables for Masstree
 *############################################################################*/

/// @brief A global epoch, regularly updated by the main thread.
relaxed_atomic<mrcu_epoch_type> globalepoch = timestamp() >> 16;

/// @brief The current epoch.
relaxed_atomic<mrcu_epoch_type> active_epoch = globalepoch.load();

/// @brief Don't add log entries, and free old value immediately.
constexpr bool recovering = false;

/// @brief The global epoch only used in logging.
kvepoch_t global_log_epoch = 0;

/// @brief The initial timestamp only used in debugging.
kvtimestamp_t initial_timestamp = 0;

namespace dbgroup::index_bench
{
namespace masstree_beta
{
/*############################################################################*
 * Global variables for thread management
 *############################################################################*/

/// @brief A mutex for creating thread information and advancing epochs.
inline std::mutex mtx{};

/// @brief Thread information for each thread ID.
inline std::array<threadinfo*, kMaxThreadCapacity> thread_infos{};

/*############################################################################*
 * Global utilities for thread management
 *############################################################################*/

/**
 * @brief Get thread information for the current thread.
 *
 * Masstree's `threadinfo::make` is not thread-safe and never releases created
 * instances, so this function creates one instance for each thread ID under a
 * lock and reuses it.
 *
 * @return Thread information for the current thread.
 */
inline auto
GetThreadInfo()  //
    -> threadinfo*
{
  const auto id = thread::IDManager::GetThreadID();
  auto*& ti = thread_infos.at(id);
  if (!ti) {
    const std::lock_guard guard{mtx};
    ti = threadinfo::make(threadinfo::TI_PROCESS, static_cast<int32_t>(id));
  }
  return ti;
}

/**
 * @brief Advance the global epoch for reclaiming retired memory.
 *
 * This function updates the active epoch with the minimum one of threads, so
 * memory retired before it can be released safely.
 */
inline void
AdvanceEpoch()
{
  const std::lock_guard guard{mtx};
  globalepoch.store(globalepoch.load() + 2);  // the same step as Masstree's mtd
  active_epoch.store(threadinfo::min_active_epoch());
}

}  // namespace masstree_beta

/*############################################################################*
 * Class definition
 *############################################################################*/

/**
 * @brief A wrapper class of Masstree.
 *
 * @tparam Key A class of keys.
 * @tparam Payload A class of payloads.
 * @tparam Comp A comparator class for keys (unused).
 */
template <class Key, class Payload, class Comp = std::less<Key>>
class MasstreeBetaWrapper
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Query = query<row_type>;
  using Table = Masstree::default_table;
  using Str = lcdf::Str;
  using Json = lcdf::Json;
  using ScanKey = std::optional<std::tuple<Key, size_t, bool>>;
  using ScanRecord = std::pair<std::string, Payload>;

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
  class Scanner;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct an empty index by the main thread.
   *
   */
  MasstreeBetaWrapper()
  {
    ti = masstree_beta::GetThreadInfo();
    table_.initialize(*ti);
  }

  MasstreeBetaWrapper(const MasstreeBetaWrapper&) = delete;
  MasstreeBetaWrapper(MasstreeBetaWrapper&&) = delete;

  auto operator=(const MasstreeBetaWrapper&) -> MasstreeBetaWrapper& = delete;
  auto operator=(MasstreeBetaWrapper&&) -> MasstreeBetaWrapper& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Destroy the index by the main thread.
   *
   */
  ~MasstreeBetaWrapper()
  {
    epoch_thread_.request_stop();
    epoch_thread_.join();
    table_.destroy(*ti);
  }

  /*##########################################################################*
   * Public utilities
   *##########################################################################*/

  /**
   * @brief Prepare thread information and enter an epoch.
   *
   */
  void
  SetUp()
  {
    ti = masstree_beta::GetThreadInfo();
    ti->rcu_start();
  }

  /**
   * @brief Leave the epoch of the current worker thread.
   *
   */
  void
  TearDown()
  {
    ti->rcu_stop();
  }

  /*##########################################################################*
   * Public read/write APIs
   *##########################################################################*/

  /**
   * @brief Read the payload of a given key.
   *
   * @param key A target key.
   * @param key_len The length of the key.
   * @param out A buffer for receiving the payload.
   * @retval true if the key exists.
   * @retval false otherwise.
   */
  auto
  Read(  //
      const Key& key,
      const size_t key_len,
      PayloadBuf* const out)  //
      -> bool
  {
    ti->rcu_quiesce();
    Str out_v{};
    const auto found = index_.run_get1(table_.table(), ToBinKey(key, key_len), 0, out_v, *ti);
    if (!found) return false;

    Payload payload;
    std::memcpy(&payload, out_v.s, sizeof(Payload));
    CopyToPayloadBuf(index::ByteSwap(payload), out);
    return true;
  }

  /**
   * @brief Perform a range scan with given keys.
   *
   * @param begin_key A begin key (scan from the head if empty).
   * @param end_key An end key (scan to the tail if empty).
   * @param limit The maximum number of records to be scanned.
   * @return An iterator of scanned records.
   */
  auto
  Scan(  //
      const ScanKey& begin_key = std::nullopt,
      const ScanKey& end_key = std::nullopt,
      const size_t limit = kNoLimit)
  {
    ti->rcu_quiesce();
    thread_local std::vector<ScanRecord> records{kScanSize};

    std::optional<std::string> e_key{};
    auto e_closed = false;
    if (end_key) {
      const auto& [key, key_len, closed] = *end_key;
      e_key.emplace(index::ConvertToBinaryData<Key, char>(key), key_len);
      e_closed = closed;
    }

    Str b_key{};
    auto b_closed = true;
    if (begin_key) {
      const auto& [key, key_len, closed] = *begin_key;
      b_key = ToBinKey(key, key_len);
      b_closed = closed;
    }

    const auto batch = std::min(limit, kScanSize);
    Scanner scanner{batch, &records};
    if (batch > 0) {
      table_.table().scan(b_key, b_closed, scanner, *ti);
    }
    return Iterator{&table_, &records, std::move(e_key), e_closed, batch, limit - batch};
  }

  /**
   * @brief Write a given key/payload pair blindly.
   *
   * @param key A target key.
   * @param key_len The length of the key.
   * @param payload A payload to be written.
   * @param pay_len The length of the payload (unused).
   * @param merger A function for merging payloads (unused).
   * @note This wrapper does not support merging payloads via `merger`.
   */
  void
  Write(  //
      const Key& key,
      const size_t key_len,
      const Payload& payload,
      [[maybe_unused]] const size_t pay_len,
      [[maybe_unused]] index::Merger<Payload, Payload> merger = nullptr)
  {
    ti->rcu_quiesce();
    index_.run_replace(table_.table(), ToBinKey(key, key_len), ToBinVal(payload), *ti);
  }

  /**
   * @brief Delete a given key and its payload.
   *
   * @param key A target key.
   * @param key_len The length of the key.
   * @param old A buffer for receiving a deleted payload.
   * @retval true if the key is deleted.
   * @retval false otherwise.
   * @note This wrapper outputs a dummy payload instead of a deleted one via
   * `old`.
   */
  auto
  Delete(  //
      const Key& key,
      const size_t key_len,
      PayloadBuf* const old = nullptr)  //
      -> bool
  {
    ti->rcu_quiesce();
    if (!index_.run_remove(table_.table(), ToBinKey(key, key_len), *ti)) return false;
    CopyDummyToPayloadBuf(old);
    return true;
  }

  /**
   * @retval 1st: The used size of this index in bytes.
   * @retval 2nd: The allocated size of this index in bytes.
   * @note Masstree-beta stores values in separate blocks with their timestamps
   * and offsets, which are included in the results as fully used.
   */
  auto
  MemoryUsage() const  //
      -> std::pair<size_t, size_t>
  {
    size_t total_used{};
    size_t total_alloc{};
    const auto& usage = MemoryUsageDetailed();
    for (const auto& usage_at : usage) {
      for (const auto& [used, allocated, _] : usage_at) {
        total_used += used;
        total_alloc += allocated;
      }
    }
    return {total_used, total_alloc};
  }

  /**
   * @return The memory usage of each level in each layer, consisting of used
   * bytes, allocated bytes, and the number of nodes.
   * @note Blocks of values are counted at the levels of their border nodes.
   */
  [[nodiscard]]
  auto
  MemoryUsageDetailed() const  //
      -> std::vector<std::vector<std::tuple<size_t, size_t, size_t>>>
  {
    std::vector<std::vector<std::tuple<size_t, size_t, size_t>>> usage{};
    usage.reserve(kMaxDepth);

    using params = Masstree::default_query_table_params;
    using base_node = Masstree::node_base<params>;
    using interior_node = Masstree::internode<params>;
    using border_node = Masstree::leaf<params>;

    auto* root = table_.table().root();
    std::vector<std::vector<std::pair<base_node*, int>>> layers{};
    layers.reserve(kMaxDepth);
    layers.emplace_back().emplace_back(root, 0);
    while (!layers.empty()) {
      auto& stack = layers.back();
      stack.reserve(kInitialHeight);
      while (!stack.empty()) {
        auto& [node, pos] = stack.back();
        auto* interior = std::bit_cast<interior_node*>(node);
        auto* border = std::bit_cast<border_node*>(node);
        if (!node->isleaf() && pos <= interior->size()) {
          auto* child = interior->child_[pos++];
          stack.emplace_back(child, 0);
          continue;
        }
        if (node->isleaf()) {
          const auto permutation = border->permutation();
          while (pos < border->size()) {
            const auto rec_pos = permutation[pos++];
            if (border->is_layer(rec_pos)) {
              root = border->lv_[rec_pos].layer();
              layers.emplace_back().emplace_back(root, 0);
              goto out;
            }
          }
        }

        const auto layer = layers.size() - 1;
        const auto level = node->isleaf() ? 0 : interior->height_;
        while (usage.size() <= layer) [[unlikely]] {
          usage.emplace_back();
          usage.back().reserve(kInitialHeight);
        }
        auto&& usage_at = usage[layer];
        while (usage_at.size() <= level) [[unlikely]] {
          usage_at.emplace_back();
        }
        auto& [used, allocated, node_cnt] = usage_at[level];

        if (node->isleaf()) {
          constexpr size_t kBaseSize = 50;
          const auto n = border->size();
          const auto permutation = border->permutation();
          used += kBaseSize + n * (1 + kPaySize);
          for (int32_t pos = 0; pos < n; ++pos) {
            const auto rec_pos = permutation[pos];
            if (border->is_layer(rec_pos)) {
              used += kPartKeySize;
            } else {
              const auto value_size = border->lv_[rec_pos].value()->size();
              used += border->get_key(rec_pos).length() + value_size;
              allocated += value_size;
            }
          }

          const auto& iksuf = border->iksuf_[0];
          allocated += sizeof(border_node) + iksuf.capacity();
          if (border->ksuf_) {
            allocated += border->ksuf_->capacity();
          }
        } else {
          constexpr size_t kBaseSize = 21;
          const auto n = interior->size();
          used += kBaseSize + n * kPartKeySize + (n + 1) * kPaySize;
          allocated += sizeof(interior_node);
        }
        ++node_cnt;

        stack.pop_back();
      }
      layers.pop_back();
    out:;
    }

    return usage;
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
     * @param table The wrapped table for subsequent scans.
     * @param records A buffer of scanned records.
     * @param e_key An end key (scan to the tail if empty).
     * @param e_closed A flag for including the end key.
     * @param batch The number of records requested by the last scan.
     * @param remain The remaining number of records to be scanned.
     */
    Iterator(  //
        Table* table,
        std::vector<ScanRecord>* records,
        std::optional<std::string> e_key,
        const bool e_closed,
        const size_t batch,
        const size_t remain) noexcept
        : table_{table}
        , records_{records}
        , e_key_{std::move(e_key)}
        , e_closed_{e_closed}
        , batch_{batch}
        , remain_{remain}
    {
    }

    constexpr Iterator(Iterator&&) = default;
    constexpr auto operator=(Iterator&&) -> Iterator& = default;

    // forbit copying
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
      while (true) {
        const size_t size = records_->size();
        if (pos_ < size) [[likely]] {
          if (!e_key_) return true;
          const auto& key = (*records_)[pos_].first;
          const auto& end_key = *e_key_;
          if (key < end_key || (e_closed_ && key == end_key)) return true;
          records_->clear();
          return false;
        }
        if (size < batch_ || remain_ == 0) return false;

        const auto key = records_->back().first;
        batch_ = std::min(remain_, kScanSize);
        remain_ -= batch_;
        Scanner scanner{batch_, records_};
        table_->table().scan(key, false, scanner, *ti);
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
      return {GetKey(), GetPayload()};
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
      return index::ConvertFromBinaryData<Key>((*records_)[pos_].first.data());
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

    /// @brief The wrapped table for subsequent scans.
    Table* table_{};

    /// @brief A buffer of scanned records.
    std::vector<ScanRecord>* records_{};

    /// @brief The position of the current record.
    size_t pos_{};

    /// @brief An end key (scan to the tail if empty).
    std::optional<std::string> e_key_{};

    /// @brief A flag for including the end key.
    bool e_closed_{};

    /// @brief The number of records requested by the last scan.
    size_t batch_{};

    /// @brief The remaining number of records to be scanned.
    size_t remain_{};
  };

  /**
   * @brief A class for receiving records from Masstree's scans.
   *
   */
  class Scanner
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    /**
     * @param scan_size The maximum number of records to be scanned.
     * @param records A buffer of scanned records.
     */
    Scanner(  //
        const size_t scan_size,
        std::vector<ScanRecord>* records) noexcept
        : num_remain_(scan_size)
        , records_(records)
    {
      records_->clear();
    }

    /*########################################################################*
     * Public utilities
     *########################################################################*/

    /**
     * @brief Do nothing for each visited leaf node.
     *
     */
    template <typename SS, typename K>
    void
    visit_leaf(  //
        [[maybe_unused]] const SS& ss,
        [[maybe_unused]] const K& k,
        [[maybe_unused]] const threadinfo& th) noexcept
    {
      // do nothing for single-version scanning
    }

    /**
     * @brief Store a scanned record.
     *
     * @param str The key of the record.
     * @param value The value of the record.
     * @param th Thread information (unused).
     * @retval true if Masstree should continue scanning.
     * @retval false otherwise.
     */
    auto
    visit_value(  //
        Str str,
        row_type* value,
        [[maybe_unused]] threadinfo& th)  //
        -> bool
    {
      if (row_is_marker(value)) [[unlikely]] {
        return true;
      }

      Payload payload{};
      memcpy(&payload, value->col(0).s, sizeof(Payload));
      payload = index::ByteSwap(payload);
      records_->emplace_back(std::string{str.s, static_cast<size_t>(str.len)}, payload);

      return --num_remain_ > 0;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The remaining number of records to be scanned.
    size_t num_remain_{};

    /// @brief A buffer of scanned records.
    std::vector<ScanRecord>* records_{};
  };

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The initial capacity for the levels of each layer.
  static constexpr uint32_t kInitialHeight = 8;

  /// @brief The maximum number of layers.
  static constexpr uint32_t kMaxDepth = kMaxVarLenSize / sizeof(uint64_t);

  /// @brief The size of each key slice in bytes.
  static constexpr size_t kPartKeySize = 8;

  /// @brief The size of each payload or child pointer in bytes.
  static constexpr size_t kPaySize = 8;

  /// @brief The maximum number of records read by each internal scan.
  static constexpr size_t kScanSize = 128;

  /// @brief A scan limit for reading all the records in a range.
  static constexpr size_t kNoLimit = std::numeric_limits<size_t>::max();

  /// @brief The interval for advancing the global epoch.
  static constexpr auto kEpochInterval = std::chrono::milliseconds{100};

  /*##########################################################################*
   * Internal utility functions
   *##########################################################################*/

  /**
   * @param key A source key.
   * @param key_len The length of the key.
   * @return The given key in Masstree's format.
   */
  static auto
  ToBinKey(  //
      const Key& key,
      const size_t key_len)  //
      -> Str
  {
    return Str{index::ConvertToBinaryData<Key, char>(key), static_cast<int>(key_len)};
  }

  /**
   * @param payload A source payload.
   * @return The given payload in Masstree's format.
   */
  static auto
  ToBinVal(                    //
      const Payload& payload)  //
      -> Str
  {
    thread_local Payload swapped{};
    swapped = index::ByteSwap(payload);
    return Str{std::bit_cast<char*>(&swapped), sizeof(Payload)};
  }

  /**
   * @brief Advance the global epoch regularly until a stop is requested.
   *
   * @param token A token for stopping this function.
   */
  void
  AdvanceEpochRegularly(  //
      const std::stop_token& token)
  {
    std::unique_lock lock{cv_mtx_};
    while (
        !cv_.wait_for(lock, token, kEpochInterval, [&token] { return token.stop_requested(); })) {
      masstree_beta::AdvanceEpoch();
    }
  }

  /*##########################################################################*
   * Internal static variables
   *##########################################################################*/

  /// @brief Thread information for Masstree.
  static thread_local inline threadinfo* ti{};

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A query interface for Masstree.
  Query index_{};

  /// @brief The wrapped table.
  Table table_{};

  /// @brief A mutex for waiting the next epoch.
  std::mutex cv_mtx_{};

  /// @brief A condition variable for stopping the epoch thread immediately.
  std::condition_variable_any cv_{};

  /// @brief A thread for advancing the global epoch.
  std::jthread epoch_thread_{
      [this](const std::stop_token& token) { AdvanceEpochRegularly(token); }};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_MASSTREE_BETA_WRAPPER_HPP_
