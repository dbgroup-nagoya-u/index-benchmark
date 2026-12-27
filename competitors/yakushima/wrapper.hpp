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

#ifndef INDEX_BENCHMARK_COMPETITORS_YAKUSHIMA_WRAPPER_HPP_
#define INDEX_BENCHMARK_COMPETITORS_YAKUSHIMA_WRAPPER_HPP_

// C++ standard libraries
#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#include <interior_node.h>
#include <kvs.h>
#include <link_or_value.h>
#include <scheme.h>
#include <tree_instance.h>

// our libraries
#include <dbgroup/index/utility.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"  // IWYU pragma: keep
#include "dbgroup/index_benchmark/wrappers/utility.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A wrapper class of yakushima.
 *
 * @tparam Key A class of keys.
 * @tparam Payload A class of payloads.
 * @tparam Comp A comparator class for keys (unused).
 */
template <class Key, class Payload, class Comp = std::less<Key>>
class YakushimaWrapper
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using status = yakushima::status;
  using Token = yakushima::Token;
  using ScanKey = std::optional<std::tuple<Key, size_t, bool>>;
  using ScanRecord = std::tuple<std::string, Payload*, size_t>;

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

  /**
   * @brief Initialize yakushima and create a storage.
   *
   * @throw std::runtime_error if the created storage is not found.
   */
  YakushimaWrapper()
  {
    yakushima::init();
    yakushima::create_storage(kTableName);
    // NOTE: keep the storage to avoid searching for it by name in every operation
    if (yakushima::find_storage(kTableName, &storage_) != status::OK) {
      throw std::runtime_error{"Yakushima cannot create a storage."};
    }
  }

  YakushimaWrapper(const YakushimaWrapper&) = delete;
  YakushimaWrapper(YakushimaWrapper&&) = delete;

  auto operator=(const YakushimaWrapper&) -> YakushimaWrapper& = delete;
  auto operator=(YakushimaWrapper&&) -> YakushimaWrapper& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Finalize yakushima.
   *
   */
  ~YakushimaWrapper()
  {  //
    yakushima::fin();
  }

  /*##########################################################################*
   * Public utilities
   *##########################################################################*/

  /**
   * @brief Enter a session for the current worker thread.
   *
   * @throw std::runtime_error if the number of sessions exceeds the maximum
   * (i.e., `YAKUSHIMA_MAX_PARALLEL_SESSIONS`).
   */
  void
  SetUp()
  {
    if (yakushima::enter(token_) != status::OK) {
      throw std::runtime_error{"Yakushima cannot assign a session to a new worker."};
    }
  }

  /**
   * @brief Leave the session of the current worker thread.
   *
   */
  void
  TearDown()
  {
    yakushima::leave(token_);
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
      [[maybe_unused]] const size_t key_len,
      PayloadBuf* const out)  //
      -> bool
  {
    // get a value/size pair
    const auto& bin_key = GetBinKey(key, key_len);
    std::pair<Payload*, size_t> ret{};
    const auto rc = yakushima::get(storage_, bin_key, ret);
    if (rc != status::OK) return false;

    // copy a gotten value if exist
    // NOTE: yakushima embeds values of 8 bytes or less into their pointers.
    CopyToPayloadBuf(std::bit_cast<Payload>(ret.first), out);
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
      const size_t limit = kNoLimit)  //
      -> Iterator
  {
    thread_local std::vector<ScanRecord> records{kScanSize};
    records.clear();

    std::string e_key;
    yakushima::scan_endpoint e_flg;
    std::tie(e_key, e_flg) = GetScanKey(end_key);
    const auto& [b_key, b_flg] = GetScanKey(begin_key);
    // NOTE: yakushima regards zero as no limit, so skip scanning explicitly
    const auto batch = std::min(limit, kScanSize);
    if (batch > 0) {
      yakushima::scan(storage_, b_key, b_flg, e_key, e_flg,  //
                      records, nullptr, batch);
    }

    return Iterator{storage_, &records, std::move(e_key), e_flg, batch, limit - batch};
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
      [[maybe_unused]] const size_t key_len,
      const Payload& payload,
      [[maybe_unused]] const size_t pay_len,
      [[maybe_unused]] index::Merger<Payload, Payload> merger = nullptr)
  {
    // put a key/value pair
    const auto& bin_key = GetBinKey(key, key_len);
    auto* value_v = const_cast<Payload*>(&payload);
    yakushima::put(token_, storage_, bin_key, value_v, false);
  }

  /**
   * @brief Insert a given key/payload pair if the key does not exist.
   *
   * @param key A target key.
   * @param key_len The length of the key.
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
    // put a key/value pair
    const auto& bin_key = GetBinKey(key, key_len);
    auto* value_v = const_cast<Payload*>(&payload);
    const auto rc = yakushima::put(token_, storage_, bin_key, value_v, true);
    if (rc == status::OK) return true;
    CopyDummyToPayloadBuf(old);
    return false;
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
      [[maybe_unused]] const size_t key_len,
      PayloadBuf* const old = nullptr)  //
      -> bool
  {
    const auto& bin_key = GetBinKey(key, key_len);
    if (yakushima::remove(token_, storage_, bin_key) != status::OK) return false;
    CopyDummyToPayloadBuf(old);
    return true;
  }

  /**
   * @retval 1st: The used size of this index in bytes.
   * @retval 2nd: The allocated size of this index in bytes.
   * @note The used size of each node excludes its empty slots (i.e., key slices,
   * their lengths, and child pointers or records), and variable-length values and
   * key suffixes are regarded as fully used.
   */
  auto
  MemoryUsage()  //
      -> std::pair<size_t, size_t>
  {
    constexpr auto kKeySize =
        sizeof(yakushima::key_slice_type) + sizeof(yakushima::key_length_type);
    constexpr auto kInSlotSize = kKeySize + sizeof(std::uintptr_t);
    constexpr auto kInSlotNum = yakushima::interior_node::child_length;
    constexpr auto kBnSlotSize = kKeySize + sizeof(yakushima::link_or_value);
    constexpr auto kBnSlotNum = yakushima::key_slice_length;

    size_t total_used{};
    size_t total_alloc{};
    const auto& usage = yakushima::mem_usage(kTableName);
    for (const auto& layer : usage) {
      for (const auto& in : layer.in_stack) {
        const auto empty = in.in_count * kInSlotNum - in.in_used_child;
        total_used += in.in_allocated_mem - empty * kInSlotSize;
        total_alloc += in.in_allocated_mem;
      }
      const auto empty = layer.bn_count * kBnSlotNum - layer.bn_used_lv;
      total_used += layer.bn_allocated_mem - empty * kBnSlotSize;
      total_alloc += layer.bn_allocated_mem;
      const auto values = layer.vv_allocated_mem + layer.sv_allocated_mem;
      total_used += values;
      total_alloc += values;
    }
    return {total_used, total_alloc};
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
     * @param storage A storage to be scanned.
     * @param records A buffer of scanned records.
     * @param e_key An end key.
     * @param e_flg The type of the end key.
     * @param batch The number of records requested by the last scan.
     * @param remain The remaining number of records to be scanned.
     */
    constexpr Iterator(  //
        yakushima::tree_instance* storage,
        std::vector<ScanRecord>* records,
        std::string e_key,
        const yakushima::scan_endpoint e_flg,
        const size_t batch,
        const size_t remain) noexcept
        : storage_{storage}
        , records_{records}
        , e_key_{std::move(e_key)}
        , e_flg_{e_flg}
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
     * Public operators
     *########################################################################*/

    /**
     * @retval true if this iterator points to a record.
     * @retval false otherwise.
     */
    explicit
    operator bool()
    {
      while (true) {
        const auto size = records_->size();
        if (pos_ < size) [[likely]] {
          return true;  // records remain in this batch
        }
        if (size < batch_ || remain_ == 0) return false;  // the end of range-scan

        const auto key = std::move(std::get<0>(records_->back()));
        records_->clear();
        batch_ = std::min(remain_, kScanSize);
        remain_ -= batch_;
        yakushima::scan(storage_, key, yakushima::scan_endpoint::EXCLUSIVE,  //
                        e_key_, e_flg_, *records_, nullptr, batch_);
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
      return index::ConvertFromBinaryData<Key>(std::get<0>((*records_)[pos_]).c_str());
    }

    /**
     * @return The payload of the current record.
     */
    [[nodiscard]]
    auto
    GetPayload() const noexcept  //
        -> Payload
    {
      // NOTE: yakushima embeds values of 8 bytes or less into their pointers.
      return std::bit_cast<Payload>(std::get<1>((*records_)[pos_]));
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief A storage to be scanned.
    yakushima::tree_instance* storage_{};

    /// @brief A buffer of scanned records.
    std::vector<ScanRecord>* records_{};

    /// @brief The position of the current record.
    size_t pos_{};

    /// @brief An end key.
    std::string e_key_{};

    /// @brief The type of the end key.
    yakushima::scan_endpoint e_flg_{};

    /// @brief The number of records requested by the last scan.
    size_t batch_{};

    /// @brief The remaining number of records to be scanned.
    size_t remain_{};
  };

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The maximum number of records read by each internal scan.
  static constexpr size_t kScanSize = 128;

  /// @brief A scan limit for reading all the records in a range.
  static constexpr size_t kNoLimit = std::numeric_limits<size_t>::max();

  /// @brief The name of a storage for benchmarking.
  static constexpr const char* kTableName{"T"};

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param key A source key.
   * @param key_len The length of the key.
   * @return The given key in yakushima's format.
   */
  static auto
  GetBinKey(  //
      const Key& key,
      const size_t key_len) noexcept  //
      -> std::string_view
  {
    return std::string_view{index::ConvertToBinaryData<Key, char>(key), key_len};
  }

  /**
   * @param scan_key A source key with its length and closed flag.
   * @retval 1st: The given key in yakushima's format.
   * @retval 2nd: The type of the key.
   */
  static auto
  GetScanKey(                            //
      const ScanKey& scan_key) noexcept  //
      -> std::pair<std::string_view, yakushima::scan_endpoint>
  {
    std::string_view bin_key;
    yakushima::scan_endpoint flg;
    if (scan_key) {
      const auto& [key, key_len, closed] = *scan_key;
      bin_key = GetBinKey(key, key_len);
      flg = closed ? yakushima::scan_endpoint::INCLUSIVE : yakushima::scan_endpoint::EXCLUSIVE;
    } else {
      bin_key = {};
      flg = yakushima::scan_endpoint::INF;
    }
    return {bin_key, flg};
  }

  /*##########################################################################*
   * Internal static variables
   *##########################################################################*/

  /// @brief A session token for each worker thread.
  inline static thread_local Token token_{};

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A storage for benchmarking.
  yakushima::tree_instance* storage_{};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_YAKUSHIMA_WRAPPER_HPP_
