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

#ifndef INDEX_BENCHMARK_COMPETITORS_B_TREE_OPTIQL_WRAPPER_HPP_
#define INDEX_BENCHMARK_COMPETITORS_B_TREE_OPTIQL_WRAPPER_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstring>
#include <functional>
#include <optional>
#include <tuple>

// external libraries
#include <indexes/BTreeOLC/BTreeOMCS.h>

// external C++ libraries
#include <dbgroup/index/utility.hpp>

// local sources
#include "common.hpp"  // IWYU pragma: keep
#include "wrappers/utility.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A wrapper class of B+-trees with OptiQL.
 *
 * @tparam Key A class of keys.
 * @tparam Payload A class of payloads.
 * @tparam Comp A comparator class for keys (unused).
 */
template <class Key, class Payload, class Comp = std::less<Key>>
class BTreeOptiQLWrapper
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Index = btreeolc::BTreeOMCS<Key, Payload>;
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

  BTreeOptiQLWrapper() = default;

  BTreeOptiQLWrapper(const BTreeOptiQLWrapper&) = delete;
  BTreeOptiQLWrapper(BTreeOptiQLWrapper&&) = delete;

  auto operator=(const BTreeOptiQLWrapper&) -> BTreeOptiQLWrapper& = delete;
  auto operator=(BTreeOptiQLWrapper&&) -> BTreeOptiQLWrapper& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~BTreeOptiQLWrapper() = default;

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
    Payload payload{};
    if (!index_.lookup(key, payload)) return false;
    CopyToPayloadBuf(payload, out);
    return true;
  }

  /**
   * @brief Perform a range scan from a given key.
   *
   * @param begin_key A begin key (scan from the head if empty).
   * @return An iterator of scanned records.
   */
  auto
  Scan(  //
      const ScanKey& begin_key = std::nullopt)
  {
    thread_local Payload payloads[kScanSize];

    auto&& key = (begin_key) ? std::get<0>(*begin_key) : Key{0};
    const auto size = index_.scan(key, kScanSize, payloads);
    return Iterator{&index_, key, payloads, size};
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
    if (index_.insert(key, payload)) return true;
    CopyDummyToPayloadBuf(old);
    return false;
  }

  /**
   * @brief Update the payload of an existing key.
   *
   * @param key A target key.
   * @param key_len The length of the key.
   * @param payload A new payload.
   * @param pay_len The length of the payload (unused).
   * @param old A buffer for receiving a previous payload.
   * @param merger A function for merging payloads (unused).
   * @retval true if the payload is updated.
   * @retval false otherwise.
   * @note This wrapper outputs a dummy payload instead of a previous one via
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
    if (!index_.remove(key)) return false;
    CopyDummyToPayloadBuf(old);
    return true;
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

    /**
     * @param index The wrapped index for subsequent scans.
     * @param begin_key The begin key of scanned records.
     * @param payloads A buffer of scanned payloads.
     * @param size The number of scanned payloads.
     */
    Iterator(  //
        Index* index,
        Key begin_key,
        Payload* payloads,
        size_t size)
        : index_{index}
        , key_{std::move(begin_key)}
        , payloads_{payloads}
        , size_{size}
    {
    }

    Iterator(const Iterator&) = delete;
    Iterator(Iterator&&) = delete;

    auto operator=(const Iterator&) -> Iterator& = delete;
    auto operator=(Iterator&&) -> Iterator& = delete;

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
        if (pos_ < size_) return true;        // records remain in this node
        if (size_ < kScanSize) return false;  // this node is the end of range-scan

        key_ = key_ + kScanSize;
        size_ = index_->scan(key_, kScanSize, payloads_);
        pos_ = 0;
      }
    }

    /**
     * @brief Advance this iterator.
     *
     */
    constexpr void
    operator++()
    {
      ++pos_;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The wrapped index for subsequent scans.
    Index* index_{nullptr};

    /// @brief The current begin key.
    Key key_{};

    /// @brief The scanned payloads.
    Payload* payloads_{nullptr};

    /// @brief The number of payloads.
    size_t size_{0};

    /// @brief The position of a current record.
    size_t pos_{0};
  };

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The number of records read by each internal scan.
  static constexpr size_t kScanSize = 1000;

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The wrapped index.
  Index index_{};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_B_TREE_OPTIQL_WRAPPER_HPP_
