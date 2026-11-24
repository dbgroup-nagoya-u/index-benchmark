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

  ~BTreeOptiQLWrapper() = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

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

  class Iterator
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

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

    constexpr void
    operator++()
    {
      ++pos_;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief A pointer to a BwTree for sibling scanning.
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

  static constexpr size_t kScanSize = 1000;

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  Index index_{};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_B_TREE_OPTIQL_WRAPPER_HPP_
