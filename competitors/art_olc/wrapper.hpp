/*
 * Copyright 2023 Database Group, Nagoya University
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

#ifndef INDEX_BENCHMARK_COMPETITORS_ART_OLC_WRAPPER_HPP_
#define INDEX_BENCHMARK_COMPETITORS_ART_OLC_WRAPPER_HPP_

// C++ standard libraries
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <new>
#include <type_traits>

// external libraries
#include <Key.h>
#include <Tree.h>

// our libraries
#include <dbgroup/index/utility.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/wrappers/utility.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A wrapper class of ART with optimistic lock coupling.
 *
 * ART-OLC stores only tuple IDs (TIDs) in its leaves and assumes that original
 * keys can be loaded from TIDs. This wrapper uses the address of a record that
 * holds a key and its payload as a TID. Records are immutable, and writes replace
 * them under node locks of ART-OLC (i.e., out-of-place updates), as other
 * indexes update payloads under their locks. ART-OLC is patched to release
 * replaced records via its epoch-based GC (see `art_olc.patch`).
 *
 * @tparam KeyT A class of keys.
 * @tparam Payload A class of payloads.
 * @tparam Comp A comparator class for keys (unused).
 */
template <class KeyT, class Payload, class Comp = std::less<KeyT>>
class ARTOLCWrapper
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Index = ::ART_OLC::Tree;
  using ARTKey = ::Key;  // ART's key type

 public:
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  /// @brief A class of keys.
  using KeyType = KeyT;

  /// @brief A class of payloads.
  using PayloadType = Payload;

  /// @brief A buffer for receiving payloads from this index.
  using PayloadBuf = ::dbgroup::index_bench::PayloadBuf<Payload>;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  ARTOLCWrapper() = default;

  ARTOLCWrapper(const ARTOLCWrapper&) = delete;
  ARTOLCWrapper(ARTOLCWrapper&&) = delete;

  auto operator=(const ARTOLCWrapper&) -> ARTOLCWrapper& = delete;
  auto operator=(ARTOLCWrapper&&) -> ARTOLCWrapper& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~ARTOLCWrapper() = default;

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
      const KeyT& key,
      const size_t key_len,
      PayloadBuf* const out)  //
      -> bool
  {
    // NOTE: `ti` keeps the epoch entered by `lookup` until its destruction, so
    // the found record is not released while copying its payload.
    auto&& ti = index_.getThreadInfo();
    const auto tid = index_.lookup(ToARTKey(key, key_len), ti);
    if (tid == 0) return false;
    CopyToPayloadBuf(ToRecord(tid)->payload, out);
    return true;
  }

  /**
   * @brief Write a given key/payload pair blindly.
   *
   * This function always creates a new record and inserts it into ART-OLC,
   * which replaces an existing record of the same key under a node lock.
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
      const KeyT& key,
      const size_t key_len,
      const Payload& payload,
      [[maybe_unused]] const size_t pay_len,
      [[maybe_unused]] index::Merger<Payload, Payload> merger = nullptr)
  {
    auto&& ti = index_.getThreadInfo();
    const auto& art_key = ToARTKey(key, key_len);
    auto* rec = CreateRecord(art_key, payload);
    index_.insert(art_key, std::bit_cast<TID>(rec), ti);
  }

 private:
  /*##########################################################################*
   * Internal types
   *##########################################################################*/

  /**
   * @brief A record referred by ART's leaves, followed by key bytes.
   *
   */
  struct Record {
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    /**
     * @param payload An initial payload.
     * @param len The length of a key.
     */
    Record(  //
        const Payload& payload,
        const uint32_t len) noexcept
        : payload{payload}
        , key_len{len}
    {
    }

    Record(const Record&) = delete;
    Record(Record&&) = delete;

    auto operator=(const Record&) -> Record& = delete;
    auto operator=(Record&&) -> Record& = delete;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    ~Record() = default;

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @return The address of key bytes following this record.
     */
    [[nodiscard]]
    auto
    GetKey() const noexcept  //
        -> char*
    {
      return std::bit_cast<char*>(this + 1);
    }

    /*########################################################################*
     * Public member variables
     *########################################################################*/

    /// @brief The payload.
    const Payload payload;

    /// @brief The length of a key.
    uint32_t key_len;
  };

  /*##########################################################################*
   * Internal utility functions
   *##########################################################################*/

  /**
   * @param tid A tuple ID (i.e., the address of a record).
   * @return The record of the given tuple ID.
   */
  static auto
  ToRecord(                    //
      const TID tid) noexcept  //
      -> Record*
  {
    return std::bit_cast<Record*>(tid);
  }

  /**
   * @brief Load the original key of a given tuple ID.
   *
   * @param tid A tuple ID (i.e., the address of a record).
   * @param key A destination of the loaded key.
   */
  static void
  LoadKey(  //
      TID tid,
      ARTKey& key)
  {
    const auto* rec = ToRecord(tid);
    key.set(rec->GetKey(), rec->key_len);
  }

  /**
   * @param key A source key.
   * @param key_len The length of the key.
   * @return The given key in ART's format.
   */
  static auto
  ToARTKey(  //
      const KeyT& key,
      const size_t key_len)  //
      -> ARTKey
  {
    // use the fixed length for non-pointer keys to avoid out-of-bounds reads
    const auto len = std::is_pointer_v<KeyT> ? key_len : sizeof(KeyT);
    ARTKey ret{};
    ret.set(index::ConvertToBinaryData<KeyT, char>(key), len);
    return ret;
  }

  /**
   * @brief Create a record by `operator new`.
   *
   * @param key A key in ART's format.
   * @param payload A payload.
   * @return The created record.
   * @note The patched ART-OLC releases records by `operator delete`.
   */
  static auto
  CreateRecord(  //
      const ARTKey& key,
      const Payload& payload)  //
      -> Record*
  {
    const auto key_len = key.getKeyLen();
    auto* rec = new (::operator new(sizeof(Record) + key_len)) Record{payload, key_len};
    std::memcpy(rec->GetKey(), &key[0], key_len);
    return rec;
  }

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(  //
      __STDCPP_DEFAULT_NEW_ALIGNMENT__ >= alignof(Record),
      "`operator new` must align records.");

  static_assert(  //
      std::is_trivially_destructible_v<Record>,
      "ART-OLC releases records without calling their destructors.");

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The wrapped index.
  Index index_{LoadKey};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_ART_OLC_WRAPPER_HPP_
