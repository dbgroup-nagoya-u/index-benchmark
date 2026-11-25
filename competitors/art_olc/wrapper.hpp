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
#include <cstddef>
#include <cstring>
#include <functional>
#include <type_traits>

// external libraries
#include <Key.h>
#include <Tree.h>

// external C++ libraries
#include <dbgroup/index/utility.hpp>

// local sources
#include "workload/key_space.hpp"
#include "wrappers/utility.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A wrapper class of ART with optimistic lock coupling.
 *
 * @tparam KeyT A class of keys.
 * @tparam Payload A class of payloads.
 * @tparam Comp A comparator class for keys (unused).
 */
template <class KeyT, class Payload, class Comp = std::less<Key>>
class ARTOLCWrapper
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Index = ::ART_OLC::Tree;
  using ThreadInfo_t = ::ART::ThreadInfo;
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
    auto&& ti = index_.getThreadInfo();
    const auto tid = index_.lookup(ToARTKey(key, key_len), ti);
    if (tid == 0) return false;
    CopyToPayloadBuf(static_cast<Payload>(tid), out);
    return true;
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
      const KeyT& key,
      const size_t key_len,
      const Payload& payload,
      [[maybe_unused]] const size_t pay_len,
      [[maybe_unused]] index::Merger<Payload, Payload> merger = nullptr)
  {
    auto&& ti = index_.getThreadInfo();
    index_.insert(ToARTKey(key, key_len), payload, ti);
  }

 private:
  /*##########################################################################*
   * Internal utility functions
   *##########################################################################*/

  /**
   * @brief Load the original key of a given tuple ID.
   *
   * @param tid A tuple ID (i.e., a key ID).
   * @param key A destination of the loaded key.
   */
  static void
  LoadKey(  //
      TID tid,
      ARTKey& key)
  {
    if constexpr (std::is_same_v<KeyT, StrKey>) {
      const auto& [src_key, key_len] = KeySpace<StrKey>::GetCurrent()->GetKey(tid);
      key.set(src_key, key_len);
    } else {
      key.setInt(tid);
    }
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

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The wrapped index.
  Index index_{LoadKey};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_ART_OLC_WRAPPER_HPP_
