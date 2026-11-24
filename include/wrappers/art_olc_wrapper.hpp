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

#ifndef INDEX_BENCHMARK_INDEXES_ART_OLC_WRAPPER_HPP
#define INDEX_BENCHMARK_INDEXES_ART_OLC_WRAPPER_HPP

// C++ standard libraries
#include <cstddef>
#include <cstring>
#include <functional>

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

  /*############################################################################*
   * Public static variables
   *############################################################################*/
  // NOLINTBEGIN

  /// @brief Declare global key space for accessing the original keys.
  static inline KeySpace<StrKey>* key_space{};

  // NOLINTEND
 private:
  /*##########################################################################*
   * Internal utility functions
   *##########################################################################*/

  static void
  LoadKey(  //
      TID tid,
      ARTKey& key)
  {
    if constexpr (std::is_same_v<KeyT, StrKey>) {
      const auto& [src_key, key_len] = key_space->GetKey(tid);
      key.set(src_key, key_len);
    } else {
      key.setInt(tid);
    }
  }

  static auto
  ToARTKey(  //
      const KeyT& key,
      const size_t key_len)  //
      -> ARTKey
  {
    ARTKey ret{};
    ret.set(index::ConvertToBinaryData<KeyT, char>(key), key_len);
    return ret;
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  Index index_{LoadKey};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_INDEXES_ART_OLC_WRAPPER_HPP
