/*
 * Copyright 2025 Database Group, Nagoya University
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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_KEY_SPACE_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_KEY_SPACE_HPP_

// C++ standard libraries
#include <cstddef>
#include <filesystem>
#include <optional>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

// our libraries
#include <dbgroup/random/permutation.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/var_len_data.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for holding sorted keys and a shuffled mapping to them.
 *
 * Integer keys are equal to their IDs, so this class does not store them. A
 * shuffled mapping is computed by a pseudo-random permutation instead of being
 * stored, and no permutation is used for an identity mapping.
 *
 * @tparam Key A class of keys.
 */
template <class Key>
class KeySpace
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  KeySpace() = default;

  /**
   * @brief Construct a key space with generated keys.
   *
   * @param key_num The number of keys.
   * @param rand_seed A seed for shuffling key IDs (not shuffled if empty).
   */
  KeySpace(  //
      size_t key_num,
      const std::optional<size_t>& rand_seed);

  /**
   * @brief Construct a key space with keys loaded from a dataset file.
   *
   * @param key_num The maximum number of keys.
   * @param rand_seed A seed for shuffling key IDs (not shuffled if empty).
   * @param dataset_path The path of a dataset file (one key per line).
   */
  KeySpace(  //
      size_t key_num,
      const std::optional<size_t>& rand_seed,
      const std::filesystem::path& dataset_path);

  KeySpace(KeySpace&&) = default;
  auto operator=(KeySpace&&) -> KeySpace& = default;

  // disable copying
  KeySpace(const KeySpace&) = delete;
  auto operator=(const KeySpace&) -> KeySpace& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~KeySpace() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return The number of keys.
   */
  [[nodiscard]]
  constexpr auto
  Size() const noexcept  //
      -> size_t
  {
    return key_num_;
  }

  /**
   * @param pos A position in the access order.
   * @return The key ID mapped from the given position.
   */
  [[nodiscard]]
  constexpr auto
  GetMappedPos(                   //
      size_t pos) const noexcept  //
      -> size_t
  {
    return perm_ ? (*perm_)(pos) : pos;
  }

  /**
   * @param pos A key ID.
   * @retval 1st: The key of the given ID.
   * @retval 2nd: The length of the key.
   */
  [[nodiscard]]
  constexpr auto
  GetKey(                         //
      size_t pos) const noexcept  //
      -> std::pair<Key, size_t>
  {
    if constexpr (std::is_same_v<Key, UIntKey>) {
      return {pos, sizeof(Key)};
    } else {
      auto [data, len] = keys_[pos].Get();
      // `StrKey` is non-const, but indexes never modify keys
      return {const_cast<char*>(data), len};  // NOLINT(cppcoreguidelines-pro-type-const-cast)
    }
  }

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @return Entries of all the keys (key, payload, and key length), where each
   * payload is its key ID.
   */
  [[nodiscard]]
  auto CreateEntries() const  //
      -> std::vector<std::tuple<Key, Payload, size_t>>;

 private:
  /*##########################################################################*
   * Internal APIs
   *##########################################################################*/

  /**
   * @brief Prepare a permutation from positions to key IDs if shuffled.
   *
   * @param key_num The number of keys.
   * @param rand_seed A seed for shuffling key IDs (not shuffled if empty).
   */
  void PreparePermutation(  //
      size_t key_num,
      const std::optional<size_t>& rand_seed);

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(  //
      std::is_same_v<Key, UIntKey> || std::is_same_v<Key, StrKey>,
      "We assume unsigned long or binary data as keys.");

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The number of keys.
  size_t key_num_{};

  /// @brief Sorted variable-length keys (empty for integer keys).
  std::vector<VarLenData> keys_{};

  /// @brief A permutation from positions to key IDs (empty if not shuffled).
  std::optional<::dbgroup::random::Permutation<size_t>> perm_{};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_KEY_SPACE_HPP_
