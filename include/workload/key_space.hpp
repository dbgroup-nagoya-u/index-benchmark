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

#ifndef INDEX_BENCHMARK_WORKLOAD_KEY_SPACE_HPP_
#define INDEX_BENCHMARK_WORKLOAD_KEY_SPACE_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

// local sources
#include "common.hpp"
#include "workload/var_len_data.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for holding sorted keys and a shuffled mapping to them.
 *
 * @tparam Key A class of keys.
 */
template <class Key>
class KeySpace
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  /// @brief A class of stored keys.
  using Data = std::conditional_t<std::is_same_v<Key, UIntKey>, UIntKey, VarLenData>;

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

  KeySpace(KeySpace&&) noexcept = default;
  auto operator=(KeySpace&&) noexcept -> KeySpace& = default;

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
   * @return The most recently constructed key space (nullptr if not exist).
   * @note Some competitors use this to load original keys from their IDs.
   */
  [[nodiscard]]
  static auto
  GetCurrent() noexcept  //
      -> const KeySpace*
  {
    return current;
  }

  /**
   * @return The number of keys.
   */
  [[nodiscard]]
  constexpr auto
  Size() const noexcept  //
      -> size_t
  {
    return keys_.size();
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
    return mapping_[pos];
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
    const auto& key = keys_[pos];
    if constexpr (std::is_same_v<Key, UIntKey>) {
      return {key, sizeof(Key)};
    } else {
      auto [data, len] = key.Get();
      return {const_cast<char*>(data), len};
    }
  }

 private:
  /*##########################################################################*
   * Internal APIs
   *##########################################################################*/

  /**
   * @brief Prepare a mapping from positions to key IDs.
   *
   * @param key_num The number of keys.
   * @param rand_seed A seed for shuffling key IDs (not shuffled if empty).
   */
  void PrepareMapping(  //
      size_t key_num,
      const std::optional<size_t>& rand_seed);

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(  //
      std::is_same_v<Key, UIntKey> || std::is_same_v<Key, StrKey>,
      "We assume unsigned long or binary data as keys.");

  /*##########################################################################*
   * Internal static variables
   *##########################################################################*/

  /// @brief The most recently constructed key space.
  static inline const KeySpace* current{};

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief Sorted keys.
  std::vector<Data> keys_{};

  /// @brief Mapping IDs for referencing actual keys.
  std::vector<uint32_t> mapping_{};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_WORKLOAD_KEY_SPACE_HPP_
