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
#include <memory>
#include <type_traits>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/key_distribution.hpp"
#include "dbgroup/index_benchmark/workload/var_len_data.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for holding sorted keys.
 *
 * Sequential integer keys are equal to their IDs, so this class does not store
 * them. Integer keys of the other distributions are stored in ascending order,
 * so an ID represents the rank of a key.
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
   * @param distribution The distribution of keys (only sequential ones for
   * string keys).
   * @param params The parameters of the distribution.
   * @param seed A random seed for generating keys.
   * @param thread_num The number of threads for generating keys.
   * @throw std::invalid_argument if a distribution other than sequential one
   * is given for string keys, or the parameters are invalid.
   * @throw std::runtime_error if the distribution cannot provide `key_num`
   * unique keys.
   */
  explicit KeySpace(  //
      size_t key_num,
      KeyDistribution distribution = KeyDistribution::kSequential,
      const KeyDistributionParams& params = {},
      size_t seed = 0,
      size_t thread_num = 1);

  /**
   * @brief Construct a key space with keys loaded from a dataset file.
   *
   * Integer keys are loaded from an SOSD dataset (see `LoadSOSDKeys`), and
   * string keys are loaded from a text dataset (see `LoadStringKeys`). If the
   * dataset has more than `key_num` keys, this constructor selects `key_num`
   * keys randomly with `seed`.
   *
   * @param key_num The maximum number of keys.
   * @param dataset_path The path of a dataset file.
   * @param key_size The size of integer keys in bytes, or zero to use the
   * default one (ignored for string keys).
   * @param seed A random seed for selecting keys.
   * @param thread_num The number of threads for loading or selecting keys.
   * @throw std::invalid_argument if `key_size` is invalid.
   * @throw std::runtime_error if the dataset is invalid.
   */
  KeySpace(  //
      size_t key_num,
      const std::filesystem::path& dataset_path,
      size_t key_size = 0,
      size_t seed = 0,
      size_t thread_num = 1);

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
      return {keys_.empty() ? pos : keys_[pos], sizeof(Key)};
    } else {
      auto [data, len] = keys_[pos].Get();
      // `StrKey` is non-const, but indexes never modify keys
      return {const_cast<char*>(data), len};  // NOLINT(cppcoreguidelines-pro-type-const-cast)
    }
  }

 private:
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

  /// @brief Sorted keys (empty for sequential integer keys).
  std::vector<std::conditional_t<std::is_same_v<Key, UIntKey>, UIntKey, VarLenData>> keys_{};
};

/*############################################################################*
 * Utility functions
 *############################################################################*/

/**
 * @brief Create a key space according to a dataset configuration.
 *
 * `src.type` selects simulated keys (`simulation`) or a dataset file (`sosd`
 * for integer keys and `text` for string keys). `num` is optional only for
 * dataset files, all of whose keys are used if it is omitted.
 *
 * @tparam Key A class of keys.
 * @param dataset The `dataset` node of a workload configuration.
 * @param seed A random seed for generating or selecting keys.
 * @param thread_num The number of threads for generating or loading keys.
 * @return The created key space.
 * @throw std::exception if the configuration or the dataset is invalid.
 * @note This function warns if the dataset has fewer keys than `num`.
 */
template <class Key>
auto CreateKeySpace(  //
    const YAML::Node& dataset,
    size_t seed,
    size_t thread_num)  //
    -> std::unique_ptr<KeySpace<Key>>;

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_KEY_SPACE_HPP_
