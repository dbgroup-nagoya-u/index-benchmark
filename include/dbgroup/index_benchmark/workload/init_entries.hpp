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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_INIT_ENTRIES_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_INIT_ENTRIES_HPP_

// C++ standard libraries
#include <cstddef>
#include <optional>
#include <tuple>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// our libraries
#include <dbgroup/random/permutation.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/key_space.hpp"

namespace dbgroup::index_bench
{
/**
 * @param workload A workload configuration.
 * @param key_num The number of keys in a key space.
 * @return `initialization.num` (`key_num` for `all`), or zero if the workload
 * has no `initialization` section.
 * @throw YAML::Exception if `initialization.num` is neither a number nor `all`.
 */
inline auto
ParseInitNum(  //
    const YAML::Node& workload,
    const size_t key_num)  //
    -> size_t
{
  const auto& init = workload["initialization"];
  if (!init) return 0;
  const auto& num = init["num"];
  if (num.IsScalar() && num.Scalar() == "all") return key_num;
  return static_cast<size_t>(num.as<double>());
}

/**
 * @brief Create initial entries of records whose IDs are in [0, `rec_num`).
 *
 * Each record ID is mapped to a key position by a permutation if given, and
 * entries are sorted by keys because bulkloading requires sorted entries.
 *
 * @tparam Key A class of keys.
 * @param keys A key space.
 * @param rec_num The number of initial records.
 * @param perm A permutation from record IDs to key positions (if any).
 * @param thread_num The number of threads for listing positions.
 * @return Initial entries (key, payload, and key length), where each payload
 * is the key position.
 */
template <class Key>
auto
CreateInitEntries(  //
    const KeySpace<Key>& keys,
    const size_t rec_num,
    const std::optional<::dbgroup::random::Permutation<size_t>>& perm,
    const size_t thread_num)  //
    -> std::vector<std::tuple<Key, Payload, size_t>>
{
  std::vector<std::tuple<Key, Payload, size_t>> entries{};
  entries.reserve(rec_num);
  const auto add_entry = [&](const size_t pos) {
    const auto& [key, key_len] = keys.GetKey(pos);
    entries.emplace_back(key, pos, key_len);
  };

  if (perm) {
    // list permuted positions in ascending order
    for (const auto pos : perm->SortedImages(rec_num, thread_num)) {
      add_entry(pos);
    }
  } else {
    for (size_t pos = 0; pos < rec_num; ++pos) {
      add_entry(pos);
    }
  }
  return entries;
}

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_INIT_ENTRIES_HPP_
