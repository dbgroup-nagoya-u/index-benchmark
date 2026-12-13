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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <tuple>
#include <vector>

// our libraries
#include <dbgroup/random/permutation.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/key_space.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief Create initial entries of records whose IDs are in [0, `rec_num`).
 *
 * Each record ID is mapped to a key position by a permutation if given, and
 * entries are sorted by keys because bulkloading requires sorted entries.
 *
 * @tparam Key A class of keys.
 * @param keys A key space.
 * @param rec_num The number of initial records.
 * @param pos_num The number of positions that the permutation covers.
 * @param perm A permutation from record IDs to key positions (if any).
 * @return Initial entries (key, payload, and key length), where each payload
 * is the key position.
 */
template <class Key>
auto
CreateInitEntries(  //
    const KeySpace<Key>& keys,
    const size_t rec_num,
    const size_t pos_num,
    const std::optional<::dbgroup::random::Permutation<size_t>>& perm)  //
    -> std::vector<std::tuple<Key, Payload, size_t>>
{
  std::vector<std::tuple<Key, Payload, size_t>> entries{};
  entries.reserve(rec_num);
  const auto add_entry = [&](const size_t pos) {
    const auto& [key, key_len] = keys.GetKey(pos);
    entries.emplace_back(key, pos, key_len);
  };
  if (!perm || rec_num == pos_num) {
    // a permutation over all the records maps their IDs to all the positions
    for (size_t pos = 0; pos < rec_num; ++pos) {
      add_entry(pos);
    }
  } else {
    // mark scattered positions to list them in ascending order
    constexpr size_t kWordBits = std::numeric_limits<uint64_t>::digits;
    std::vector<uint64_t> bitmap((pos_num + kWordBits - 1) / kWordBits);
    for (size_t id = 0; id < rec_num; ++id) {
      const auto pos = (*perm)(id);
      bitmap[pos / kWordBits] |= uint64_t{1} << (pos % kWordBits);
    }
    for (size_t i = 0; i < bitmap.size(); ++i) {
      for (auto word = bitmap[i]; word != 0; word &= word - 1) {
        add_entry(i * kWordBits + static_cast<size_t>(std::countr_zero(word)));
      }
    }
  }
  return entries;
}

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_INIT_ENTRIES_HPP_
