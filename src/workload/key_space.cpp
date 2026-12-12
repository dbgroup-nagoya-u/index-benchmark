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

// the corresponding header
#include "dbgroup/index_benchmark/workload/key_space.hpp"

// C++ standard libraries
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <numeric>
#include <optional>
#include <random>
#include <string>
#include <tuple>
#include <vector>

// local sources
#include "dbgroup/index_benchmark/common.hpp"

namespace dbgroup::index_bench
{
/*############################################################################*
 * Constructors
 *############################################################################*/

template <>
KeySpace<UIntKey>::KeySpace(  //
    const size_t key_num,
    const std::optional<size_t>& rand_seed)
    : key_num_{key_num}
{
  PrepareMapping(key_num, rand_seed);
}

template <>
KeySpace<StrKey>::KeySpace(  //
    const size_t key_num,
    const std::optional<size_t>& rand_seed)
    : key_num_{key_num}
{
  constexpr uint32_t kRepNum = (kMaxVarLenSize - 1) / 10;
  constexpr uint32_t kRepWNull = kRepNum + 1;

  std::array<char, kMaxVarLenSize> src{};
  keys_.reserve(key_num);
  for (uint32_t len = 0; true;) {
    auto& ch = src[len++];
    if (ch == 0) {
      ch = '0';
    } else if (++ch > '9') {
      len -= kRepWNull;
      continue;
    }
    for (uint32_t i = 1; i < kRepNum; ++i) {
      src[len++] = ch;
    }
    src[len] = 0;
    keys_.emplace_back(&src, len + 1);

    if (keys_.size() >= key_num) break;
    if (len >= kMaxVarLenSize - kRepWNull) {
      len -= kRepNum;
    }
  }

  PrepareMapping(key_num, rand_seed);
}

template <>
KeySpace<StrKey>::KeySpace(  //
    const size_t key_num,
    const std::optional<size_t>& rand_seed,
    const std::filesystem::path& dataset_path)
{
  std::ifstream ifs{dataset_path};
  std::string line{};
  keys_.reserve(key_num);
  for (size_t i = 0; i < key_num && std::getline(ifs, line); ++i) {
    const auto len = line.size() + 1;
    keys_.emplace_back(line.c_str(), len);
  }

  key_num_ = keys_.size();
  PrepareMapping(key_num_, rand_seed);
}

/*############################################################################*
 * Public APIs
 *############################################################################*/

template <class Key>
auto
KeySpace<Key>::CreateEntries() const  //
    -> std::vector<std::tuple<Key, Payload, size_t>>
{
  std::vector<std::tuple<Key, Payload, size_t>> entries{};
  entries.reserve(key_num_);
  for (size_t id = 0; id < key_num_; ++id) {
    const auto& [key, key_len] = GetKey(id);
    entries.emplace_back(key, id, key_len);
  }
  return entries;
}

/*############################################################################*
 * Internal APIs
 *############################################################################*/

template <class Key>
void
KeySpace<Key>::PrepareMapping(  //
    const size_t key_num,
    const std::optional<size_t>& rand_seed)
{
  // positions are used as key IDs if not shuffled
  if (!rand_seed) return;

  mapping_.resize(key_num);
  std::iota(mapping_.begin(), mapping_.end(), 0U);
  std::mt19937_64 rand_eng{*rand_seed};
  std::shuffle(mapping_.begin(), mapping_.end(), rand_eng);
}

/*############################################################################*
 * Explicit instantiation definitions
 *############################################################################*/

template class KeySpace<UIntKey>;
template class KeySpace<StrKey>;

}  // namespace dbgroup::index_bench
