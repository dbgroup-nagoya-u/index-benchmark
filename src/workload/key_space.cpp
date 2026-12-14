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
#include <iostream>
#include <limits>
#include <memory>
#include <numbers>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// our libraries
#include <dbgroup/random/key_space.hpp>
#include <dbgroup/random/permutation.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/key_distribution.hpp"
#include "dbgroup/index_benchmark/workload/sosd.hpp"
#include "dbgroup/index_benchmark/workload/string_dataset.hpp"

namespace dbgroup::index_bench
{
/*############################################################################*
 * Constructors
 *############################################################################*/

template <>
KeySpace<UIntKey>::KeySpace(  //
    const size_t key_num,
    const KeyDistribution distribution,
    const KeyDistributionParams& params,
    const size_t seed,
    const size_t thread_num)
    : key_num_{key_num}
{
  switch (distribution) {
    case KeyDistribution::kSequential:
      break;
    case KeyDistribution::kUniform:
      keys_ = random::GenerateUniformKeys(key_num, seed, params.min, params.max, thread_num);
      break;
    case KeyDistribution::kNormal: {
      const std::array components{random::GaussianComponent{params.mean, params.stddev}};
      keys_ = random::GenerateGaussianMixtureKeys(key_num, seed, components, thread_num);
      break;
    }
    case KeyDistribution::kLogNormal: {
      // convert binary logarithms into natural ones
      constexpr double kLn2 = std::numbers::ln2;
      const auto mu = params.log2_mean * kLn2;
      const auto sigma = params.log2_stddev * kLn2;
      keys_ = random::GenerateLogNormalKeys(key_num, seed, mu, sigma, 1.0, thread_num);
      break;
    }
    case KeyDistribution::kGaussianMixture: {
      if (!params.components.empty()) {
        keys_ = random::GenerateGaussianMixtureKeys(  //
            key_num, seed, params.components, thread_num);
        break;
      }
      if (params.component_num == 0 || !(params.stddev_ratio > 0.0)) {
        throw std::invalid_argument{
            "Gaussian mixtures require positive numbers of components and stddev ratios."};
      }

      // spread components evenly over the 64-bit space
      constexpr double kKeyEnd = 0x1p64;
      const auto spacing = kKeyEnd / static_cast<double>(params.component_num);
      std::vector<random::GaussianComponent> components{};
      components.reserve(params.component_num);
      for (size_t i = 0; i < params.component_num; ++i) {
        const auto mean = (static_cast<double>(i) + 0.5) * spacing;
        components.emplace_back(mean, spacing * params.stddev_ratio);
      }
      keys_ = random::GenerateGaussianMixtureKeys(key_num, seed, components, thread_num);
      break;
    }
  }
}

template <>
KeySpace<StrKey>::KeySpace(  //
    const size_t key_num,
    const KeyDistribution distribution,
    [[maybe_unused]] const KeyDistributionParams& params,
    [[maybe_unused]] const size_t seed,
    [[maybe_unused]] const size_t thread_num)
    : key_num_{key_num}
{
  if (distribution != KeyDistribution::kSequential) {
    throw std::invalid_argument{"String keys support only the sequential distribution."};
  }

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
}

template <>
KeySpace<UIntKey>::KeySpace(  //
    const size_t key_num,
    const std::filesystem::path& dataset_path,
    const size_t key_size,
    const size_t seed,
    const size_t thread_num)
{
  auto keys = LoadSOSDKeys(dataset_path, key_size, thread_num);
  if (key_num >= keys.size()) {
    keys_ = std::move(keys);
  } else {
    // select keys randomly while keeping their order
    const random::Permutation<UIntKey> perm{0, keys.size() - 1, seed};
    keys_ = perm.SortedImages(key_num, thread_num);
    for (auto& key : keys_) {
      key = keys[key];
    }
  }
  key_num_ = keys_.size();
}

template <>
KeySpace<StrKey>::KeySpace(  //
    const size_t key_num,
    const std::filesystem::path& dataset_path,
    [[maybe_unused]] const size_t key_size,
    const size_t seed,
    const size_t thread_num)
{
  const auto& dataset = LoadStringKeys(dataset_path, kMaxVarLenSize);
  const auto& keys = dataset.strings;
  const auto copy = [&](const std::string_view key) {
    keys_.emplace_back(key.data(), key.size() + 1);  // with a null character
  };
  if (key_num >= keys.size()) {
    keys_.reserve(keys.size());
    std::for_each(keys.begin(), keys.end(), copy);
  } else {
    // select keys randomly while keeping their order
    const random::Permutation<size_t> perm{0, keys.size() - 1, seed};
    const auto& positions = perm.SortedImages(key_num, thread_num);
    keys_.reserve(key_num);
    for (const auto pos : positions) {
      copy(keys[pos]);
    }
  }
  key_num_ = keys_.size();
}

/*############################################################################*
 * Utility functions
 *############################################################################*/

template <class Key>
auto
CreateKeySpace(  //
    const YAML::Node& dataset,
    const size_t seed,
    const size_t thread_num)  //
    -> std::unique_ptr<KeySpace<Key>>
{
  const auto& src = dataset["src"];
  const auto& src_type = src["type"].as<std::string>();
  const auto is_file = src_type != "simulation";
  const auto& num = dataset["num"];
  const auto has_num = num && !num.IsNull();
  if (!has_num && !is_file) {
    throw std::runtime_error{"The dataset requires `dataset.num`."};
  }
  const auto key_num = has_num ? static_cast<size_t>(num.as<double>())  //
                               : std::numeric_limits<size_t>::max();

  std::unique_ptr<KeySpace<Key>> keys{};
  if (!is_file) {
    const auto& [distribution, params] = ParseKeyDistributionConfig(src);
    keys = std::make_unique<KeySpace<Key>>(key_num, distribution, params, seed, thread_num);
  } else {
    if (src["distribution"] || src["params"]) {
      throw std::runtime_error{"Key distributions are available only for simulated keys."};
    }
    const auto& path = src["path"].as<std::string>();
    if constexpr (std::is_same_v<Key, UIntKey>) {
      if (src_type != "sosd") {
        throw std::runtime_error{"Unknown source of integer keys: " + src_type};
      }
      const auto& key_type = src["key_type"];
      const auto key_size = key_type ? ParseSOSDKeyType(key_type.as<std::string>()) : 0;
      keys = std::make_unique<KeySpace<Key>>(key_num, path, key_size, seed, thread_num);
    } else {
      if (src_type != "text") {
        throw std::runtime_error{"Unknown source of string keys: " + src_type};
      }
      keys = std::make_unique<KeySpace<Key>>(key_num, path, 0, seed, thread_num);
    }
  }

  if (has_num && keys->Size() < key_num) {
    std::cerr << "WARNING: the dataset has only " << keys->Size() << " keys for `dataset.num` ("
              << key_num << ").\n";
  }
  return keys;
}

/*############################################################################*
 * Explicit instantiation definitions
 *############################################################################*/

template class KeySpace<UIntKey>;
template class KeySpace<StrKey>;

template auto CreateKeySpace<UIntKey>(const YAML::Node&,
                                      size_t,
                                      size_t) -> std::unique_ptr<KeySpace<UIntKey>>;
template auto CreateKeySpace<StrKey>(const YAML::Node&,
                                     size_t,
                                     size_t) -> std::unique_ptr<KeySpace<StrKey>>;

}  // namespace dbgroup::index_bench
