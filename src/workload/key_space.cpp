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
#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <numbers>
#include <stdexcept>
#include <string>
#include <vector>

// our libraries
#include <dbgroup/random/key_space.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/key_distribution.hpp"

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
KeySpace<StrKey>::KeySpace(  //
    const size_t key_num,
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
}

/*############################################################################*
 * Explicit instantiation definitions
 *############################################################################*/

template class KeySpace<UIntKey>;
template class KeySpace<StrKey>;

}  // namespace dbgroup::index_bench
