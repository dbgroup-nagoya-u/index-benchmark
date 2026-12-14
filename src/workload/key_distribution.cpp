/*
 * Copyright 2026 Database Group, Nagoya University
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
#include "dbgroup/index_benchmark/workload/key_distribution.hpp"

// C++ standard libraries
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// our libraries
#include <dbgroup/random/key_space.hpp>

namespace dbgroup::index_bench
{
namespace
{
/*############################################################################*
 * Internal utilities
 *############################################################################*/

/**
 * @param node A YAML node of a key (an unsigned integer such as
 * `0xFFFFFFFFFFFFFFFF`, or a real number such as `1e12`).
 * @param name The name of the parameter for error messages.
 * @return The given key.
 * @throw std::runtime_error if the node is not a key in [0, 2^64).
 */
auto
ParseKeyParam(  //
    const YAML::Node& node,
    const std::string& name)  //
    -> uint64_t
{
  uint64_t key{};
  if (YAML::convert<uint64_t>::decode(node, key)) return key;

  constexpr double kKeyEnd = 0x1p64;
  double val{};
  if (!YAML::convert<double>::decode(node, val) || !std::isfinite(val) || val < 0.0
      || val >= kKeyEnd) {
    throw std::runtime_error{"A key distribution parameter must be in [0, 2^64): " + name};
  }
  return static_cast<uint64_t>(val);
}

/**
 * @param node A YAML node of a sequence of Gaussian components, each of which
 * has `mean`, `stddev`, and optional `weight` (one by default).
 * @return The given components.
 * @throw std::runtime_error if the node is not a non-empty sequence of such
 * components.
 */
auto
ParseGaussianComponents(     //
    const YAML::Node& node)  //
    -> std::vector<::dbgroup::random::GaussianComponent>
{
  if (!node.IsSequence() || node.size() == 0) {
    throw std::runtime_error{"Components of a mixture must be a non-empty sequence."};
  }

  std::vector<::dbgroup::random::GaussianComponent> components{};
  components.reserve(node.size());
  for (const auto& comp : node) {
    if (!comp.IsMap() || !comp["mean"] || !comp["stddev"]) {
      throw std::runtime_error{"Each component of a mixture requires mean and stddev."};
    }
    for (const auto& entry : comp) {
      const auto& name = entry.first.as<std::string>();
      if (name != "mean" && name != "stddev" && name != "weight") {
        throw std::runtime_error{"Unknown parameter of a mixture component: " + name};
      }
    }
    const auto weight = comp["weight"] ? comp["weight"].as<double>() : 1.0;
    components.emplace_back(comp["mean"].as<double>(), comp["stddev"].as<double>(), weight);
  }
  return components;
}

/**
 * @param node A YAML node of key distribution parameters (if any).
 * @param distribution The distribution of keys.
 * @return The given parameters with defaults for omitted ones.
 * @throw std::runtime_error if the node has parameters that the distribution
 * does not accept.
 */
auto
ParseKeyDistributionParams(  //
    const YAML::Node& node,
    const KeyDistribution distribution)  //
    -> KeyDistributionParams
{
  KeyDistributionParams params{};
  if (!node || node.IsNull()) return params;
  if (!node.IsMap()) {
    throw std::runtime_error{"Key distribution parameters must be a map."};
  }

  for (const auto& entry : node) {
    const auto& name = entry.first.as<std::string>();
    const auto& val = entry.second;
    if (distribution == KeyDistribution::kUniform && name == "min") {
      params.min = ParseKeyParam(val, name);
    } else if (distribution == KeyDistribution::kUniform && name == "max") {
      params.max = ParseKeyParam(val, name);
    } else if (distribution == KeyDistribution::kNormal && name == "mean") {
      params.mean = val.as<double>();
    } else if (distribution == KeyDistribution::kNormal && name == "stddev") {
      params.stddev = val.as<double>();
    } else if (distribution == KeyDistribution::kLogNormal && name == "log2_mean") {
      params.log2_mean = val.as<double>();
    } else if (distribution == KeyDistribution::kLogNormal && name == "log2_stddev") {
      params.log2_stddev = val.as<double>();
    } else if (distribution == KeyDistribution::kGaussianMixture && name == "count") {
      params.component_num = val.as<size_t>();
    } else if (distribution == KeyDistribution::kGaussianMixture && name == "stddev_ratio") {
      params.stddev_ratio = val.as<double>();
    } else if (distribution == KeyDistribution::kGaussianMixture && name == "components") {
      params.components = ParseGaussianComponents(val);
    } else {
      throw std::runtime_error{"Unknown parameter of the key distribution: " + name};
    }
  }
  if (!params.components.empty() && (node["count"] || node["stddev_ratio"])) {
    throw std::runtime_error{"Specify either components or count/stddev_ratio of a mixture."};
  }
  return params;
}

}  // namespace

/*############################################################################*
 * Utility functions
 *############################################################################*/

auto
ParseKeyDistribution(             //
    const std::string_view name)  //
    -> std::optional<KeyDistribution>
{
  if (name == "sequential") return KeyDistribution::kSequential;
  if (name == "uniform") return KeyDistribution::kUniform;
  if (name == "normal") return KeyDistribution::kNormal;
  if (name == "lognormal") return KeyDistribution::kLogNormal;
  if (name == "gaussian_mixture") return KeyDistribution::kGaussianMixture;
  return std::nullopt;
}

auto
ParseKeyDistributionConfig(  //
    const YAML::Node& src)   //
    -> std::pair<KeyDistribution, KeyDistributionParams>
{
  // use sequential keys if a distribution is not specified
  const auto& name = src["distribution"] ? src["distribution"].as<std::string>() : "sequential";
  const auto distribution = ParseKeyDistribution(name);
  if (!distribution) {
    throw std::runtime_error{"Unknown key distribution: " + name};
  }
  return {*distribution, ParseKeyDistributionParams(src["params"], *distribution)};
}

}  // namespace dbgroup::index_bench
