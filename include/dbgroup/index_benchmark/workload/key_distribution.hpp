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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_KEY_DISTRIBUTION_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_KEY_DISTRIBUTION_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// our libraries
#include <dbgroup/random/key_space.hpp>

namespace dbgroup::index_bench
{
/**
 * @brief Distributions of generated integer keys.
 */
enum class KeyDistribution : uint8_t {
  /// @brief Keys equal to their IDs (i.e., 0, 1, 2, ...).
  kSequential,
  /// @brief Keys uniformly distributed within [`min`, `max`].
  kUniform,
  /// @brief Keys normally distributed with `mean` and `stddev`.
  kNormal,
  /// @brief Keys of `floor(2^(log2_mean + log2_stddev * z))` for standard
  /// normal variables `z`.
  kLogNormal,
  /// @brief Keys distributed according to a Gaussian mixture, whose components
  /// are `components` or `component_num` evenly spaced ones.
  kGaussianMixture,
};

/// @brief The default mean of normal distributions.
constexpr double kDefaultNormalMean = 0x1p63;

/// @brief The default standard deviation of normal distributions (±8 sigma in
/// the 64-bit space).
constexpr double kDefaultNormalStdDev = 0x1p60;

/// @brief The default mean of the binary logarithm of lognormal keys.
constexpr double kDefaultLog2Mean = 32.0;

/// @brief The default standard deviation of the binary logarithm of lognormal
/// keys (±6.4 sigma in the 64-bit space).
constexpr double kDefaultLog2StdDev = 5.0;

/// @brief The default number of evenly spaced components of Gaussian mixtures.
constexpr size_t kDefaultComponentNum = 8;

/// @brief The default ratio of the standard deviation of evenly spaced
/// components to their spacing (i.e., separated clusters).
constexpr double kDefaultStdDevRatio = 0.125;

/**
 * @brief Parameters of key distributions, whose defaults spread keys over the
 * entire 64-bit space.
 *
 * Generators sample values out of [0, 2^64) again, so tails out of the range
 * are truncated.
 */
struct KeyDistributionParams {
  /// @brief The minimum key of uniform distributions.
  uint64_t min{0};

  /// @brief The maximum key of uniform distributions.
  uint64_t max{std::numeric_limits<uint64_t>::max()};

  /// @brief The mean of normal distributions.
  double mean{kDefaultNormalMean};

  /// @brief The standard deviation of normal distributions.
  double stddev{kDefaultNormalStdDev};

  /// @brief The mean of the binary logarithm of lognormal keys.
  double log2_mean{kDefaultLog2Mean};

  /// @brief The standard deviation of the binary logarithm of lognormal keys.
  double log2_stddev{kDefaultLog2StdDev};

  /// @brief The number of evenly spaced components of Gaussian mixtures, whose
  /// means are `(i + 0.5) * 2^64 / component_num` for `i`-th ones.
  size_t component_num{kDefaultComponentNum};

  /// @brief The ratio of the standard deviation of evenly spaced components to
  /// their spacing (i.e., `2^64 / component_num`).
  double stddev_ratio{kDefaultStdDevRatio};

  /// @brief Components of Gaussian mixtures used instead of evenly spaced ones
  /// if not empty.
  std::vector<::dbgroup::random::GaussianComponent> components{};
};

/**
 * @param name The name of a distribution (i.e., `sequential`, `uniform`,
 * `normal`, `lognormal`, or `gaussian_mixture`).
 * @return The distribution with the given name if it exists.
 */
auto ParseKeyDistribution(  //
    std::string_view name)  //
    -> std::optional<KeyDistribution>;

/**
 * @brief Parse the distribution of simulated integer keys in a dataset source.
 *
 * @param src A YAML node of a dataset source, whose `distribution` is a name of
 * `ParseKeyDistribution` (`sequential` if omitted) and `params` is a map of
 * parameters for the distribution (defaults if omitted).
 * @retval 1st: The given distribution.
 * @retval 2nd: The given parameters with defaults for omitted ones.
 * @throw std::runtime_error if the distribution or its parameters are invalid
 * as YAML values (invalid parameter values are checked by `KeySpace`).
 */
auto ParseKeyDistributionConfig(  //
    const YAML::Node& src)        //
    -> std::pair<KeyDistribution, KeyDistributionParams>;

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_KEY_DISTRIBUTION_HPP_
