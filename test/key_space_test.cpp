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
#include "dbgroup/index_benchmark/workload/key_space.hpp"

// C++ standard libraries
#include <cmath>
#include <cstddef>
#include <stdexcept>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/key_distribution.hpp"

namespace dbgroup::index_bench::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief A random seed for generating keys.
constexpr size_t kRandomSeed = (DBGROUP_TEST_RANDOM_SEED);

/// @brief The number of keys.
constexpr size_t kKeyNum = 100'000;

/// @brief The position of the median key.
constexpr size_t kMedianPos = kKeyNum / 2;

/// @brief The position of the first quartile key.
constexpr size_t kQuartilePos = kKeyNum / 4;

/// @brief The number of threads for generating keys.
constexpr size_t kThreadNum = 4;

/// @brief Tolerance of statistics relative to their scales.
constexpr double kTolerance = 0.02;

/*############################################################################*
 * Utility functions
 *############################################################################*/

/**
 * @param keys A key space.
 * @retval true if integer keys are sorted and unique.
 * @retval false otherwise.
 */
auto
IsStrictlyIncreasing(               //
    const KeySpace<UIntKey>& keys)  //
    -> bool
{
  for (size_t pos = 1; pos < keys.Size(); ++pos) {
    if (keys.GetKey(pos - 1).first >= keys.GetKey(pos).first) return false;
  }
  return true;
}

/**
 * @param keys A key space.
 * @param pos The position of a key.
 * @return The key at the position as a real number.
 */
auto
GetRealKey(  //
    const KeySpace<UIntKey>& keys,
    const size_t pos)  //
    -> double
{
  return static_cast<double>(keys.GetKey(pos).first);
}

/**
 * @param keys A key space.
 * @retval 1st: The mean of the binary logarithm of keys.
 * @retval 2nd: The standard deviation of the binary logarithm of keys.
 */
auto
GetLog2Stats(                       //
    const KeySpace<UIntKey>& keys)  //
    -> std::pair<double, double>
{
  double sum = 0;
  double sq_sum = 0;
  for (size_t pos = 0; pos < keys.Size(); ++pos) {
    const auto val = std::log2(GetRealKey(keys, pos));
    sum += val;
    sq_sum += val * val;
  }
  const auto num = static_cast<double>(keys.Size());
  const auto mean = sum / num;
  return {mean, std::sqrt((sq_sum / num) - (mean * mean))};
}

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(  //
    KeySpaceFixture,
    SequentialKeysEqualTheirIDs)
{
  const KeySpace<UIntKey> keys{kKeyNum};
  ASSERT_EQ(keys.Size(), kKeyNum);
  for (size_t pos = 0; pos < kKeyNum; ++pos) {
    const auto& [key, key_len] = keys.GetKey(pos);
    EXPECT_EQ(key, pos);
    EXPECT_EQ(key_len, sizeof(UIntKey));
  }
}

TEST(  //
    KeySpaceFixture,
    UniformKeysSpreadOverTheEntire64BitSpaceByDefault)
{
  const KeySpace<UIntKey> keys{kKeyNum, KeyDistribution::kUniform, {}, kRandomSeed, kThreadNum};
  ASSERT_EQ(keys.Size(), kKeyNum);
  EXPECT_TRUE(IsStrictlyIncreasing(keys));

  // the median should be close to the center of the key space
  EXPECT_NEAR(GetRealKey(keys, kMedianPos) / 0x1p64, 0.5, kTolerance);
}

TEST(  //
    KeySpaceFixture,
    UniformKeysAreWithinGivenRange)
{
  constexpr UIntKey kMin = 1'000;
  constexpr UIntKey kMax = kMin + (kKeyNum * 4) - 1;
  const KeyDistributionParams params{.min = kMin, .max = kMax};
  const KeySpace<UIntKey> keys{kKeyNum, KeyDistribution::kUniform, params, kRandomSeed, kThreadNum};
  ASSERT_EQ(keys.Size(), kKeyNum);
  EXPECT_TRUE(IsStrictlyIncreasing(keys));
  EXPECT_GE(keys.GetKey(0).first, kMin);
  EXPECT_LE(keys.GetKey(kKeyNum - 1).first, kMax);
}

TEST(  //
    KeySpaceFixture,
    NormalKeysFollowGivenMeanAndStdDev)
{
  for (const KeyDistributionParams& params :
       {KeyDistributionParams{}, {.mean = 1e12, .stddev = 1e9}}) {
    const KeySpace<UIntKey> keys{kKeyNum, KeyDistribution::kNormal, params, kRandomSeed,
                                 kThreadNum};
    ASSERT_EQ(keys.Size(), kKeyNum);
    EXPECT_TRUE(IsStrictlyIncreasing(keys));

    // the median and the first quartile (mean - 0.674 stddev)
    const auto median = (GetRealKey(keys, kMedianPos) - params.mean) / params.stddev;
    const auto quartile = (GetRealKey(keys, kQuartilePos) - params.mean) / params.stddev;
    EXPECT_NEAR(median, 0.0, kTolerance);
    EXPECT_NEAR(quartile, -0.674, kTolerance);
  }
}

TEST(  //
    KeySpaceFixture,
    LogNormalKeysFollowGivenLog2MeanAndStdDev)
{
  for (const KeyDistributionParams& params :
       {KeyDistributionParams{}, {.log2_mean = 20.0, .log2_stddev = 2.0}}) {
    const KeySpace<UIntKey> keys{kKeyNum, KeyDistribution::kLogNormal, params, kRandomSeed,
                                 kThreadNum};
    ASSERT_EQ(keys.Size(), kKeyNum);
    EXPECT_TRUE(IsStrictlyIncreasing(keys));

    const auto& [mean, stddev] = GetLog2Stats(keys);
    EXPECT_NEAR(mean, params.log2_mean, params.log2_stddev * kTolerance);
    EXPECT_NEAR(stddev, params.log2_stddev, params.log2_stddev * kTolerance);
  }
}

TEST(  //
    KeySpaceFixture,
    GaussianMixtureKeysFormEvenlySpacedClustersByDefault)
{
  const KeyDistributionParams params{};
  const KeySpace<UIntKey> keys{kKeyNum, KeyDistribution::kGaussianMixture, params, kRandomSeed,
                               kThreadNum};
  ASSERT_EQ(keys.Size(), kKeyNum);
  EXPECT_TRUE(IsStrictlyIncreasing(keys));

  // each cluster has the same share of keys, 95.4% of which are within its mean
  // ± 2 stddev
  const auto comp_num = params.component_num;
  const auto spacing = 0x1p64 / static_cast<double>(comp_num);
  const auto stddev = spacing * params.stddev_ratio;
  std::vector<size_t> counts(comp_num);
  size_t near_num = 0;
  for (size_t pos = 0; pos < kKeyNum; ++pos) {
    const auto key = GetRealKey(keys, pos);
    const auto i = static_cast<size_t>(key / spacing);
    ASSERT_LT(i, comp_num);
    const auto mean = (static_cast<double>(i) + 0.5) * spacing;
    if (std::abs(key - mean) < 2 * stddev) ++near_num;
    ++counts[i];
  }
  EXPECT_NEAR(static_cast<double>(near_num) / kKeyNum, 0.954, kTolerance);
  for (const auto cnt : counts) {
    EXPECT_NEAR(static_cast<double>(cnt) / kKeyNum, 1.0 / static_cast<double>(comp_num),
                kTolerance);
  }
}

TEST(  //
    KeySpaceFixture,
    GaussianMixtureKeysFollowGivenComponents)
{
  constexpr double kMean1 = 1e15;
  constexpr double kMean2 = 1e16;
  constexpr double kStdDev = 1e13;
  const KeyDistributionParams params{
      .components = {{kMean1, kStdDev, 1.0}, {kMean2, kStdDev, 3.0}},
  };
  const KeySpace<UIntKey> keys{kKeyNum, KeyDistribution::kGaussianMixture, params, kRandomSeed,
                               kThreadNum};
  ASSERT_EQ(keys.Size(), kKeyNum);
  EXPECT_TRUE(IsStrictlyIncreasing(keys));

  // a quarter of keys belong to the first component
  constexpr double kBoundary = (kMean1 + kMean2) / 2;
  size_t first_num = 0;
  for (size_t pos = 0; pos < kKeyNum; ++pos) {
    if (GetRealKey(keys, pos) < kBoundary) ++first_num;
  }
  EXPECT_NEAR(static_cast<double>(first_num) / kKeyNum, 0.25, kTolerance);
}

TEST(  //
    KeySpaceFixture,
    InvalidParamsAreRejected)
{
  const KeyDistributionParams params{.min = 10, .max = 5};
  EXPECT_THROW(KeySpace<UIntKey>(kKeyNum, KeyDistribution::kUniform, params),
               std::invalid_argument);
  const KeyDistributionParams normal{.stddev = 0.0};
  EXPECT_THROW(KeySpace<UIntKey>(kKeyNum, KeyDistribution::kNormal, normal), std::invalid_argument);
  const KeyDistributionParams lognormal{.log2_stddev = -1.0};
  EXPECT_THROW(KeySpace<UIntKey>(kKeyNum, KeyDistribution::kLogNormal, lognormal),
               std::invalid_argument);
  for (const KeyDistributionParams& mixture : {
           KeyDistributionParams{.component_num = 0},
           KeyDistributionParams{.stddev_ratio = 0.0},
           KeyDistributionParams{.components = {{0.0, -1.0, 1.0}}},
       }) {
    EXPECT_THROW(KeySpace<UIntKey>(kKeyNum, KeyDistribution::kGaussianMixture, mixture),
                 std::invalid_argument);
  }
}

TEST(  //
    KeySpaceFixture,
    KeysDoNotDependOnTheNumberOfThreads)
{
  for (const auto dist : {KeyDistribution::kUniform, KeyDistribution::kNormal,
                          KeyDistribution::kLogNormal, KeyDistribution::kGaussianMixture}) {
    const KeySpace<UIntKey> single{kKeyNum, dist, {}, kRandomSeed, 1};
    const KeySpace<UIntKey> multi{kKeyNum, dist, {}, kRandomSeed, kThreadNum};
    for (size_t pos = 0; pos < kKeyNum; ++pos) {
      ASSERT_EQ(single.GetKey(pos).first, multi.GetKey(pos).first);
    }
  }
}

TEST(  //
    KeySpaceFixture,
    StringKeysRejectRandomDistributions)
{
  EXPECT_NO_THROW(KeySpace<StrKey>(kKeyNum, KeyDistribution::kSequential));
  EXPECT_THROW(KeySpace<StrKey>(kKeyNum, KeyDistribution::kUniform), std::invalid_argument);
}

}  // namespace dbgroup::index_bench::test
