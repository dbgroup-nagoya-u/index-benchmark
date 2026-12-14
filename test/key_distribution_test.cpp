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
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>
#include <yaml-cpp/yaml.h>  // NOLINT(llvm-include-order)

namespace dbgroup::index_bench::test
{
/*############################################################################*
 * Utility functions
 *############################################################################*/

/**
 * @param yaml A YAML string of a dataset source.
 * @return The parsed distribution and its parameters.
 */
auto
Parse(                        //
    const std::string& yaml)  //
    -> std::pair<KeyDistribution, KeyDistributionParams>
{
  return ParseKeyDistributionConfig(YAML::Load(yaml));
}

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(  //
    KeyDistributionFixture,
    ParseKeyDistributionAcceptsDistributionNames)
{
  EXPECT_EQ(ParseKeyDistribution("sequential"), KeyDistribution::kSequential);
  EXPECT_EQ(ParseKeyDistribution("uniform"), KeyDistribution::kUniform);
  EXPECT_EQ(ParseKeyDistribution("normal"), KeyDistribution::kNormal);
  EXPECT_EQ(ParseKeyDistribution("lognormal"), KeyDistribution::kLogNormal);
  EXPECT_EQ(ParseKeyDistribution("gaussian_mixture"), KeyDistribution::kGaussianMixture);
  EXPECT_FALSE(ParseKeyDistribution(""));
  EXPECT_FALSE(ParseKeyDistribution("Uniform"));
  EXPECT_FALSE(ParseKeyDistribution("log_normal"));
}

TEST(  //
    KeyDistributionFixture,
    OmittedDistributionAndParamsUseDefaults)
{
  for (const auto* yaml : {"{ type: simulation }", "{ distribution: lognormal, params: null }"}) {
    const auto& [dist, params] = Parse(yaml);
    const KeyDistributionParams defaults{};
    EXPECT_EQ(params.min, defaults.min);
    EXPECT_EQ(params.max, defaults.max);
    EXPECT_EQ(params.log2_mean, defaults.log2_mean);
    EXPECT_EQ(params.component_num, defaults.component_num);
    EXPECT_TRUE(params.components.empty());
  }
  EXPECT_EQ(Parse("{ type: simulation }").first, KeyDistribution::kSequential);
}

TEST(  //
    KeyDistributionFixture,
    ParamsOfEachDistributionAreParsed)
{
  {
    const auto& [dist, params] =
        Parse("{ distribution: uniform, params: { min: 1e9, max: 0xFFFFFFFFFFFFFFFF } }");
    EXPECT_EQ(dist, KeyDistribution::kUniform);
    EXPECT_EQ(params.min, 1'000'000'000UL);
    EXPECT_EQ(params.max, ~0UL);
  }
  {
    const auto& [dist, params] =
        Parse("{ distribution: normal, params: { mean: 1e15, stddev: 1e12 } }");
    EXPECT_EQ(dist, KeyDistribution::kNormal);
    EXPECT_EQ(params.mean, 1e15);
    EXPECT_EQ(params.stddev, 1e12);
  }
  {
    const auto& [dist, params] =
        Parse("{ distribution: lognormal, params: { log2_mean: 30, log2_stddev: 2.5 } }");
    EXPECT_EQ(dist, KeyDistribution::kLogNormal);
    EXPECT_EQ(params.log2_mean, 30.0);
    EXPECT_EQ(params.log2_stddev, 2.5);
  }
  {
    const auto& [dist, params] =
        Parse("{ distribution: gaussian_mixture, params: { count: 3, stddev_ratio: 0.5 } }");
    EXPECT_EQ(dist, KeyDistribution::kGaussianMixture);
    EXPECT_EQ(params.component_num, 3UL);
    EXPECT_EQ(params.stddev_ratio, 0.5);
  }
  {
    const auto& [dist, params] = Parse(
        "{ distribution: gaussian_mixture, params: { components: "
        "[ { mean: 1e15, stddev: 1e13 }, { mean: 1e18, stddev: 1e16, weight: 3 } ] } }");
    ASSERT_EQ(params.components.size(), 2UL);
    EXPECT_EQ(params.components[0].mean, 1e15);
    EXPECT_EQ(params.components[0].weight, 1.0);
    EXPECT_EQ(params.components[1].stddev, 1e16);
    EXPECT_EQ(params.components[1].weight, 3.0);
  }
}

TEST(  //
    KeyDistributionFixture,
    InvalidConfigsAreRejected)
{
  const std::vector<std::string> configs{
      "{ distribution: zipf }",
      "{ distribution: sequential, params: { min: 0 } }",
      "{ distribution: normal, params: { min: 0 } }",
      "{ distribution: normal, params: [1, 2] }",
      "{ distribution: uniform, params: { min: -1 } }",
      "{ distribution: uniform, params: { max: 2e19 } }",
      "{ distribution: uniform, params: { max: .nan } }",
      "{ distribution: gaussian_mixture, params: { components: [] } }",
      "{ distribution: gaussian_mixture, params: { components: [ { mean: 1 } ] } }",
      "{distribution: gaussian_mixture, params: {components: [{mean: 1, stddev: 1, k: 2}]}}",
      // a mixture accepts either `components` or `count`/`stddev_ratio`
      "{distribution: gaussian_mixture, params: {count: 2, components: [{mean: 1, stddev: 1}]}}",
  };
  for (const auto& yaml : configs) {
    EXPECT_THROW(Parse(yaml), std::runtime_error) << yaml;
  }
}

}  // namespace dbgroup::index_bench::test
