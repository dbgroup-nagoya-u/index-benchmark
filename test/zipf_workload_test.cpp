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
#include "dbgroup/index_benchmark/workload/zipf_workload.hpp"

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

// external libraries
#include <gtest/gtest.h>
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/key_space.hpp"

namespace dbgroup::index_bench::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief A random seed for workloads.
constexpr size_t kRandomSeed = (DBGROUP_TEST_RANDOM_SEED);

/// @brief The number of keys in a key space.
constexpr size_t kKeyNum = 10'000;

/// @brief The number of initial records.
constexpr size_t kInitNum = 1'000;

/// @brief The number of worker threads.
constexpr size_t kWorkerNum = 4;

/*############################################################################*
 * Utility functions
 *############################################################################*/

/**
 * @param ratios Ratios of operations in a flow style of YAML.
 * @param has_locality Whether keys have locality.
 * @param init_num The number of initial records in YAML.
 * @return The initial keys of a zipf workload over sequential keys.
 */
auto
GetInitKeys(  //
    const std::string& ratios,
    const bool has_locality,
    const std::string& init_num = std::to_string(kInitNum))  //
    -> std::vector<UIntKey>
{
  const auto& workload = YAML::Load(
      "{workload: zipf, operations: {ratios: " + ratios
      + ", scan_size: null, per_thread: false, key_distribution: scrambled_zipfian, "
        "skew_parameter: 1.0, duration: 1}, dataset: {has_locality: "
      + (has_locality ? "true" : "false") + "}, initialization: {num: " + init_num + "}}");
  const ZipfWorkload<UIntKey> zipf{workload, kWorkerNum, kRandomSeed,
                                   std::make_unique<KeySpace<UIntKey>>(kKeyNum)};
  std::vector<UIntKey> keys{};
  for (const auto& [key, payload, len] : zipf.CreateInitData(1)) {
    keys.emplace_back(key);
  }
  return keys;
}

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(  //
    ZipfWorkloadTest,
    InitialRecordsSpreadOverEntireKeySpaceWithoutLocality)
{
  for (const auto* ratios : {"{read: 1.0}", "{read: 0.95, insert_relevant: 0.05}"}) {
    const auto& keys = GetInitKeys(ratios, false);
    ASSERT_EQ(keys.size(), kInitNum) << ratios;
    EXPECT_TRUE(std::ranges::is_sorted(keys)) << ratios;
    EXPECT_EQ(std::ranges::adjacent_find(keys), keys.end()) << ratios;
    EXPECT_LT(keys.back(), kKeyNum) << ratios;
    // keys are not concentrated on the head of the key space
    EXPECT_GT(keys.back(), kKeyNum / 2) << ratios;
  }
}

TEST(  //
    ZipfWorkloadTest,
    InitialRecordsAreLeadingKeysWithLocality)
{
  const auto& keys = GetInitKeys("{read: 1.0}", true);
  ASSERT_EQ(keys.size(), kInitNum);
  for (size_t i = 0; i < kInitNum; ++i) {
    ASSERT_EQ(keys[i], i);
  }
}

TEST(  //
    ZipfWorkloadTest,
    InitNumOfAllInsertsAllKeys)
{
  for (const auto has_locality : {false, true}) {
    const auto& keys = GetInitKeys("{read: 1.0}", has_locality, "all");
    ASSERT_EQ(keys.size(), kKeyNum);
    for (size_t i = 0; i < kKeyNum; ++i) {
      ASSERT_EQ(keys[i], i);
    }
  }

  // no keys remain for inserts
  EXPECT_THROW(static_cast<void>(GetInitKeys("{read: 0.95, insert_relevant: 0.05}", false, "all")),
               std::runtime_error);
  // other strings are not numbers
  EXPECT_THROW(static_cast<void>(GetInitKeys("{read: 1.0}", false, "full")), YAML::Exception);
}

}  // namespace dbgroup::index_bench::test
