/*
 * Copyright 2021 Database Group, Nagoya University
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
#include "dbgroup/index_benchmark/workload/var_len_data.hpp"

// C++ standard libraries
#include <algorithm>
#include <array>
#include <cstddef>
#include <random>
#include <string>
#include <string_view>
#include <utility>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"

namespace dbgroup::index_bench::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief A random seed for generating test strings.
constexpr size_t kRandomSeed = (DBGROUP_TEST_RANDOM_SEED);

/// @brief The number of test strings.
constexpr size_t kStringNum = 1000;

/// @brief A string stored in the inline region of `VarLenData`.
constexpr std::string_view kShortStr = "short";

/// @brief A string stored in the heap region of `VarLenData`.
constexpr std::string_view kLongStr = "a long string that cannot be inlined";

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(  //
    VarLenDataFixture,
    ComparisonOperatorsReturnExpectedResults)
{
  std::mt19937_64 rng{kRandomSeed};
  std::uniform_int_distribution<size_t> len_dist{0, kMaxVarLenSize - 1};
  std::uniform_int_distribution<char> char_dist{'A', 'z'};

  std::array<std::string, kStringNum> strings = {};
  for (auto& str : strings) {
    const auto len = len_dist(rng);
    str.resize(len);
    std::generate(str.begin(), str.end(), [&]() { return char_dist(rng); });
  }

  for (size_t i = 0; i < kStringNum - 1; ++i) {
    const auto& cur_str = strings[i];
    const auto& next_str = strings[i + 1];
    const VarLenData cur{cur_str};
    const VarLenData next{next_str};

    EXPECT_EQ(cur, cur);
    if (cur_str < next_str) {
      EXPECT_LT(cur, next);
      EXPECT_NE(cur, next);
    } else if (cur_str > next_str) {
      EXPECT_GT(cur, next);
      EXPECT_NE(cur, next);
    } else {
      EXPECT_EQ(cur, next);
    }
  }
}

TEST(  //
    VarLenDataFixture,
    MoveConstructorTransfersInlineAndHeapData)
{
  for (const auto& str : {kShortStr, kLongStr}) {
    VarLenData src{str};
    const VarLenData dst{std::move(src)};
    EXPECT_EQ(dst, VarLenData{str});
  }
}

TEST(  //
    VarLenDataFixture,
    MoveAssignmentReleasesOldDataAndTransfersNewData)
{
  for (const auto& old_str : {kShortStr, kLongStr}) {
    for (const auto& new_str : {kShortStr, kLongStr}) {
      VarLenData dst{old_str};
      VarLenData src{new_str};
      dst = std::move(src);
      EXPECT_EQ(dst, VarLenData{new_str});
    }
  }
}

TEST(  //
    VarLenDataFixture,
    SelfMoveAssignmentKeepsData)
{
  for (const auto& str : {kShortStr, kLongStr}) {
    VarLenData data{str};
    auto& alias = data;
    data = std::move(alias);
    EXPECT_EQ(data, VarLenData{str});
  }
}

}  // namespace dbgroup::index_bench::test
