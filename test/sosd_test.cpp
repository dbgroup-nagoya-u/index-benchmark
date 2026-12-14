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
#include "dbgroup/index_benchmark/workload/sosd.hpp"

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <ios>
#include <limits>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

// external libraries
#include <gtest/gtest.h>
#include <unistd.h>
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/key_space.hpp"

namespace dbgroup::index_bench::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief A random seed for generating keys.
constexpr size_t kRandomSeed = (DBGROUP_TEST_RANDOM_SEED);

/// @brief The number of keys (more than two chunks of Blosc2 frames).
constexpr size_t kKeyNum = 2'500'000;

/// @brief The number of keys selected from a dataset.
constexpr size_t kSubsetNum = 100'000;

/// @brief The number of threads for loading keys.
constexpr size_t kThreadNum = 4;

/// @brief The size of 32-bit keys.
constexpr size_t kUInt32Size = sizeof(uint32_t);

/// @brief The size of 64-bit keys.
constexpr size_t kUInt64Size = sizeof(uint64_t);

/*############################################################################*
 * Fixture definitions
 *############################################################################*/

class SOSDFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Test setup/teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    dir_ = std::filesystem::temp_directory_path()
           / ("index_bench_sosd_test_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dir_);
  }

  void
  TearDown() override
  {
    std::filesystem::remove_all(dir_);
  }

  /*##########################################################################*
   * Utility functions
   *##########################################################################*/

  /**
   * @param name The name of a file.
   * @return The path of the file in a temporary directory.
   */
  [[nodiscard]]
  auto
  GetPath(                            //
      const std::string& name) const  //
      -> std::filesystem::path
  {
    return dir_ / name;
  }

  /**
   * @param key_size The size of keys in bytes.
   * @return Sorted unique keys that fit in the size.
   */
  [[nodiscard]]
  static auto
  CreateKeys(                 //
      const size_t key_size)  //
      -> std::vector<uint64_t>
  {
    const auto max = key_size == kUInt32Size ? std::numeric_limits<uint32_t>::max()
                                             : std::numeric_limits<uint64_t>::max();
    std::mt19937_64 rand{kRandomSeed};
    std::uniform_int_distribution<uint64_t> dist{0, max};
    std::vector<uint64_t> keys(kKeyNum);
    for (auto& key : keys) {
      key = dist(rand);
    }
    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    return keys;
  }

  /**
   * @brief Write raw 64-bit values as an uncompressed dataset.
   *
   * @param path The path of a dataset.
   * @param key_num The number of keys in the header.
   * @param keys The keys to be written as is.
   */
  static void
  WriteRawDataset(  //
      const std::filesystem::path& path,
      const uint64_t key_num,
      const std::vector<uint64_t>& keys)
  {
    std::ofstream ofs{path, std::ios::binary};
    ofs.write(reinterpret_cast<const char*>(&key_num), sizeof(key_num));
    ofs.write(reinterpret_cast<const char*>(keys.data()),
              static_cast<std::streamsize>(keys.size() * sizeof(uint64_t)));
  }

  /**
   * @param path The path of a dataset.
   * @param num The number of keys, or an empty string to omit it.
   * @return A dataset configuration that loads the dataset.
   */
  [[nodiscard]]
  static auto
  CreateDatasetConfig(  //
      const std::filesystem::path& path,
      const std::string& num)  //
      -> YAML::Node
  {
    auto dataset = YAML::Load("{type: integer, src: {type: sosd}}");
    dataset["src"]["path"] = path.string();
    if (!num.empty()) {
      dataset["num"] = num;
    }
    return dataset;
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A temporary directory for datasets.
  std::filesystem::path dir_{};
};

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST_F(  //
    SOSDFixture,
    SaveAndLoadKeepKeysOfEachFormat)
{
#ifdef INDEX_BENCH_USE_BLOSC2
  const std::vector<std::string> exts{"", ".b2frame", ".b2f"};
#else
  const std::vector<std::string> exts{""};
#endif
  for (const auto key_size : {kUInt32Size, kUInt64Size}) {
    const auto& keys = CreateKeys(key_size);
    for (const auto& ext : exts) {
      const auto& path = GetPath("keys_" + std::to_string(key_size) + ext);
      SaveSOSDKeys(path, keys, key_size, kThreadNum);
      EXPECT_EQ(LoadSOSDKeys(path, key_size, kThreadNum), keys) << path;
    }
  }
}

TEST_F(  //
    SOSDFixture,
    LoadWithoutKeySizeUsesDefaultOrTypeSize)
{
  const auto& keys = CreateKeys(kUInt64Size);
  const auto& path = GetPath("keys");
  SaveSOSDKeys(path, keys, kUInt64Size, kThreadNum);
  EXPECT_EQ(LoadSOSDKeys(path, 0, kThreadNum), keys);

#ifdef INDEX_BENCH_USE_BLOSC2
  const auto& keys32 = CreateKeys(kUInt32Size);
  const auto& frame = GetPath("keys.b2frame");
  SaveSOSDKeys(frame, keys32, kUInt32Size, kThreadNum);
  EXPECT_EQ(LoadSOSDKeys(frame, 0, kThreadNum), keys32);
  EXPECT_THROW(static_cast<void>(LoadSOSDKeys(frame, kUInt64Size, kThreadNum)),
               std::invalid_argument);
#endif
}

TEST_F(  //
    SOSDFixture,
    LoadRemovesDuplicateKeys)
{
  const std::vector<uint64_t> keys{1, 1, 2, 3, 3, 3, 4};
  const auto& path = GetPath("dup");
  WriteRawDataset(path, keys.size(), keys);
  const std::vector<uint64_t> expected{1, 2, 3, 4};
  EXPECT_EQ(LoadSOSDKeys(path, kUInt64Size, kThreadNum), expected);
}

TEST_F(  //
    SOSDFixture,
    LoadRejectsBrokenDatasets)
{
  const std::vector<uint64_t> keys{1, 3, 2, 4};
  const auto& unsorted = GetPath("unsorted");
  WriteRawDataset(unsorted, keys.size(), keys);
  EXPECT_THROW(static_cast<void>(LoadSOSDKeys(unsorted, kUInt64Size, kThreadNum)),
               std::runtime_error);

  // the header does not match the size, as if keys had another type
  const auto& mismatched = GetPath("mismatched");
  WriteRawDataset(mismatched, keys.size() * 2, keys);
  EXPECT_THROW(static_cast<void>(LoadSOSDKeys(mismatched, kUInt64Size, kThreadNum)),
               std::runtime_error);
  WriteRawDataset(mismatched, keys.size(), keys);
  EXPECT_THROW(static_cast<void>(LoadSOSDKeys(mismatched, kUInt32Size, kThreadNum)),
               std::runtime_error);

  const auto& empty = GetPath("empty");
  WriteRawDataset(empty, 0, {});
  EXPECT_THROW(static_cast<void>(LoadSOSDKeys(empty, kUInt64Size, kThreadNum)), std::runtime_error);
  EXPECT_THROW(static_cast<void>(LoadSOSDKeys(GetPath("missing"), kUInt64Size, kThreadNum)),
               std::runtime_error);
}

TEST_F(  //
    SOSDFixture,
    SaveRejectsInvalidKeys)
{
  const auto& path = GetPath("invalid");
  const std::vector<uint64_t> large{1, uint64_t{1} << 32U};
  EXPECT_THROW(SaveSOSDKeys(path, large, kUInt32Size, kThreadNum), std::invalid_argument);
  const std::vector<uint64_t> unsorted{2, 1};
  EXPECT_THROW(SaveSOSDKeys(path, unsorted, kUInt64Size, kThreadNum), std::invalid_argument);
  EXPECT_THROW(SaveSOSDKeys(path, unsorted, 2, kThreadNum), std::invalid_argument);
}

TEST_F(  //
    SOSDFixture,
    KeySpaceSelectsSortedSubsetDeterministically)
{
  const auto& keys = CreateKeys(kUInt64Size);
  const auto& path = GetPath("keys");
  SaveSOSDKeys(path, keys, kUInt64Size, kThreadNum);

  const KeySpace<UIntKey> subset{kSubsetNum, path, 0, kRandomSeed, kThreadNum};
  ASSERT_EQ(subset.Size(), kSubsetNum);
  for (size_t pos = 0; pos < kSubsetNum; ++pos) {
    const auto key = subset.GetKey(pos).first;
    if (pos > 0) {
      ASSERT_LT(subset.GetKey(pos - 1).first, key);
    }
    ASSERT_TRUE(std::binary_search(keys.begin(), keys.end(), key));
  }
  // keys are spread over the dataset instead of its head
  EXPECT_GT(subset.GetKey(kSubsetNum - 1).first, keys[keys.size() / 2]);

  // the same seed selects the same keys regardless of the number of threads
  const KeySpace<UIntKey> same{kSubsetNum, path, 0, kRandomSeed, 1};
  for (size_t pos = 0; pos < kSubsetNum; ++pos) {
    ASSERT_EQ(same.GetKey(pos).first, subset.GetKey(pos).first);
  }

  const KeySpace<UIntKey> all{keys.size() + 1, path, 0, kRandomSeed, kThreadNum};
  ASSERT_EQ(all.Size(), keys.size());
  EXPECT_EQ(all.GetKey(keys.size() - 1).first, keys.back());
}

TEST_F(  //
    SOSDFixture,
    CreateKeySpaceParsesSOSDConfigs)
{
  const auto& keys = CreateKeys(kUInt32Size);
  const auto& path = GetPath("keys32");
  SaveSOSDKeys(path, keys, kUInt32Size, kThreadNum);

  auto dataset = CreateDatasetConfig(path, "");
  dataset["src"]["key_type"] = "uint32";
  EXPECT_EQ(CreateKeySpace<UIntKey>(dataset, kRandomSeed, kThreadNum)->Size(), keys.size());
  dataset["num"] = "1e4";
  EXPECT_EQ(CreateKeySpace<UIntKey>(dataset, kRandomSeed, kThreadNum)->Size(), 10'000);

  // invalid configurations
  dataset["src"]["key_type"] = "uint16";
  EXPECT_THROW(static_cast<void>(CreateKeySpace<UIntKey>(dataset, kRandomSeed, kThreadNum)),
               std::invalid_argument);
  dataset["src"]["key_type"] = "uint32";
  dataset["src"]["distribution"] = "uniform";
  EXPECT_THROW(static_cast<void>(CreateKeySpace<UIntKey>(dataset, kRandomSeed, kThreadNum)),
               std::runtime_error);
  auto unknown = CreateDatasetConfig(path, "1e4");
  unknown["src"]["type"] = "csv";
  EXPECT_THROW(static_cast<void>(CreateKeySpace<UIntKey>(unknown, kRandomSeed, kThreadNum)),
               std::runtime_error);
  const auto& simulation = YAML::Load("{type: integer, src: {type: simulation}}");
  EXPECT_THROW(static_cast<void>(CreateKeySpace<UIntKey>(simulation, kRandomSeed, kThreadNum)),
               std::runtime_error);
}

}  // namespace dbgroup::index_bench::test
