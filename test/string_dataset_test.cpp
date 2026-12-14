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
#include "dbgroup/index_benchmark/workload/string_dataset.hpp"

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <ios>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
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

/// @brief The number of generated keys (before removing duplicates).
constexpr size_t kKeyNum = 200'000;

/// @brief The number of keys selected from a dataset.
constexpr size_t kSubsetNum = 10'000;

/// @brief The maximum length of generated keys.
constexpr size_t kMaxKeyLen = kMaxVarLenSize - 1;

/// @brief The number of threads for compressing and selecting keys.
constexpr size_t kThreadNum = 4;

/*############################################################################*
 * Fixture definitions
 *############################################################################*/

class StringDatasetFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Test setup/teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    dir_ = std::filesystem::temp_directory_path()
           / ("index_bench_string_dataset_test_" + std::to_string(::getpid()));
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
   * @param name The name of a file.
   * @param text The content of the file.
   * @return The path of the written file.
   */
  [[nodiscard]]
  auto
  WriteText(  //
      const std::string& name,
      const std::string_view text) const  //
      -> std::filesystem::path
  {
    const auto& path = GetPath(name);
    std::ofstream ofs{path, std::ios::binary};
    ofs.write(text.data(), static_cast<std::streamsize>(text.size()));
    return path;
  }

  /**
   * @return Sorted unique keys of printable characters.
   */
  [[nodiscard]]
  static auto
  CreateKeys()  //
      -> std::vector<std::string>
  {
    std::mt19937_64 rand{kRandomSeed};
    std::uniform_int_distribution<size_t> len_dist{1, kMaxKeyLen};
    std::uniform_int_distribution<int> char_dist{'!', '~'};
    std::vector<std::string> keys(kKeyNum);
    for (auto& key : keys) {
      key.resize(len_dist(rand));
      for (auto& ch : key) {
        ch = static_cast<char>(char_dist(rand));
      }
    }
    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    return keys;
  }

  /**
   * @param keys Strings.
   * @return Views of the strings.
   */
  [[nodiscard]]
  static auto
  ToViews(                                   //
      const std::vector<std::string>& keys)  //
      -> std::vector<std::string_view>
  {
    return {keys.begin(), keys.end()};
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
    StringDatasetFixture,
    SaveAndLoadKeepKeysOfEachFormat)
{
  const auto& keys = CreateKeys();
  const auto& views = ToViews(keys);
  for (const auto* name : {"keys.txt", "keys.txt.zst"}) {
    const auto& path = GetPath(name);
    SaveStringKeys(path, views, kDefaultZstdLevel, kThreadNum);
    const auto& dataset = LoadStringKeys(path, kMaxVarLenSize);
    EXPECT_EQ(dataset.strings, views) << path;
    for (const auto& key : dataset.strings) {
      // the terminator is out of the view
      ASSERT_EQ(*(key.data() + key.size()), '\0');
    }
  }
  EXPECT_LT(std::filesystem::file_size(GetPath("keys.txt.zst")),
            std::filesystem::file_size(GetPath("keys.txt")));
}

TEST_F(  //
    StringDatasetFixture,
    ReadHandlesCRLFAndMissingLastLineFeed)
{
  const std::vector<std::string_view> expected{"a", "bc", "d"};
  const auto& crlf = WriteText("crlf.txt", "3\r\na\r\nbc\r\nd\r\n");
  EXPECT_EQ(LoadStringKeys(crlf, kMaxVarLenSize).strings, expected);
  const auto& no_lf = WriteText("no_lf.txt", "3\na\nbc\nd");
  EXPECT_EQ(LoadStringKeys(no_lf, kMaxVarLenSize).strings, expected);
  const auto& raw = WriteText("raw.txt", "d\nbc\n\na\n");
  const std::vector<std::string_view> lines{"d", "bc", "", "a"};
  EXPECT_EQ(ReadStringLines(raw, false).strings, lines);
}

TEST_F(  //
    StringDatasetFixture,
    LoadRemovesDuplicateKeys)
{
  const auto& path = WriteText("dup.txt", "5\na\na\nb\nc\nc\n");
  const std::vector<std::string_view> expected{"a", "b", "c"};
  EXPECT_EQ(LoadStringKeys(path, kMaxVarLenSize).strings, expected);
}

TEST_F(  //
    StringDatasetFixture,
    LoadRejectsBrokenDatasets)
{
  const auto expect_error = [&](const std::string& name, const std::string_view text) {
    const auto& path = WriteText(name, text);
    EXPECT_THROW(static_cast<void>(LoadStringKeys(path, kMaxVarLenSize)), std::runtime_error)
        << name;
  };
  expect_error("no_header.txt", "a\nb\n");
  expect_error("mismatched.txt", "3\na\nb\n");
  expect_error("unsorted.txt", "2\nb\na\n");
  expect_error("empty_key.txt", "3\na\n\nb\n");
  expect_error("empty.txt", "");
  expect_error("no_key.txt", "0\n");
  expect_error("long_key.txt", "1\n" + std::string(kMaxVarLenSize, 'a') + "\n");
  EXPECT_NO_THROW(static_cast<void>(LoadStringKeys(
      WriteText("max_key.txt", "1\n" + std::string(kMaxKeyLen, 'a') + "\n"), kMaxVarLenSize)));
  EXPECT_THROW(static_cast<void>(LoadStringKeys(GetPath("missing.txt"), kMaxVarLenSize)),
               std::runtime_error);

  // truncated Zstandard files
  const auto& keys = CreateKeys();
  const auto& path = GetPath("truncated.txt.zst");
  SaveStringKeys(path, ToViews(keys), kDefaultZstdLevel, kThreadNum);
  std::filesystem::resize_file(path, std::filesystem::file_size(path) / 2);
  EXPECT_THROW(static_cast<void>(LoadStringKeys(path, kMaxVarLenSize)), std::runtime_error);
}

TEST_F(  //
    StringDatasetFixture,
    SaveRejectsInvalidKeys)
{
  const auto& path = GetPath("invalid.txt");
  const auto expect_error = [&](const std::vector<std::string_view>& keys) {
    EXPECT_THROW(SaveStringKeys(path, keys, kDefaultZstdLevel, kThreadNum), std::invalid_argument);
  };
  expect_error({"b", "a"});
  expect_error({"", "a"});
  expect_error({"a\nb"});
  expect_error({"a\r"});
  expect_error({std::string_view{"a\0b", 3}});
}

TEST_F(  //
    StringDatasetFixture,
    KeySpaceSelectsSortedSubsetDeterministically)
{
  const auto& keys = CreateKeys();
  const auto& path = GetPath("keys.txt.zst");
  SaveStringKeys(path, ToViews(keys), kDefaultZstdLevel, kThreadNum);

  const KeySpace<StrKey> subset{kSubsetNum, path, 0, kRandomSeed, kThreadNum};
  ASSERT_EQ(subset.Size(), kSubsetNum);
  std::string prev{};
  for (size_t pos = 0; pos < kSubsetNum; ++pos) {
    const auto [data, len] = subset.GetKey(pos);
    ASSERT_EQ(data[len - 1], '\0');  // keys include null characters
    const std::string key{data, len - 1};
    ASSERT_LT(prev, key);
    ASSERT_TRUE(std::binary_search(keys.begin(), keys.end(), key));
    prev = key;
  }
  // keys are spread over the dataset instead of its head
  EXPECT_GT(prev, keys[keys.size() / 2]);

  // the same seed selects the same keys regardless of the number of threads
  const KeySpace<StrKey> same{kSubsetNum, path, 0, kRandomSeed, 1};
  for (size_t pos = 0; pos < kSubsetNum; ++pos) {
    ASSERT_EQ(std::string_view{same.GetKey(pos).first}, std::string_view{subset.GetKey(pos).first});
  }
}

TEST_F(  //
    StringDatasetFixture,
    CreateKeySpaceParsesTextConfigs)
{
  const auto& keys = CreateKeys();
  const auto& path = GetPath("keys.txt");
  SaveStringKeys(path, ToViews(keys), kDefaultZstdLevel, kThreadNum);

  auto dataset = YAML::Load("{type: string, src: {type: text}}");
  dataset["src"]["path"] = path.string();
  EXPECT_EQ(CreateKeySpace<StrKey>(dataset, kRandomSeed, kThreadNum)->Size(), keys.size());
  dataset["num"] = "1e4";
  EXPECT_EQ(CreateKeySpace<StrKey>(dataset, kRandomSeed, kThreadNum)->Size(), 10'000);

  // invalid configurations
  dataset["src"]["type"] = "file";
  EXPECT_THROW(static_cast<void>(CreateKeySpace<StrKey>(dataset, kRandomSeed, kThreadNum)),
               std::runtime_error);
  dataset["src"]["type"] = "text";
  dataset["src"]["distribution"] = "uniform";
  EXPECT_THROW(static_cast<void>(CreateKeySpace<StrKey>(dataset, kRandomSeed, kThreadNum)),
               std::runtime_error);
}

}  // namespace dbgroup::index_bench::test
