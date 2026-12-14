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
#include "dbgroup/index_benchmark/workload/yaml_include.hpp"

// C++ standard libraries
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <string_view>

// external libraries
#include <gtest/gtest.h>
#include <unistd.h>
#include <yaml-cpp/yaml.h>

namespace dbgroup::index_bench::test
{
/*############################################################################*
 * Fixture definitions
 *############################################################################*/

class YAMLIncludeFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Test setup/teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    dir_ = std::filesystem::temp_directory_path()
           / ("index_bench_yaml_include_test_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dir_ / "sub");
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
   * @param name The relative path of a file.
   * @param text The content of the file.
   * @return The path of the written file.
   */
  [[nodiscard]]
  auto
  Write(  //
      const std::string& name,
      const std::string_view text) const  //
      -> std::filesystem::path
  {
    const auto& path = dir_ / name;
    std::ofstream ofs{path};
    ofs << text;
    return path;
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A temporary directory for YAML files.
  std::filesystem::path dir_{};
};

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST_F(  //
    YAMLIncludeFixture,
    IncludeReplacesNodesRecursively)
{
  static_cast<void>(Write("sub/leaf.yaml", "{ value: 42 }"));
  // paths are relative to the including file
  static_cast<void>(Write("sub/mid.yaml", "type: mid\nleaf: !include leaf.yaml\n"));
  const auto& root = Write("root.yaml",
                           "name: root\n"
                           "mid: !include sub/mid.yaml\n"
                           "list: [1, !include sub/leaf.yaml]\n"
                           "again: !include sub/leaf.yaml\n");

  const auto& node = LoadYAMLFile(root);
  EXPECT_EQ(node["name"].as<std::string>(), "root");
  EXPECT_EQ(node["mid"]["type"].as<std::string>(), "mid");
  EXPECT_EQ(node["mid"]["leaf"]["value"].as<int>(), 42);
  EXPECT_EQ(node["list"][0].as<int>(), 1);
  EXPECT_EQ(node["list"][1]["value"].as<int>(), 42);
  EXPECT_EQ(node["again"]["value"].as<int>(), 42);  // not a cycle
}

TEST_F(  //
    YAMLIncludeFixture,
    MergeKeysExpandIncludedMappings)
{
  static_cast<void>(Write("sub/base.yaml", "{ x: 1, y: 2, nested: { z: 3 } }"));
  static_cast<void>(Write("sub/other.yaml", "{ x: 10, w: 40 }"));
  const auto& root = Write("root.yaml",
                           "override:\n"
                           "  <<: !include sub/base.yaml\n"
                           "  y: 20\n"
                           "multiple:\n"
                           "  <<: [!include sub/base.yaml, !include sub/other.yaml]\n"
                           "anchor: &anchor { a: 1, b: 2 }\n"
                           "alias:\n"
                           "  <<: *anchor\n"
                           "  b: 3\n");

  const auto& node = LoadYAMLFile(root);
  const auto& override_node = node["override"];
  EXPECT_FALSE(override_node["<<"]);
  EXPECT_EQ(override_node["x"].as<int>(), 1);
  EXPECT_EQ(override_node["y"].as<int>(), 20);  // keys in a mapping take precedence
  EXPECT_EQ(override_node["nested"]["z"].as<int>(), 3);

  // earlier mappings take precedence
  const auto& multiple = node["multiple"];
  EXPECT_EQ(multiple["x"].as<int>(), 1);
  EXPECT_EQ(multiple["w"].as<int>(), 40);

  // aliases are also merged
  EXPECT_EQ(node["alias"]["a"].as<int>(), 1);
  EXPECT_EQ(node["alias"]["b"].as<int>(), 3);
  EXPECT_EQ(node["anchor"]["b"].as<int>(), 2);

  const auto& scalar = Write("scalar.yaml", "x:\n  <<: 1\n");
  EXPECT_THROW(static_cast<void>(LoadYAMLFile(scalar)), std::runtime_error);
}

TEST_F(  //
    YAMLIncludeFixture,
    IncludeRejectsInvalidReferences)
{
  static_cast<void>(Write("a.yaml", "b: !include sub/b.yaml\n"));
  static_cast<void>(Write("sub/b.yaml", "a: !include ../a.yaml\n"));
  EXPECT_THROW(static_cast<void>(LoadYAMLFile(dir_ / "a.yaml")), std::runtime_error);

  const auto& self = Write("self.yaml", "self: !include self.yaml\n");
  EXPECT_THROW(static_cast<void>(LoadYAMLFile(self)), std::runtime_error);

  const auto& seq = Write("seq.yaml", "x: !include [a.yaml]\n");
  EXPECT_THROW(static_cast<void>(LoadYAMLFile(seq)), std::runtime_error);

  const auto& missing = Write("missing.yaml", "x: !include none.yaml\n");
  EXPECT_THROW(static_cast<void>(LoadYAMLFile(missing)), YAML::Exception);
}

}  // namespace dbgroup::index_bench::test
