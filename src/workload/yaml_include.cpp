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
#include <algorithm>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/node/type.h>
#include <yaml-cpp/yaml.h>

namespace dbgroup::index_bench
{
namespace
{
/*############################################################################*
 * Local constants
 *############################################################################*/

/// @brief The tag for including another YAML file.
constexpr const char* kIncludeTag = "!include";

/// @brief The key for merging mappings into another one.
constexpr const char* kMergeKey = "<<";

/*############################################################################*
 * Local utilities
 *############################################################################*/

auto LoadAndResolve(  //
    const std::filesystem::path& path,
    std::vector<std::filesystem::path>& stack)  //
    -> YAML::Node;

/**
 * @param node A YAML node.
 * @param dir The directory of the file containing the node.
 * @param stack The files being loaded (for detecting cycles).
 * @return A copy of the node whose `!include` nodes are replaced and merge
 * keys are expanded.
 */
auto
Resolve(  // NOLINT(misc-no-recursion): included files are resolved recursively
    const YAML::Node& node,
    const std::filesystem::path& dir,
    std::vector<std::filesystem::path>& stack)  //
    -> YAML::Node
{
  if (node.Tag() == kIncludeTag) {
    if (!node.IsScalar() || node.Scalar().empty()) {
      throw std::runtime_error{"An !include tag requires a path of a YAML file."};
    }
    const std::filesystem::path target{node.Scalar()};
    return LoadAndResolve(target.is_absolute() ? target : dir / target, stack);
  }

  if (node.IsMap()) {
    // keys in this mapping take precedence over merged ones
    YAML::Node map{YAML::NodeType::Map};
    std::vector<YAML::Node> sources{};
    for (const auto& entry : node) {
      if (entry.first.IsScalar() && entry.first.Scalar() == kMergeKey) {
        sources.emplace_back(Resolve(entry.second, dir, stack));
      } else {
        map[entry.first] = Resolve(entry.second, dir, stack);
      }
    }

    // merge mappings, where earlier ones in a sequence take precedence
    const auto merge = [&map](const YAML::Node& src) {
      if (!src.IsMap()) {
        throw std::runtime_error{"A merge key (<<) requires mappings."};
      }
      const auto& existing = std::as_const(map);
      for (const auto& entry : src) {
        if (!existing[entry.first]) {
          map[entry.first] = entry.second;
        }
      }
    };
    for (const auto& src : sources) {
      if (src.IsSequence()) {
        std::for_each(src.begin(), src.end(), merge);
      } else {
        merge(src);
      }
    }
    return map;
  }
  if (node.IsSequence()) {
    YAML::Node seq{YAML::NodeType::Sequence};
    for (const auto& elem : node) {
      seq.push_back(Resolve(elem, dir, stack));
    }
    return seq;
  }
  return node;
}

/**
 * @param path The path of a YAML file.
 * @param stack The files being loaded (for detecting cycles).
 * @return The content of the file whose `!include` nodes are replaced.
 */
auto
LoadAndResolve(  // NOLINT(misc-no-recursion): included files are resolved recursively
    const std::filesystem::path& path,
    std::vector<std::filesystem::path>& stack)  //
    -> YAML::Node
{
  const auto& canonical = std::filesystem::weakly_canonical(path);
  if (std::find(stack.begin(), stack.end(), canonical) != stack.end()) {
    throw std::runtime_error{"YAML files are included cyclically: " + path.string()};
  }

  stack.emplace_back(canonical);
  const auto& node = Resolve(YAML::LoadFile(path.string()), path.parent_path(), stack);
  stack.pop_back();
  return node;
}

}  // namespace

/*############################################################################*
 * Utility functions
 *############################################################################*/

auto
LoadYAMLFile(                           //
    const std::filesystem::path& path)  //
    -> YAML::Node
{
  std::vector<std::filesystem::path> stack{};
  return LoadAndResolve(path, stack);
}

}  // namespace dbgroup::index_bench
