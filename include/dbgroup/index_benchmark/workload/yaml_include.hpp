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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_YAML_INCLUDE_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_YAML_INCLUDE_HPP_

// C++ standard libraries
#include <filesystem>

// external libraries
#include <yaml-cpp/yaml.h>

namespace dbgroup::index_bench
{
/**
 * @brief Load a YAML file and replace nodes tagged with `!include`.
 *
 * Each `!include` node is a path of another YAML file, which is relative to
 * the directory of the file including it, and the node is replaced with the
 * content of the file. Included files may include other files recursively.
 *
 * This function also expands merge keys (`<<`) of mappings, whose values are
 * mappings or sequences of them (e.g., `<<: !include base.yaml`). Keys in a
 * mapping take precedence over merged ones, and earlier mappings in a sequence
 * take precedence over later ones.
 *
 * @param path The path of a YAML file.
 * @return The loaded node.
 * @throw YAML::Exception if a file cannot be loaded.
 * @throw std::runtime_error if an `!include` node is not a path, files are
 * included cyclically, or a merge key does not have mappings.
 */
[[nodiscard]]
auto LoadYAMLFile(                      //
    const std::filesystem::path& path)  //
    -> YAML::Node;

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_YAML_INCLUDE_HPP_
