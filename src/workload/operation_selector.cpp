/*
 * Copyright 2025 Database Group, Nagoya University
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
#include "dbgroup/index_benchmark/workload/operation_selector.hpp"

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"

namespace dbgroup::index_bench
{
namespace
{
/*############################################################################*
 * Local utilities
 *############################################################################*/

/**
 * @param ratios The ratios of operation types in a workload configuration.
 * @return Pairs of operation types and their ratios in the order of types.
 * @throw std::runtime_error if `ratios` has unknown operations.
 */
auto
LoadRatios(  //
    const YAML::Node& ratios) -> std::vector<std::pair<OPType, double>>
{
  // reject unknown operations to avoid silently ignoring their ratios
  for (const auto& entry : ratios) {
    const auto& name = entry.first.as<std::string>();
    const auto is_known = [&name](const auto& op) { return op.key == name; };
    if (std::ranges::none_of(kOPNames, is_known)) {
      throw std::runtime_error{"Unknown operation in workload ratios: " + name};
    }
  }

  std::vector<std::pair<OPType, double>> pairs{};
  pairs.reserve(ratios.size());
  for (size_t type = 0; type < kTotalNum; ++type) {
    if (const auto& op = ratios[std::string{kOPNames[type].key}]; op) {
      pairs.emplace_back(static_cast<OPType>(type), op.as<double>());
    }
  }
  return pairs;
}

}  // namespace

/*############################################################################*
 * Constructors
 *############################################################################*/

OPSelector::OPSelector(  //
    const YAML::Node& ratios,
    const size_t worker_num,
    const bool per_thread)
    : selector_{LoadRatios(ratios)}
    , worker_num_{worker_num}
    , per_thread_{per_thread}
{
}

}  // namespace dbgroup::index_bench
