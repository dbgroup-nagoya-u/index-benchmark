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
#include <array>
#include <cstddef>
#include <stdexcept>
#include <string>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"

namespace dbgroup::index_bench
{
/*############################################################################*
 * Constructors
 *############################################################################*/

OPSelector::OPSelector(  //
    const YAML::Node& ratios,
    const size_t worker_num,
    const bool per_thread)
    : worker_num_{static_cast<double>(worker_num)}
    , per_thread_{per_thread}
{
  // reject unknown operations to avoid silently ignoring their ratios
  for (const auto& entry : ratios) {
    const auto& name = entry.first.as<std::string>();
    const auto is_known = [&name](const auto& op) { return op.key == name; };
    if (std::ranges::none_of(kOPNames, is_known)) {
      throw std::runtime_error{"Unknown operation in workload ratios: " + name};
    }
  }

  double ratio = 0;
  cum_dist_.reserve(ratios.size());
  for (size_t type = 0; type < kTotalNum; ++type) {
    // skip zero ratios so that unused operations are never selected
    const auto& op = ratios[std::string{kOPNames[type].key}];
    if (op && op.as<double>() > 0) {
      ratio += op.as<double>();
      cum_dist_.emplace_back(static_cast<OPType>(type), ratio);
    }
  }
  if (cum_dist_.empty()) {
    throw std::runtime_error{"No operations have positive ratios in a workload."};
  }
}

/*############################################################################*
 * Public getters
 *############################################################################*/

auto
OPSelector::GetOPTypes() const  //
    -> std::vector<OPType>
{
  std::vector<OPType> types{};
  types.reserve(cum_dist_.size());
  for (const auto& [type, ratio] : cum_dist_) {
    types.emplace_back(type);
  }
  return types;
}

}  // namespace dbgroup::index_bench
