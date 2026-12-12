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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_INIT_PARAMETER_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_INIT_PARAMETER_HPP_

// C++ standard libraries
#include <cstddef>

// external libraries
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief Parameters for initializing an index.
 *
 */
struct InitParameter {
  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @param workload A workload configuration.
   * @return Parameters in the `initialization` node of the workload.
   */
  [[nodiscard]]
  static auto
  Load(                            //
      const YAML::Node& workload)  //
      -> InitParameter
  {
    const auto& node = workload["initialization"];
    return {node["use_all_cores"].as<bool>(), node["use_bulkload"].as<bool>()};
  }

  /**
   * @return The number of threads for initialization.
   */
  [[nodiscard]]
  constexpr auto
  GetWorkerNum() const noexcept  //
      -> size_t
  {
    return use_all_cores ? kMaxCoreNum : 1;
  }

  /*##########################################################################*
   * Public member variables
   *##########################################################################*/

  /// @brief A flag for using all the cores for initialization.
  bool use_all_cores{};

  /// @brief A flag for using bulkloading if possible.
  bool use_bulkload{};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_INIT_PARAMETER_HPP_
