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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_OPERATION_SELECTOR_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_OPERATION_SELECTOR_HPP_

// C++ standard libraries
#include <cstddef>
#include <random>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for selecting operation types according to given ratios.
 *
 */
class OPSelector
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  OPSelector() = default;

  /**
   * @param ratios The ratios of operation types.
   * @param worker_num The number of worker threads.
   * @param per_thread A flag for assigning operation types per thread.
   */
  explicit OPSelector(  //
      const YAML::Node& ratios,
      size_t worker_num,
      bool per_thread);

  OPSelector(const OPSelector&) = default;
  OPSelector(OPSelector&&) = default;

  auto operator=(const OPSelector&) -> OPSelector& = default;
  auto operator=(OPSelector&&) -> OPSelector& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~OPSelector() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @param thread_id The ID of a worker thread.
   * @param rand A random engine.
   * @return A selected operation type.
   */
  [[nodiscard]]
  auto
  Select(  //
      const size_t thread_id,
      std::mt19937_64& rand) const  //
      -> OPType
  {
    std::uniform_real_distribution<double> ratio_dist{0.0, 1.0};

    const auto v = per_thread_ ? static_cast<double>(thread_id) / worker_num_  //
                               : ratio_dist(rand);
    const auto n = cum_dist_.size() - 1;
    auto type = cum_dist_.back().first;
    for (size_t i = 0; i < n; ++i) {
      const auto& pair = cum_dist_[i];
      if (v < pair.second) {
        type = pair.first;
        break;
      }
    }
    return type;
  }

  /**
   * @return The operation types that may be selected.
   */
  [[nodiscard]]
  auto GetOPTypes() const  //
      -> std::vector<OPType>;

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The cumulative distribution of operation types.
  std::vector<std::pair<OPType, double>> cum_dist_{};

  /// @brief The number of worker threads.
  double worker_num_{};

  /// @brief A flag for assigning operation types per thread.
  bool per_thread_{};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_OPERATION_SELECTOR_HPP_
