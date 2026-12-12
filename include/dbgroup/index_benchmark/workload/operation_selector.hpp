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
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// our libraries
#include <dbgroup/random/ratio_selector.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for selecting operation types according to given ratios.
 *
 * Ratios do not need to be normalized (e.g., `{read: 50, update: 50}`), and
 * operation types with zero ratios are never selected.
 */
class OPSelector
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @param ratios The ratios of operation types.
   * @param worker_num The number of worker threads.
   * @param per_thread A flag for assigning operation types per thread.
   * @throw std::runtime_error if `ratios` has unknown operations or invalid
   * ratios, or no operations have positive ratios.
   */
  OPSelector(  //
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
    return per_thread_ ? selector_.SelectForThread(thread_id, worker_num_)  //
                       : selector_(rand);
  }

  /**
   * @return The operation types that may be selected.
   */
  [[nodiscard]]
  auto
  GetOPTypes() const  //
      -> std::vector<OPType>
  {
    return selector_.GetCandidates();
  }

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A selector of operation types according to their ratios.
  ::dbgroup::random::RatioSelector<OPType> selector_;

  /// @brief The number of worker threads.
  size_t worker_num_{};

  /// @brief A flag for assigning operation types per thread.
  bool per_thread_{};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_OPERATION_SELECTOR_HPP_
