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
#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_SCAN_SIZE_SELECTOR_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_SCAN_SIZE_SELECTOR_HPP_

// C++ standard libraries
#include <cstddef>
#include <random>

// external libraries
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for selecting the number of records read by each scan.
 *
 * A scan size is given as a fixed value (e.g., `100`) or a uniform
 * distribution with a closed range (e.g., `{ min: 1, max: 100 }`, as YCSB-E
 * does). It is zero if not given.
 */
class ScanSizeSelector
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @param scan_size The configuration of scan sizes.
   * @throw std::runtime_error if `scan_size` has an invalid format or range.
   */
  explicit ScanSizeSelector(  //
      const YAML::Node& scan_size);

  ScanSizeSelector(const ScanSizeSelector&) = default;
  ScanSizeSelector(ScanSizeSelector&&) = default;

  auto operator=(const ScanSizeSelector&) -> ScanSizeSelector& = default;
  auto operator=(ScanSizeSelector&&) -> ScanSizeSelector& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~ScanSizeSelector() = default;

  /*##########################################################################*
   * Public utility operators
   *##########################################################################*/

  /**
   * @param rand A random engine.
   * @return A selected scan size.
   */
  [[nodiscard]]
  auto
  operator()(                  //
      RandEngine& rand) const  //
      -> size_t
  {
    if (min_ == max_) return min_;
    std::uniform_int_distribution<size_t> dist{min_, max_};
    return dist(rand);
  }

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The minimum scan size.
  size_t min_{};

  /// @brief The maximum scan size.
  size_t max_{};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_SCAN_SIZE_SELECTOR_HPP_
