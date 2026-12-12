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
#include "dbgroup/index_benchmark/workload/scan_size_selector.hpp"

// C++ standard libraries
#include <cstddef>
#include <stdexcept>

// external libraries
#include <yaml-cpp/yaml.h>

namespace dbgroup::index_bench
{
/*############################################################################*
 * Constructors
 *############################################################################*/

ScanSizeSelector::ScanSizeSelector(  //
    const YAML::Node& scan_size)
{
  if (!scan_size || scan_size.IsNull()) return;  // scans read no records
  if (scan_size.IsScalar()) {
    min_ = scan_size.as<size_t>();
    max_ = min_;
    return;
  }
  if (!scan_size.IsMap() || !scan_size["min"] || !scan_size["max"]) {
    throw std::runtime_error{"A scan size must be a value or a map with `min` and `max`."};
  }
  min_ = scan_size["min"].as<size_t>();
  max_ = scan_size["max"].as<size_t>();
  if (min_ > max_) {
    throw std::runtime_error{"The minimum scan size must not exceed the maximum one."};
  }
}

}  // namespace dbgroup::index_bench
