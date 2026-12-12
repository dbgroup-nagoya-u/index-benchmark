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
#include "dbgroup/index_benchmark/workload/timestamp_workload.hpp"

// C++ standard libraries
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <limits>
#include <memory>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/init_parameter.hpp"
#include "dbgroup/index_benchmark/workload/operation_selector.hpp"

namespace dbgroup::index_bench
{
namespace
{
/*############################################################################*
 * Local constants
 *############################################################################*/

/// @brief A mask for reversing the order of timestamps (i.e., bitwise NOT).
constexpr UIntKey kReverseMask = std::numeric_limits<UIntKey>::max();

}  // namespace

/*############################################################################*
 * Constructors
 *############################################################################*/

TimestampWorkload::TimestampWorkload(  //
    const YAML::Node& workload,
    const size_t worker_num)
    : reverse_{workload["reversed"].as<bool>() ? kReverseMask : 0}
    , duration_{std::chrono::seconds{workload["operations"]["duration"].as<size_t>()}}
    , op_selector_{
          workload["operations"]["ratios"],
          worker_num,
          workload["operations"]["per_thread"].as<bool>(),
      }
{
  Reset();

  const auto& node = workload["operations"];
  if (const auto& scan_size = node["scan_size"]; !scan_size.IsNull()) {
    scan_size_ = scan_size.as<size_t>();
  }

  // an index is empty at the beginning without initialization
  const auto& init = workload["initialization"];
  if (!init) return;
  init_ = InitParameter::Load(workload);
  init_num_ = static_cast<size_t>(init["num"].as<double>());
  if (const auto& interval = init["interval"]; interval) {
    interval_ = static_cast<Key>(interval.as<double>());  // accept a format like `1e3`
  }
  if (interval_ == 0) {
    throw std::runtime_error{"The interval of initial timestamps must be positive."};
  }
}

/*############################################################################*
 * Public APIs
 *############################################################################*/

void
TimestampWorkload::Reset()
{
  // a schedule starts when any worker thread checks the time first
  schedule_ = std::make_unique<PhaseSchedule>(std::vector{duration_});
}

auto
TimestampWorkload::CreateInitData() const  //
    -> std::tuple<size_t, bool, std::vector<std::tuple<Key, Payload, size_t>>>
{
  std::vector<std::tuple<Key, Payload, size_t>> entries{};
  if (init_num_ == 0) return {1, false, std::move(entries)};

  const auto now = Now();
  if (now / interval_ < init_num_) {
    throw std::runtime_error{"Initial timestamps underflow; reduce their number or interval."};
  }
  entries.reserve(init_num_);
  for (size_t i = init_num_; i > 0; --i) {
    // use raw timestamps as payloads to keep their MSB unset (see `Payload`)
    const auto ts = now - (interval_ * i);
    entries.emplace_back(reverse_ ^ ts, ts, sizeof(Key));
  }
  if (reverse_ != 0) {
    std::ranges::reverse(entries);  // reversed timestamps are in descending order
  }
  return {init_.GetWorkerNum(), init_.use_bulkload, std::move(entries)};
}

}  // namespace dbgroup::index_bench
